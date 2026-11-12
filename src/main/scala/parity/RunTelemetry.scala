package org.interscity.htc.parity

import spray.json.*
import Json.*
import java.lang.management.{ManagementFactory,BufferPoolMXBean}
import java.nio.file.{Files,Path}
import java.util.concurrent.{Executors,TimeUnit}
import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.{Try,control}

/** Work counts describe the named operation, never a guessed fraction of the whole stage. */
final case class PhaseProgress(name: String,completed: Option[Long]=None,total: Option[Long]=None,
  unit: String="",details: JsObject=Json.empty,restart: Boolean=false):
  require(name.nonEmpty && completed.forall(_>=0) && total.forall(_>=0),"Invalid phase progress")
  require(!completed.exists(c=>total.exists(_<c)),"Completed work exceeds total")

private[parity] final case class ResourceReading(at: Double,nanos: Long,values: JsObject)

private[parity] object ProcessResources:
  private def proc(path: String): Map[String,Long] = Try {
    Files.readAllLines(Path.of(path)).asScala.flatMap { line=>
      val parts=line.split(":",2)
      if parts.length!=2 then None else parts(1).trim.split("\\s+").headOption.flatMap(_.toLongOption).map(parts(0)->_)
    }.toMap
  }.getOrElse(Map.empty)
  private def value(n: Long): JsValue = if n<0 then JsNull else JsNumber(n)
  def read(): ResourceReading =
    val memory=ManagementFactory.getMemoryMXBean
    val heap=memory.getHeapMemoryUsage
    val os=ManagementFactory.getOperatingSystemMXBean
    val cpu=os match
      case bean: com.sun.management.OperatingSystemMXBean=>value(bean.getProcessCpuTime)
      case _=>JsNull
    val status=proc("/proc/self/status");val io=proc("/proc/self/io")
    val gc=ManagementFactory.getGarbageCollectorMXBeans.asScala
    def gcSum(f: java.lang.management.GarbageCollectorMXBean=>Long): JsValue =
      val counts=gc.map(f).filter(_>=0)
      if counts.isEmpty then JsNull else JsNumber(counts.sum)
    val pools=ManagementFactory.getPlatformMXBeans(classOf[BufferPoolMXBean]).asScala
    def pool(name: String): JsValue = pools.find(_.getName==name).map(p=>value(p.getMemoryUsed)).getOrElse(JsNull)
    ResourceReading(System.currentTimeMillis()/1000.0,System.nanoTime(),obj(
      "heap_used_bytes"->JsNumber(heap.getUsed),"heap_committed_bytes"->JsNumber(heap.getCommitted),"heap_max_bytes"->value(heap.getMax),
      "non_heap_used_bytes"->JsNumber(memory.getNonHeapMemoryUsage.getUsed),
      "rss_bytes"->status.get("VmRSS").map(n=>JsNumber(n*1024)).getOrElse(JsNull),
      "direct_buffer_bytes"->pool("direct"),"mapped_buffer_bytes"->pool("mapped"),
      "threads"->JsNumber(ManagementFactory.getThreadMXBean.getThreadCount),"available_processors"->JsNumber(os.getAvailableProcessors),
      "process_cpu_time_ns"->cpu,"gc_collections_total"->gcSum(_.getCollectionCount),"gc_time_ms_total"->gcSum(_.getCollectionTime),
      "disk_read_bytes_total"->io.get("read_bytes").map(JsNumber(_)).getOrElse(JsNull),
      "disk_write_bytes_total"->io.get("write_bytes").map(JsNumber(_)).getOrElse(JsNull)))

/** Process-wide measurements: simultaneous jobs cannot be attributed to individual stages.
 * Short phases are sampled on transition; long native calls are sampled by a separate daemon.
 * Storage is bounded to recent samples per stage, while summaries cover the entire stage.
 */
private[parity] final class RunTelemetry(output: Path,onUpdate: JsObject=>Unit,
  intervalSeconds: Double=RunTelemetry.defaultInterval,maxSamples: Int=180,
  read: ()=>ResourceReading=()=>ProcessResources.read()) extends AutoCloseable:
  require(intervalSeconds>=0.05 && intervalSeconds<=60 && maxSamples>=2,"Invalid telemetry sampling settings")
  private val stages=mutable.ArrayBuffer.empty[Stage]
  private var active: Option[Stage]=None
  private var previous: Option[ResourceReading]=None
  private var closed=false
  private var failures=0L
  private var lastError: Option[String]=None
  private val timer=Executors.newSingleThreadScheduledExecutor((r: Runnable)=>{
    val thread=new Thread(r,"simedape-telemetry");thread.setDaemon(true);thread
  })
  private val counterNames=Vector("process_cpu_time_ns","gc_collections_total","gc_time_ms_total","disk_read_bytes_total","disk_write_bytes_total")
  private val peakNames=Vector("heap_used_bytes","non_heap_used_bytes","rss_bytes","direct_buffer_bytes","mapped_buffer_bytes","threads")

  private class Stats:
    var seconds=0.0
    val counters=mutable.Map.empty[String,Double]
    val peaks=mutable.Map.empty[String,Double]
    var latest=Json.empty
    var cpuPeak: Option[Double]=None
    def add(now: ResourceReading,before: Option[ResourceReading]): Unit =
      val elapsed=before.map(b=>math.max(0,(now.nanos-b.nanos)/1e9)).getOrElse(0.0)
      seconds+=elapsed
      def delta(key: String): Option[Double] = before.flatMap { b=>
        for a<-now.values.fields.get(key).filter(_!=JsNull);v<-b.values.fields.get(key).filter(_!=JsNull)
        yield math.max(0,a.number()-v.number())
      }
      counterNames.foreach(key=>delta(key).foreach(n=>counters(key)=counters.getOrElse(key,0.0)+n))
      peakNames.foreach(key=>now.values.fields.get(key).filter(_!=JsNull).foreach(v=>peaks(key)=math.max(peaks.getOrElse(key,0.0),v.number())))
      val cores=delta("process_cpu_time_ns").filter(_=>elapsed>=0.01).map(_/1e9/elapsed)
      cores.foreach(c=>cpuPeak=Some(cpuPeak.getOrElse(0.0).max(c)))
      latest=JsObject(now.values.fields++Map("sampled_at"->num(now.at),"cpu_cores"->cores.map(num).getOrElse(JsNull),
        "cpu_percent_one_core"->cores.map(c=>num(c*100)).getOrElse(JsNull),
        "cpu_percent_capacity"->cores.map(c=>num(c*100/math.max(1,now.values.field("available_processors").int(1)))).getOrElse(JsNull)))
    def json: JsObject = obj("latest"->latest,"peaks"->JsObject(peaks.toMap.map((k,v)=>k->num(v))),
      "cpu_seconds"->counters.get("process_cpu_time_ns").map(n=>num(n/1e9)).getOrElse(JsNull),
      "cpu_cores_mean"->counters.get("process_cpu_time_ns").filter(_=>seconds>0).map(n=>num(n/1e9/seconds)).getOrElse(JsNull),
      "cpu_cores_peak"->cpuPeak.map(num).getOrElse(JsNull),
      "gc_seconds"->counters.get("gc_time_ms_total").map(n=>num(n/1000)).getOrElse(JsNull),
      "gc_collections"->counters.get("gc_collections_total").map(num).getOrElse(JsNull),
      "disk_read_bytes"->counters.get("disk_read_bytes_total").map(num).getOrElse(JsNull),
      "disk_write_bytes"->counters.get("disk_write_bytes_total").map(num).getOrElse(JsNull))

  private class Phase(val name: String):
    val stats=new Stats
    var status="running"
    var invocations=0
    var started=0L
    var ended=0L
    var firstCompleted=0L
    var work=PhaseProgress(name)
    def json(now: ResourceReading): JsObject =
      val elapsed=math.max(0,((if status=="running" then now.nanos else ended)-started)/1e9)
      val rate=work.completed.map(_-firstCompleted).filter(_>0).filter(_=>elapsed>0).map(_/elapsed)
      val percent=for c<-work.completed;t<-work.total if t>0 yield 100.0*c/t
      val eta=for r<-rate;c<-work.completed;t<-work.total if t>=c yield (t-c)/r
      obj("name"->JsString(name),"status"->JsString(status),"invocations"->JsNumber(invocations),"elapsed_seconds"->num(stats.seconds),
        "resources"->stats.json,"details"->work.details,
        "work"->obj("completed"->work.completed.map(JsNumber(_)).getOrElse(JsNull),"total"->work.total.map(JsNumber(_)).getOrElse(JsNull),
          "unit"->JsString(work.unit),"percent"->percent.map(num).getOrElse(JsNull),"rate_per_second"->rate.map(num).getOrElse(JsNull),
          "eta_seconds"->eta.map(num).getOrElse(JsNull)))

  private class Stage(val index: Int,val name: String,val startedAt: Double):
    val stats=new Stats
    val phases=mutable.LinkedHashMap.empty[String,Phase]
    val samples=mutable.ArrayDeque.empty[JsValue]
    var current: Option[Phase]=None
    var details=Json.empty
    var storage=Json.empty
    var status="running"
    var finishedAt: Option[Double]=None
    def json(now: ResourceReading): JsObject = obj("index"->JsNumber(index),"name"->JsString(name),"status"->JsString(status),
      "started_at"->num(startedAt),"finished_at"->finishedAt.map(num).getOrElse(JsNull),"elapsed_seconds"->num(stats.seconds),
      "collection_errors"->JsNumber(failures),"last_collection_error"->lastError.map(JsString(_)).getOrElse(JsNull),
      "scope"->JsString("jvm_process"),"sampled_at"->stats.latest.field("sampled_at"),"resources"->stats.json,"details"->details,
      "storage"->storage,
      "current_phase"->current.map(p=>JsString(p.name)).getOrElse(JsNull),
      "phases"->JsArray(phases.valuesIterator.map(_.json(now)).toVector),"samples"->JsArray(samples.toVector))

  private def reading(): ResourceReading =
    try read()
    catch case control.NonFatal(error)=>
      failures+=1;lastError=Some(error.toString)
      ResourceReading(System.currentTimeMillis()/1000.0,System.nanoTime(),Json.empty)

  private def capture(): ResourceReading =
    val now=reading()
    active.foreach { stage=>
      stage.storage=Try(Storage.space(output)).getOrElse(Json.empty)
      stage.stats.add(now,previous)
      stage.current.foreach(_.stats.add(now,previous))
      val sample=obj("at"->num(now.at),"elapsed_seconds"->num(stage.stats.seconds),
        "phase"->stage.current.map(p=>JsString(p.name)).getOrElse(JsNull),"resources"->stage.stats.latest)
      stage.samples.append(sample)
      while stage.samples.size>maxSamples do stage.samples.removeHead()
    }
    previous=Some(now)
    now

  private def publish(now: ResourceReading): Unit =
    val snapshot=obj("schema_version"->JsNumber(1),"scope"->JsString("jvm_process"),"sample_interval_seconds"->num(intervalSeconds),
      "max_samples_per_stage"->JsNumber(maxSamples),"collection_errors"->JsNumber(failures),"last_collection_error"->lastError.map(JsString(_)).getOrElse(JsNull),
      "stages"->JsArray(stages.map(_.json(now)).toVector))
    safe {Json.write(output.resolve("run_metrics.json"),snapshot)}
    active.foreach(stage=>onUpdate(obj("event"->JsString("stage_metrics"),"index"->JsNumber(stage.index),"name"->JsString(stage.name),"metrics"->JsObject(stage.json(now).fields-"samples"))))

  private def safe(action: =>Unit): Unit =
    try action
    catch case control.NonFatal(error)=>
      failures+=1;lastError=Some(error.toString)

  private[parity] def sample(): Unit = synchronized {
    if !closed && active.nonEmpty then safe {publish(capture())}
  }
  timer.scheduleWithFixedDelay(()=>sample(),(intervalSeconds*1000).toLong,(intervalSeconds*1000).toLong,TimeUnit.MILLISECONDS)

  def start(index: Int,name: String): Unit = synchronized {
    require(!closed && active.isEmpty,"Telemetry stage overlap")
    val now=reading();previous=Some(now)
    val stage=new Stage(index,name,now.at);stages+=stage;active=Some(stage)
    stage.storage=Try(Storage.space(output)).getOrElse(Json.empty)
    stage.stats.add(now,None)
    val initial=new Phase("execute")
    initial.invocations=1;initial.started=now.nanos;initial.stats.add(now,None)
    stage.phases("execute")=initial;stage.current=Some(initial)
    safe {publish(now)}
  }
  def phase(update: PhaseProgress): Unit = synchronized {
    active.foreach { stage=>
      if update.restart || !stage.current.exists(_.name==update.name) then
        val now=capture()
        stage.current.foreach(p=>{p.status="completed";p.ended=now.nanos})
        val p=stage.phases.getOrElseUpdate(update.name,new Phase(update.name))
        p.status="running";p.invocations+=1;p.started=now.nanos;p.firstCompleted=update.completed.getOrElse(0L);p.work=update
        p.stats.add(now,None)
        stage.current=Some(p)
      else
        val p=stage.current.get
        val done=(p.work.completed.toVector++update.completed.toVector).maxOption
        p.work=update.copy(completed=done,details=JsObject(p.work.details.fields++update.details.fields))
    }
  }
  def details(value: JsObject): Unit = synchronized {
    active.foreach(stage=>stage.details=JsObject(stage.details.fields++value.fields))
  }
  def end(status: String): Unit = synchronized {
    active.foreach { stage=>
      val now=capture()
      stage.status=status;stage.finishedAt=Some(now.at);stage.current.foreach(p=>{p.status=status;p.ended=now.nanos})
      stage.current=None
      safe {publish(now)}
      active=None;previous=None
    }
  }
  def close(): Unit =
    timer.shutdownNow()
    synchronized {
      if !closed then
        end("cancelled");closed=true
    }

private[parity] object RunTelemetry:
  def defaultInterval: Double = sys.env.get("SIMEDAPE_METRICS_INTERVAL_SECONDS").flatMap(_.toDoubleOption)
    .filter(n=>n>=1 && n<=60).getOrElse(2.0)
