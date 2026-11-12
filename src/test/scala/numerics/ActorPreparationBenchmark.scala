package org.interscity.htc.parity

import java.lang.management.ManagementFactory
import java.nio.file.{Files,Path}
import java.util.concurrent.{Executors,TimeUnit}
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters.*
import scala.util.Using
import spray.json.*

/** Opt-in timing smoke; includes stage actor startup and excludes input generation. */
object ActorPreparationBenchmark:
  def main(args: Array[String]): Unit =
    val root=Files.createTempDirectory("actor-preparation-benchmark-")
    val memory=ManagementFactory.getMemoryMXBean
    def measure(phase: String,workers: Int)(body: =>Unit): JsObject =
      val peak=new AtomicLong(memory.getHeapMemoryUsage.getUsed)
      val sampler=Executors.newSingleThreadScheduledExecutor()
      sampler.scheduleAtFixedRate(new Runnable {
        def run(): Unit = {peak.accumulateAndGet(memory.getHeapMemoryUsage.getUsed,(a,b)=>math.max(a,b));()}
      },0,5,TimeUnit.MILLISECONDS)
      val started=System.nanoTime()
      try body
      finally {sampler.shutdownNow();sampler.awaitTermination(5,TimeUnit.SECONDS)}
      Json.obj("phase"->JsString(phase),"workers"->JsNumber(workers),"seconds"->Json.num((System.nanoTime()-started)/1e9),"sampled_jvm_heap_peak_bytes"->JsNumber(peak.get()))
    try
      val rows=Vector.tabulate(12000) { i=>
        Series(i.toString,0,60,Array.tabulate(256)(j=>math.sin(j*0.07+i%8)+0.2*math.cos(j*0.13+i*0.01)),Vector.empty)
      }
      val data=Dataset(rows,Map.empty,Map.empty,"actor-preparation-benchmark")
      for i<-0 until 256 do
        Files.writeString(root.resolve(f"$i%04d.csv"),"time;vehicle;count\n"+(1 to 256).map(j=>s"$j;v$i-$j;${j%20+1}\n").mkString)
      val config=RunConfig(Json.obj("scenario_dir"->JsString(root.toString),"intervals"->Json.obj("start_time"->JsNumber(0),"end_time"->JsNumber(300),"interval_size"->JsNumber(300))))
      for workers<-Vector(1,4) do
        Sources.prepare(data,512,workers=workers)
        Sources.load(config,workers=workers)
      val results=(for iteration<-1 to 3;workers<-Vector(1,4);phase<-Vector("prepare","csv_load") yield
        val result=measure(phase,workers) {
          if phase=="prepare" then require(Sources.prepare(data,512,workers=workers).normalized.length==rows.size)
          else require(Sources.load(config,workers=workers).series.size==256)
        }
        JsObject(result.fields+("iteration"->JsNumber(iteration)))
      ).toVector
      val result=Json.obj("kind"->JsString("synthetic-preparation-smoke"),"series"->JsNumber(rows.size),"input_length"->JsNumber(256),"output_length"->JsNumber(512),
        "csv_files"->JsNumber(256),"events_per_file"->JsNumber(256),"results"->JsArray(results),
        "notes"->JsString("Three runs after warmup per worker count; includes actor startup; same sbt JVM and warm file cache, heap sampled every 5 ms, not isolated RSS."))
      val destination=Path.of(args.headOption.getOrElse("output/actor-preparation-benchmark.json"))
      Files.createDirectories(destination.toAbsolutePath.getParent);Json.write(destination,result)
      println(result.prettyPrint)
    finally Using.resource(Files.walk(root))(_.iterator().asScala.toVector.reverse.foreach(Files.delete(_)))
