package org.interscity.htc.parity

import spray.json.*
import Json.*
import java.nio.file.{Files,Path}
import java.util.concurrent.{CancellationException,Executors,CompletableFuture,TimeUnit,TimeoutException}
import java.util.concurrent.atomic.AtomicBoolean
import org.apache.pekko.actor.typed.{ActorRef,ActorSystem,Behavior}
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import scala.concurrent.{ExecutionContext,Future}
import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.{Try,Success,Failure,Using}

/** Durable job metadata; numerical work executes outside Pekko's actor and HTTP dispatchers. */
final class Jobs(root: Path,parallelism: Int=1,writeRecord: (Path,JsValue)=>Unit=(p,v)=>Json.write(p,v),
  selectionParallelism: Int=1,selectionMaxParallelism: Int=ActorRuntime.defaultBudget,
  shutdownSeconds: Double=sys.env.get("SIMEDAPE_SHUTDOWN_SECONDS").fold(15.0)(_.toDouble))(using system: ActorSystem[?]) extends AutoCloseable:
  require(parallelism>=1 && parallelism<=256,"Job parallelism must be in [1,256]")
  require(selectionMaxParallelism>=1 && selectionMaxParallelism<=256,"Selection concurrency cap must be in [1,256]")
  require(selectionParallelism>=1 && selectionParallelism<=selectionMaxParallelism,"Selection concurrency exceeds service cap")
  require(shutdownSeconds>0 && shutdownSeconds<=300,"SIMEDAPE_SHUTDOWN_SECONDS must be in (0,300]")
  Files.createDirectories(root)
  private val schedulingFile=root.resolve(".selection-scheduling")
  @volatile private var selectionLimit=if Files.isRegularFile(schedulingFile) then math.min(selectionMaxParallelism,Json.read(schedulingFile).field("selection_parallelism").int(selectionParallelism)) else selectionParallelism
  require(selectionLimit>=1 && selectionLimit<=selectionMaxParallelism,"Saved selection concurrency exceeds service cap")
  private val lock=new Object
  private val records=mutable.LinkedHashMap.empty[String,JsObject]
  private val flags=scala.collection.concurrent.TrieMap.empty[String,AtomicBoolean]
  private val closed=new AtomicBoolean(false)
  private val shutdownAck=new CompletableFuture[Unit]()
  private val closeDone=new CompletableFuture[Unit]()
  private val executor=Executors.newVirtualThreadPerTaskExecutor()
  private given ExecutionContext=ExecutionContext.fromExecutor(executor)
  def now: JsNumber = num(System.currentTimeMillis()/1000.0).asInstanceOf[JsNumber]
  private def appendLog(row: JsObject,message: String): JsObject =
    val entry=JsString(s"[${java.time.Instant.now()}] $message")
    row.copyFields("logs"->JsArray((row.field("logs").values:+entry).takeRight(1000)))
  private def interruptedMetrics(value: JsValue): JsValue = value match
    case metrics: JsObject if metrics.field("status").text()=="running"=>
      JsObject(metrics.fields++Map("status"->JsString("failed"),"interrupted"->JsBoolean(true),"current_phase"->JsNull,
        "phases"->JsArray(metrics.field("phases").values.map { phase=>
          if phase.field("status").text()=="running" then JsObject(phase.asJsObject.fields+("status"->JsString("failed"))) else phase
        })))
    case other=>other
  private def resourceSummary(stage: JsValue): String =
    val resources=stage.field("metrics").field("resources")
    def formatted(value: JsValue,scale: Double=1.0): String =
      if value==JsNull then "unavailable" else "%.2f".formatLocal(java.util.Locale.ROOT,value.number()/scale)
    if resources==JsNull then ""
    else s"; CPU ${formatted(resources.field("cpu_seconds"))}s (${formatted(resources.field("cpu_cores_mean"))} cores mean); sampled heap peak ${formatted(resources.field("peaks").field("heap_used_bytes"),1073741824.0)} GiB; RSS peak ${formatted(resources.field("peaks").field("rss_bytes"),1073741824.0)} GiB"
  private def recoverInterrupted(row: JsObject): JsObject =
    val progress=row.field("progress").asJsObject
    val stage=progress.field("current_stage").text("unknown")
    val message=s"Service restarted before job completion (stage: $stage). The process exit reason is unavailable; check container logs and JVM heap settings. Start a new run to retry."
    val stages=progress.field("stages").values.map { value=>
      if value.field("status").text()!="running" then value
      else JsObject(value.asJsObject.fields++Map("status"->JsString("failed"),"metrics"->interruptedMetrics(value.field("metrics"))))
    }
    val output=row.field("meta").field("output_dir").text()
    if output.nonEmpty then
      Try {
        val file=Path.of(output).resolve("run_metrics.json")
        if Files.isRegularFile(file) then
          val saved=Json.read(file).asJsObject
          Json.write(file,JsObject(saved.fields+("stages"->JsArray(saved.field("stages").values.map(interruptedMetrics)))))
      }
    appendLog(row.copyFields("status"->JsString("failed"),"finished_at"->now,"error"->JsString(message),
      "progress"->JsObject(progress.fields+("stages"->JsArray(stages)))),s"ERROR: $message")
  private def persist(id: String,strict: Boolean=false): Unit =
    val record=records(id)
    val clean=JsObject(record.fields-"persistence_error")
    try
      writeRecord(root.resolve(s"$id.json"),clean)
      records(id)=clean
    catch case error: java.io.IOException=>
      if strict then throw error
      // A full metadata filesystem must not kill the coordinator and strand other jobs.
      val message=s"Run metadata could not be saved: $error. The latest state is available in memory until storage is writable again."
      records(id)=JsObject(record.fields+("persistence_error"->JsString(message)))
      if record.field("persistence_error").text()!=message then System.err.println(message)
  Using.resource(Files.list(root))(_.iterator().asScala.filter(_.toString.endsWith(".json")).foreach { file=>
    val record=Selection.read(file).asJsObject;val id=record.field("run_id").text()
    val saved=if Set("queued","running")(record.field("status").text()) then recoverInterrupted(record) else record
    records(id)=saved;persist(id)
  })
  private sealed trait Command
  private case class Submit(id: String,run: ()=>JsObject,selection: Boolean) extends Command
  private case class Done(id: String,result: Try[JsObject],selection: Boolean) extends Command
  private case class ConfigureSelection(limit: Int,reply: CompletableFuture[JsObject]) extends Command
  private case object Shutdown extends Command
  private val coordinator: ActorRef[Command]=system.systemActorOf(Behaviors.setup[Command] { ctx=>
    val pending=mutable.Queue.empty[Submit];var active=0;var activeSelections=0;var stopping=false
    def launch(): Unit =
      while !closed.get() && pending.nonEmpty && Jobs.mayLaunch(pending.head.selection,active,activeSelections,parallelism,selectionLimit) do
        val job=pending.dequeue()
        lock.synchronized {
          if !closed.get() && !cancelled(job.id) then
            if job.selection then activeSelections+=1 else active+=1
            update(job.id)(_.copyFields("status"->JsString("running"),"started_at"->now))
            ctx.pipeToSelf(Future(job.run()))(out=>Done(job.id,out,job.selection))
        }
    def settled(): Behavior[Command] =
      if stopping && active==0 && activeSelections==0 then {shutdownAck.complete(());Behaviors.stopped} else Behaviors.same
    Behaviors.receiveMessage {
      case submit: Submit=>pending.enqueue(submit);launch();Behaviors.same
      case ConfigureSelection(limit,reply)=>
        try
          Json.write(schedulingFile,obj("selection_parallelism"->JsNumber(limit)))
          selectionLimit=limit;launch();reply.complete(scheduling)
        catch case scala.util.control.NonFatal(error)=>reply.completeExceptionally(error)
        Behaviors.same
      case Done(id,result,selection)=>
        if selection then activeSelections-=1 else active-=1
        update(id) { row=>
          if cancelled(id) || result.failed.toOption.exists(_.isInstanceOf[CancellationException]) then row.copyFields("status"->JsString("cancelled"),"finished_at"->now)
          else result match
            case Success(value)=>row.copyFields("status"->JsString("completed"),"finished_at"->now,"result"->value)
            case Failure(error)=>row.copyFields("status"->JsString("failed"),"finished_at"->now,"error"->JsString(error.toString))
        }
        launch();settled()
      case Shutdown=>stopping=true;pending.clear();settled()
    }
  },s"native-jobs-${java.util.UUID.randomUUID().toString}")
  extension (row: JsObject) private def copyFields(fields: (String,JsValue)*): JsObject = JsObject(row.fields++fields)
  private def update(id: String)(f: JsObject=>JsObject): Unit = lock.synchronized { records(id)=f(records(id));persist(id) }
  private def cancelled(id: String): Boolean = flags.get(id).exists(_.get())
  def scheduling: JsObject = obj("job_parallelism"->JsNumber(parallelism),"selection_parallelism"->JsNumber(selectionLimit),
    "selection_max_parallelism"->JsNumber(selectionMaxParallelism),"exclusive_selection_lane"->JsBoolean(true))
  def configureSelection(limit: Int): CompletableFuture[JsObject] =
    require(limit>=1 && limit<=selectionMaxParallelism,s"selection_parallelism must be in [1,$selectionMaxParallelism]")
    require(!closed.get(),"Job manager is closed")
    val reply=new CompletableFuture[JsObject]()
    coordinator ! ConfigureSelection(limit,reply);reply
  def contains(id: String): Boolean = lock.synchronized(records.contains(id))
  def get(id: String): JsObject = lock.synchronized(records.getOrElse(id,throw new java.io.FileNotFoundException(s"Unknown run: $id")))
  def list: Vector[JsObject] = lock.synchronized(records.values.toVector.sortBy(-_.field("created_at").number()))
  def cancel(id: String): Boolean = lock.synchronized {
    val row=get(id)
    if !Set("queued","running")(row.field("status").text()) then false
    else
      flags.getOrElseUpdate(id,new AtomicBoolean()).set(true)
      if row.field("status").text()=="queued" then update(id)(_.copyFields("status"->JsString("cancelled"),"finished_at"->now))
      true
  }
  def submit(config: RunConfig,stages: Vector[StageRequest],output: Path,input: Option[Path],name: String="",configRef: JsValue=JsNull,recovery: Option[TrainingRecovery]=None): String =
    Pipeline.validate(stages)
    val id=java.util.UUID.randomUUID().toString.replace("-","")
    val selectionJob=Jobs.isParallelSelection(stages,input,recovery)
    val meta=obj("scenario_name"->JsString(config.name),"output_dir"->JsString(output.toAbsolutePath.toString),"data_source"->config.sourceDescription,
      "training"->JsBoolean(recovery.nonEmpty || Pipeline.isTrainingRun(stages,config.json.field("checkpoint_data").bool())),
      "resume_of"->recovery.map(r=>JsString(r.sourceId)).getOrElse(JsNull),"recovery"->recovery.map(_.json).getOrElse(JsNull),
      "config"->configRef,"stages"->strings(stages.map(_.name)),"stage_params"->JsObject(stages.map(s=>s.name->s.params).toMap),
      "clustering_file"->config.clustering.field("output_file",JsString("clustering")),
      "execution"->obj("job_class"->JsString(if selectionJob then "selection" else "general"),"worker_budget"->JsNumber(ActorRuntime.defaultBudget),"worker_threads"->JsString("virtual"),"io_workers"->JsNumber(BlockingIo.parallelism),"java_version"->JsString(System.getProperty("java.version")),"coordinator"->JsString("pekko"),"heap_max_bytes"->JsNumber(Runtime.getRuntime.maxMemory())))
    val progress=obj("total"->JsNumber(stages.size),"completed"->JsNumber(0),"percent"->JsNumber(0),"current_index"->JsNull,"current_stage"->JsNull,
      "stages"->JsArray(stages.map(s=>obj("name"->JsString(s.name),"status"->JsString("pending"),"started_at"->JsNull,"elapsed"->JsNull))))
    lock.synchronized {
      require(!closed.get(),"Job manager is closed")
      require(!records.values.exists(r=>Set("queued","running")(r.field("status").text()) && Path.of(r.field("meta").field("output_dir").text()).toAbsolutePath.normalize()==output.toAbsolutePath.normalize()),"Another active run owns this output directory")
      flags(id)=new AtomicBoolean(false)
      records(id)=obj("run_id"->JsString(id),"name"->JsString(name),"status"->JsString("queued"),"created_at"->now,"started_at"->JsNull,"finished_at"->JsNull,
        "logs"->JsArray(),"result"->JsNull,"error"->JsNull,"meta"->meta,"progress"->progress)
      try persist(id,strict=true)
      catch case error: java.io.IOException=>
        records.remove(id);flags.remove(id);throw error
    }
    def check(): Unit = if cancelled(id) || Thread.currentThread().isInterrupted then throw new CancellationException("Run cancelled")
    def log(message: String): Unit = update(id)(row=>appendLog(row,message))
    def onProgress(event: JsObject): Unit = update(id) { row=>
      val p=row.field("progress");val index=event.field("index").int()-1;val kind=event.field("event").text()
      val stageRows=p.field("stages").values
      if kind=="stage_metrics" then
        val metrics=event.field("metrics")
        val changed=stageRows.updated(index,JsObject(stageRows(index).asJsObject.fields++Map("metrics"->metrics,"elapsed"->metrics.field("elapsed_seconds"))))
        row.copyFields("progress"->JsObject(p.asJsObject.fields+("stages"->JsArray(changed))))
      else {
        val changed=if index<0 then stageRows else stageRows.updated(index,JsObject(stageRows(index).asJsObject.fields++Map(
          "status"->JsString(if kind=="stage_start" then "running" else if kind=="stage_end" then "completed" else event.field("status").text("failed")),
          "started_at"->(if kind=="stage_start" then now else stageRows(index).field("started_at")),"elapsed"->event.field("elapsed"))))
        val completed=changed.count(_.field("status").text()=="completed")
        val done=kind=="pipeline_end"
        val message=kind match
          case "stage_start"=>s"Stage ${index+1}/${stages.size}: ${event.field("name").text()} started"
          case "stage_end"=>s"Stage ${index+1}/${stages.size}: ${event.field("name").text()} completed in ${"%.1f".formatLocal(java.util.Locale.ROOT,event.field("elapsed").number())}s"
          case "stage_failed"=>s"ERROR: ${event.field("name").text()} failed: ${event.field("error").text()}"
          case "pipeline_start"=>s"Pipeline started: ${stages.map(_.name).mkString(" → ")}; Java ${System.getProperty("java.version")}; virtual workers; I/O concurrency ${BlockingIo.parallelism}; JVM heap max ${Runtime.getRuntime.maxMemory()/1073741824.0} GiB"
          case "pipeline_end"=>s"Pipeline completed in ${"%.1f".formatLocal(java.util.Locale.ROOT,event.field("elapsed").number())}s"
          case _=>kind
        val summary=if index>=0 && Set("stage_end","stage_failed")(kind) then resourceSummary(changed(index)) else ""
        appendLog(row,message+summary).copyFields("progress"->obj("total"->JsNumber(stages.size),"completed"->JsNumber(completed),"percent"->num(100.0*completed/stages.size),
          "current_index"->(if done then JsNull else event.field("index",p.field("current_index"))),"current_stage"->(if done then JsNull else event.field("name",p.field("current_stage"))),"stages"->JsArray(changed)))
      }
    }
    coordinator ! Submit(id,()=>new Pipeline(config,output,input,log,()=>check(),recovery).run(stages,onProgress),selectionJob)
    id
  def close(): Unit =
    if closed.compareAndSet(false,true) then
      // Cancellation must not wait for a metadata writer holding the record lock.
      flags.values.foreach(_.set(true))
      executor.shutdown()
      if !system.whenTerminated.isCompleted then coordinator ! Shutdown
      Thread.ofVirtual().name("simedape-job-drain").start(()=>{
        try {drain();closeDone.complete(())}
        catch case scala.util.control.NonFatal(error)=>closeDone.completeExceptionally(error)
      })
    try closeDone.get(math.max(1L,(shutdownSeconds*1000).toLong),TimeUnit.MILLISECONDS)
    catch
      case _: TimeoutException=>
        executor.shutdownNow()
        Thread.ofVirtual().start(()=>System.err.println("SimEDaPE shutdown deadline reached; blocked I/O/metadata may still be outstanding"))
      case _: InterruptedException=>executor.shutdownNow();Thread.currentThread().interrupt()
      case error: java.util.concurrent.ExecutionException=>System.err.println(s"SimEDaPE shutdown cleanup failed: ${error.getCause}")

  private def drain(): Unit =
    lock.synchronized {
      records.keys.toVector.foreach { id=>
        if records(id).field("status").text()=="queued" then update(id)(_.copyFields("status"->JsString("cancelled"),"finished_at"->now))
      }
    }
    val deadline=System.nanoTime()+(shutdownSeconds*1000000000L).toLong
    while !executor.isTerminated && System.nanoTime()<deadline do executor.awaitTermination(50,TimeUnit.MILLISECONDS)
    if !executor.isTerminated then
      executor.shutdownNow()
      System.err.println("SimEDaPE shutdown deadline reached; cancellation was requested but blocked native/filesystem I/O may still be outstanding")
    while !shutdownAck.isDone && !system.whenTerminated.isCompleted && System.nanoTime()<deadline do
      try shutdownAck.get(50,TimeUnit.MILLISECONDS)
      catch case _: TimeoutException=>()
    if !shutdownAck.isDone then
      lock.synchronized {
        records.keys.toVector.foreach { id=>
          if Set("queued","running")(records(id).field("status").text()) then update(id)(row=>appendLog(row.copyFields("status"->JsString("failed"),"finished_at"->now,
            "error"->JsString("Shutdown completed before this job drained; cancellation was requested and blocked I/O may still be outstanding")),"Shutdown deadline/system termination prevented confirmation of job cleanup"))
        }
      }
      shutdownAck.complete(())


private[parity] object Jobs:
  def isParallelSelection(stages: Vector[StageRequest],input: Option[Path],recovery: Option[TrainingRecovery]=None): Boolean =
    input.nonEmpty && recovery.isEmpty && stages.exists(_.name=="selection") &&
      stages.forall(s=>Set("data_load","process_dataset","selection")(s.name)) &&
      stages.filter(_.name=="selection").forall(_.params.field("strategy").text("random")!="centroid_nearest")
  /** FIFO: a queued ordinary job waits for selections to drain, and vice versa. */
  def mayLaunch(selection: Boolean,active: Int,activeSelections: Int,jobs: Int,selections: Int): Boolean =
    if selection then active==0 && activeSelections<selections else activeSelections==0 && active<jobs
