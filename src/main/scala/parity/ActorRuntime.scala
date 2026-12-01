package org.interscity.htc.parity

import org.apache.pekko.actor.typed.{ActorRef,ActorSystem,Behavior,DispatcherSelector}
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import com.typesafe.config.ConfigFactory
import java.util.concurrent.CompletableFuture
import scala.collection.mutable
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.util.Try

/** A reference-counted JVM runtime: overlapping runs share workers, idle runtimes terminate. */
private[parity] object ActorRuntime:
  private lazy val nativeConfigured: Unit =
    // Actor workers provide parallelism; nested BLAS pools would multiply the JVM budget.
    org.bytedeco.openblas.global.openblas_full.openblas_set_num_threads(1)
  private val workerScope=new ThreadLocal[Boolean]:
    override def initialValue(): Boolean = false
  def onWorker: Boolean = workerScope.get()
  def defaultBudget: Int =
    val value=sys.env.get("SIMEDAPE_WORKERS").fold(math.min(8,java.lang.Runtime.getRuntime.availableProcessors()))(_.toInt)
    require(value>=1 && value<=256,"SIMEDAPE_WORKERS must be in [1,256]")
    value
  def workers(variable: String): Int =
    val value=sys.env.get(variable).fold(defaultBudget)(_.toInt)
    require(value>=1 && value<=256,s"$variable must be in [1,256]")
    value

  private[parity] final case class Result(index: Int,outcome: Try[Unit])
  private sealed trait Command
  private case class Submit(index: Int,compute: ()=>Unit,replyTo: ActorRef[Result],memoryBytes: Long) extends Command
  private case class Finished(worker: ActorRef[Work],task: Submit,outcome: Try[Unit]) extends Command
  private case class Lost(worker: ActorRef[Work]) extends Command
  private case class Inspect(reply: CompletableFuture[Snapshot]) extends Command
  private case class Work(task: Submit)
  final case class Snapshot(budget: Int,active: Int,queued: Int,reservedBytes: Long=0L)

  final class Runtime private[ActorRuntime](val budget: Int):
    val memoryBudgetBytes: Long = sys.env.get("SIMEDAPE_DTW_MEMORY_MB").map(_.trim).filter(_.nonEmpty).fold(java.lang.Runtime.getRuntime.maxMemory()/4) { value=>
      val mb=value.toLong
      require(mb>0 && mb<=Long.MaxValue/1048576,"SIMEDAPE_DTW_MEMORY_MB must be a positive MiB count")
      mb*1048576
    }
    private val tasks=java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()
    private val behavior: Behavior[Command]=Behaviors.setup { ctx=>
      val idle=mutable.Queue.empty[ActorRef[Work]]
      val active=mutable.Map.empty[ActorRef[Work],Submit]
      val pending=mutable.ArrayBuffer.empty[Submit]
      var serial=0L
      var reserved=0L
      def spawn(): Unit =
        serial+=1
        val ref=ctx.spawn(Behaviors.setup[Work] { child=>
          Behaviors.receiveMessage { message=>
            // The actor remains the bounded task owner; blocking file I/O runs on a virtual thread.
            val task=message.task
            java.util.concurrent.CompletableFuture.supplyAsync[Try[Unit]](()=>{
              workerScope.set(true)
              try Try(task.compute()) finally workerScope.remove()
            },tasks).whenComplete((result,error)=>{
              ctx.self ! Finished(child.self,task,if error==null then result else scala.util.Failure(error))
            })
            Behaviors.same
          }
        },s"worker-$serial",DispatcherSelector.fromConfig("simedape.stage-worker-dispatcher"))
        ctx.watchWith(ref,Lost(ref));idle.enqueue(ref)
      def dispatch(): Unit =
        // Select the oldest task that fits; memory-heavy DTW must not block
        // unrelated small tasks or occupy a worker while waiting for memory.
        var fitting=pending.indexWhere(_.memoryBytes<=memoryBudgetBytes-reserved)
        while idle.nonEmpty && fitting>=0 do
          val task=pending.remove(fitting);val worker=idle.dequeue()
          reserved+=task.memoryBytes
          active(worker)=task;worker ! Work(task)
          fitting=pending.indexWhere(_.memoryBytes<=memoryBudgetBytes-reserved)
      for _<-0 until budget do spawn()
      Behaviors.receiveMessage {
        case task: Submit=>pending.append(task);dispatch();Behaviors.same
        case Finished(worker,task,result) if active.get(worker).contains(task)=>
          active.remove(worker);reserved-=task.memoryBytes;idle.enqueue(worker)
          task.replyTo ! Result(task.index,result)
          dispatch();Behaviors.same
        case Lost(worker)=>
          active.remove(worker).foreach { task=>
            reserved-=task.memoryBytes
            task.replyTo ! Result(task.index,scala.util.Failure(IllegalStateException("Numerical worker terminated before replying")))
          }
          idle.dequeueAll(_==worker)
          spawn();dispatch();Behaviors.same
        case Inspect(reply)=>reply.complete(Snapshot(budget,active.size,pending.size,reserved));Behaviors.same
        case _=>Behaviors.same
      }
    }
    private val config=ConfigFactory.parseString(s"simedape.stage-worker-dispatcher.thread-pool-executor.fixed-pool-size=$budget").withFallback(ConfigFactory.load())
    private val actorSystem=ActorSystem(behavior,s"simedape-runtime-${java.util.UUID.randomUUID()}",config)
    val system: ActorSystem[?]=actorSystem
    def submit(index: Int,compute: ()=>Unit,replyTo: ActorRef[Result],memoryBytes: Long=0L): Unit = actorSystem ! Submit(index,compute,replyTo,memoryBytes)
    def stopTasks(): Unit = {tasks.shutdownNow();()}
    def snapshot(): CompletableFuture[Snapshot] =
      val result=new CompletableFuture[Snapshot]();actorSystem ! Inspect(result);result

  private var current: Option[Runtime]=None
  private var references=0
  private val scope=new ThreadLocal[Int]:
    override def initialValue(): Int = 0
  def inRun: Boolean = scope.get()>0

  final class Lease private[ActorRuntime](val runtime: Runtime) extends AutoCloseable:
    private var closed=false
    def close(): Unit =
      val stop=ActorRuntime.synchronized {
        if closed then false
        else
          closed=true;references-=1
          if references==0 then {current=None;true} else false
      }
      if stop then
        runtime.system.terminate()
        try Await.ready(runtime.system.whenTerminated,30.seconds)
        finally runtime.stopTasks()

  def acquire(): Lease = synchronized {
    nativeConfigured
    val runtime=current.getOrElse {val created=new Runtime(defaultBudget);current=Some(created);created}
    references+=1;new Lease(runtime)
  }

  def scoped[A](body: Runtime=>A): A =
    val lease=acquire();scope.set(scope.get()+1)
    try body(lease.runtime)
    finally {scope.set(scope.get()-1);lease.close()}
