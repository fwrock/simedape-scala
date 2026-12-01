package org.interscity.htc.parity

import org.apache.pekko.actor.typed.{Behavior,PostStop}
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import java.util.concurrent.{CompletableFuture,ConcurrentLinkedQueue,ExecutionException,TimeUnit,TimeoutException,CancellationException}
import java.util.concurrent.atomic.AtomicReference
import scala.collection.mutable
import scala.util.{Failure,Success}

/** Stage scheduling uses the shared budget; callbacks stay on the calling job thread. */
private[parity] object StageActors:
  def one[A](check: ()=>Unit=()=>())(compute: (()=>Unit)=>A): A =
    var value: Option[A]=None
    run(1,1,check) { (_,guard)=>value=Some(compute(guard)) }
    value.get

  // This synchronous bridge is used by CLI/job threads, never by an actor receive handler.
  def run(count: Int,parallelism: Int,check: ()=>Unit=()=>(),progress: Int=>Unit=_=>(),memoryBytes: Long=0L)
      (compute: (Int,()=>Unit)=>Unit): Unit =
    require(count>=0 && parallelism>=1 && parallelism<=256,"Invalid task count or parallelism (1..256)")
    require(memoryBytes>=0,"Negative task memory reservation")
    require(!ActorRuntime.onWorker,"Nested actor stages must be scheduled from the run driver")
    check()
    if count==0 then return
    val lease=ActorRuntime.acquire()
    val runtime=lease.runtime
    if memoryBytes>runtime.memoryBudgetBytes then
      lease.close()
      throw IllegalArgumentException(s"DTW task needs an estimated $memoryBytes bytes, exceeding SIMEDAPE_DTW_MEMORY_MB budget (${runtime.memoryBudgetBytes} bytes)")
    val aborted=new AtomicReference[Throwable]()
    val completed=new ConcurrentLinkedQueue[Integer]()
    val done=new CompletableFuture[Unit]()
    def guard(): Unit = Option(aborted.get()).foreach(throw _)
    def fail(error: Throwable): Unit = {aborted.compareAndSet(null,error);()}
    val coordinator: Behavior[ActorRuntime.Result]=Behaviors.setup { ctx=>
      val active=mutable.Set.empty[Int]
      var next=0
      def dispatch(): Unit =
        if aborted.get()==null && next<count then
          val index=next;next+=1;active+=index
          runtime.submit(index,()=>{
            try {guard();compute(index,()=>guard());guard()}
            catch case scala.util.control.NonFatal(error)=>
              fail(error)
              throw error
          },ctx.self,memoryBytes)
      for _<-0 until math.min(count,math.min(parallelism,runtime.budget)) do dispatch()
      def settle(): Behavior[ActorRuntime.Result] =
        if active.isEmpty then
          Option(aborted.get()) match
            case Some(error)=>done.completeExceptionally(error)
            case None=>done.complete(())
          Behaviors.stopped
        else Behaviors.same
      if active.isEmpty then settle()
      else
        Behaviors.receiveMessage[ActorRuntime.Result] {
          case ActorRuntime.Result(index,result) if active.remove(index)=>
            result match
              case Success(_)=>completed.add(index)
              case Failure(error)=>fail(error)
            dispatch();settle()
          case _=>Behaviors.same
        }.receiveSignal {
          case (_,PostStop)=>
            done.completeExceptionally(IllegalStateException("Stage coordinator stopped before completion"))
            Behaviors.same
        }
    }
    runtime.system.systemActorOf(coordinator,s"stage-${java.util.UUID.randomUUID()}")
    runtime.system.whenTerminated.onComplete { _=>
      done.completeExceptionally(IllegalStateException("Stage actor system terminated before completion"))
    }(scala.concurrent.ExecutionContext.parasitic)
    var interrupted=false
    def observe(): Unit =
      if aborted.get()==null then
        try
          check()
          var index=completed.poll()
          while index!=null do
            progress(index);index=completed.poll()
        catch case scala.util.control.NonFatal(error)=>fail(error)
    try
      var finished=false
      while !finished do
        observe()
        try
          done.get(50,TimeUnit.MILLISECONDS);finished=true
        catch
          case _: TimeoutException=>()
          case _: InterruptedException=>
            interrupted=true;fail(new java.util.concurrent.CancellationException("Stage interrupted"))
          case error: ExecutionException=>throw error.getCause
          // Java 25 may wrap a cancelled CompletableFuture with a new exception named "get".
          case error: CancellationException=>throw Option(aborted.get()).getOrElse(Option(error.getCause).getOrElse(error))
      observe();guard()
    finally
      fail(new java.util.concurrent.CancellationException("Stage stopped"))
      lease.close()
      if interrupted then Thread.currentThread().interrupt()
