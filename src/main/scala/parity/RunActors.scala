package org.interscity.htc.parity

import org.apache.pekko.actor.typed.PostStop
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import java.util.concurrent.{CompletableFuture,ExecutionException,LinkedBlockingQueue,TimeUnit,CancellationException}
import scala.util.{Try,Success,Failure}

/** The coordinator grants one stage at a time; the calling job thread owns mutable pipeline state. */
private[parity] object RunActors:
  private sealed trait Command
  private case class Finished(index: Int,result: Try[Unit]) extends Command
  private case class Abort(error: Throwable) extends Command

  def run(runtime: ActorRuntime.Runtime,count: Int,check: ()=>Unit)(execute: Int=>Unit): Unit =
    require(count>0,"A run requires at least one stage")
    val grants=new LinkedBlockingQueue[Integer](1)
    val done=new CompletableFuture[Unit]()
    val behavior=Behaviors.setup[Command] { _=>
      var current=0
      grants.add(current)
      Behaviors.receiveMessage[Command] {
        case Finished(index,result) if index==current=>
          result match
            case Failure(error)=>done.completeExceptionally(error);Behaviors.stopped
            case Success(_)=>
              current+=1
              if current==count then {done.complete(());Behaviors.stopped}
              else {grants.add(current);Behaviors.same}
        case Abort(error)=>done.completeExceptionally(error);Behaviors.stopped
        case _=>Behaviors.same
      }.receiveSignal {
        case (_,PostStop)=>done.completeExceptionally(IllegalStateException("Run coordinator stopped before completion"));Behaviors.same
      }
    }
    val ref=runtime.system.systemActorOf(behavior,s"run-${java.util.UUID.randomUUID()}")
    runtime.system.whenTerminated.onComplete(_=>done.completeExceptionally(IllegalStateException("Run actor system terminated before completion")))(scala.concurrent.ExecutionContext.parasitic)
    var interrupted=false
    var awaitingFinal=false
    try
      while !done.isDone do
        try
          val index=grants.poll(50,TimeUnit.MILLISECONDS)
          if index!=null && !awaitingFinal then
            val result=Try {check();execute(index);check()}
            awaitingFinal=result.isFailure
            ref ! Finished(index,result)
          else if !awaitingFinal && !done.isDone then
            try check()
            catch case scala.util.control.NonFatal(error)=>
              awaitingFinal=true;ref ! Abort(error)
        catch case _: InterruptedException=>
          interrupted=true
          if !awaitingFinal then
            awaitingFinal=true;ref ! Abort(new CancellationException("Run interrupted"))
      try done.get()
      catch
        case error: ExecutionException=>throw error.getCause
        case error: CancellationException if error.getCause!=null=>throw error.getCause
    finally
      if !done.isDone then ref ! Abort(new CancellationException("Run stopped"))
      if interrupted then Thread.currentThread().interrupt()
