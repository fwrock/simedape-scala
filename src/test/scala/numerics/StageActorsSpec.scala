package org.interscity.htc.parity

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.util.concurrent.{CountDownLatch,TimeUnit,CancellationException}
import java.util.concurrent.atomic.{AtomicInteger,AtomicIntegerArray}

class StageActorsSpec extends AnyFlatSpec with Matchers:
  private def slots: Int = math.min(2,ActorRuntime.defaultBudget)
  "Stage actors" should "execute tasks once with bounded concurrency and caller-owned callbacks" in {
    val started=new CountDownLatch(slots)
    val active=new AtomicInteger;val peak=new AtomicInteger
    val calls=new AtomicIntegerArray(12)
    val caller=Thread.currentThread()
    val completed=scala.collection.mutable.ArrayBuffer.empty[Int]
    StageActors.run(12,2,progress=i=>{
      Thread.currentThread() shouldBe caller
      completed+=i
    }) { (index,guard)=>
      val n=active.incrementAndGet();peak.accumulateAndGet(n,(a,b)=>math.max(a,b))
      try
        started.countDown()
        require(started.await(5,TimeUnit.SECONDS),"Workers did not overlap")
        guard();calls.incrementAndGet(index)
      finally active.decrementAndGet()
    }
    peak.get() shouldBe slots
    active.get() shouldBe 0
    completed.sorted.toVector shouldBe (0 until 12).toVector
    (0 until 12).foreach(i=>calls.get(i) shouldBe 1)
  }

  it should "cancel active tasks cooperatively and drain them before returning" in {
    val active=new AtomicInteger;val launched=new AtomicInteger
    val error=intercept[CancellationException] {
      StageActors.run(20,2,check=()=>{
        if launched.get()>=slots then throw new CancellationException("requested")
      }) { (_,guard)=>
        active.incrementAndGet();launched.incrementAndGet()
        try while true do {guard();Thread.`yield`()}
        finally active.decrementAndGet()
      }
    }
    error.getMessage shouldBe "requested"
    active.get() shouldBe 0
    launched.get() shouldBe slots
  }

  it should "propagate worker failure and stop dispatching pending tasks" in {
    val started=new CountDownLatch(slots)
    val active=new AtomicInteger;val launched=new AtomicInteger
    val error=intercept[IllegalArgumentException] {
      StageActors.run(20,2) { (index,guard)=>
        active.incrementAndGet();launched.incrementAndGet();started.countDown()
        try
          require(started.await(5,TimeUnit.SECONDS))
          if index==0 then throw IllegalArgumentException("bad cluster")
          while true do {guard();Thread.`yield`()}
        finally active.decrementAndGet()
      }
    }
    error.getMessage shouldBe "bad cluster"
    active.get() shouldBe 0
    launched.get() shouldBe slots
  }

  it should "handle empty stages and reject invalid worker counts before starting" in {
    StageActors.run(0,1)((_,_)=>fail("Unexpected task"))
    intercept[IllegalArgumentException](StageActors.run(1,0)((_,_)=>()))
    intercept[IllegalArgumentException](StageActors.run(1,257)((_,_)=>()))
  }
