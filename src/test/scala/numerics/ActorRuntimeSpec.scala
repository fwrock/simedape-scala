package org.interscity.htc.parity

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.util.concurrent.{Executors,Callable,CountDownLatch,TimeUnit,CancellationException}
import java.util.concurrent.atomic.{AtomicBoolean,AtomicInteger}

class ActorRuntimeSpec extends AnyFlatSpec with Matchers:
  "DTW memory reservations" should "queue tasks until memory is released without blocking unrelated work" in ActorRuntime.scoped { runtime=>
    val executor=Executors.newSingleThreadExecutor()
    val started=new CountDownLatch(1);val release=new CountDownLatch(1)
    val active=new AtomicInteger;val peak=new AtomicInteger
    val reservation=runtime.memoryBudgetBytes/2+1
    try
      val job=executor.submit(new Callable[Unit]:
        def call(): Unit = StageActors.run(3,2,memoryBytes=reservation) { (_,guard)=>
          val n=active.incrementAndGet();peak.accumulateAndGet(n,(a,b)=>math.max(a,b))
          try
            started.countDown()
            require(release.await(10,TimeUnit.SECONDS),"Memory test release timed out")
            guard()
          finally active.decrementAndGet()
        }
      )
      started.await(5,TimeUnit.SECONDS) shouldBe true
      val snapshot=runtime.snapshot().get(5,TimeUnit.SECONDS)
      snapshot.reservedBytes shouldBe reservation
      if runtime.budget>1 then
        StageActors.one()(_=>42) shouldBe 42
      release.countDown();job.get(10,TimeUnit.SECONDS)
      peak.get() shouldBe 1
      runtime.snapshot().get(5,TimeUnit.SECONDS).reservedBytes shouldBe 0L
      intercept[IllegalArgumentException] {
        StageActors.run(1,1,memoryBytes=runtime.memoryBudgetBytes+1)((_,_)=>fail("Must not dispatch"))
      }.getMessage should include("exceeding")
    finally {release.countDown();executor.shutdownNow()}
  }

  "Shared runtime" should "bound concurrent stages by one JVM worker budget and reuse the worker system" in ActorRuntime.scoped { runtime=>
    org.bytedeco.openblas.global.openblas_full.openblas_get_num_threads() shouldBe 1
    val executor=Executors.newFixedThreadPool(2)
    val started=new CountDownLatch(runtime.budget)
    val release=new CountDownLatch(1)
    val active=new AtomicInteger;val peak=new AtomicInteger;val calls=new AtomicInteger
    try
      val jobs=Vector.fill(2)(executor.submit(new Callable[Unit]:
        def call(): Unit = ActorRuntime.scoped { same=>
          same.system shouldBe runtime.system
          StageActors.run(runtime.budget,runtime.budget) { (_,guard)=>
            val n=active.incrementAndGet();peak.accumulateAndGet(n,(a,b)=>math.max(a,b));started.countDown()
            try
              require(release.await(10,TimeUnit.SECONDS),"Test release timed out")
              guard();calls.incrementAndGet()
            finally active.decrementAndGet()
          }
        }
      ))
      started.await(10,TimeUnit.SECONDS) shouldBe true
      val deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(10)
      var snapshot=runtime.snapshot().get(5,TimeUnit.SECONDS)
      while snapshot.queued<runtime.budget && System.nanoTime()<deadline do
        Thread.`yield`();snapshot=runtime.snapshot().get(5,TimeUnit.SECONDS)
      snapshot.active shouldBe runtime.budget
      snapshot.queued should be >= runtime.budget
      peak.get() shouldBe runtime.budget
      release.countDown();jobs.foreach(_.get(10,TimeUnit.SECONDS))
      calls.get() shouldBe runtime.budget*2
      active.get() shouldBe 0
      peak.get() shouldBe runtime.budget
    finally {release.countDown();executor.shutdownNow()}
  }

  it should "cancel one stage without cancelling another run or poisoning reusable workers" in ActorRuntime.scoped { _=>
    val executor=Executors.newFixedThreadPool(2)
    val started=new CountDownLatch(1);val cancelled=new AtomicBoolean(false)
    val success=new AtomicInteger
    try
      val failing=executor.submit(new Callable[Boolean]:
        def call(): Boolean =
          try
            StageActors.run(20,1,check=()=>if cancelled.get() then throw new CancellationException("one run")) { (_,guard)=>
              started.countDown()
              while true do {guard();Thread.`yield`()}
            }
            false
          catch case _: CancellationException=>true
      )
      started.await(5,TimeUnit.SECONDS) shouldBe true
      val other=executor.submit(new Callable[Unit]:
        def call(): Unit = StageActors.run(12,2)((_,guard)=>{guard();success.incrementAndGet();()})
      )
      cancelled.set(true)
      failing.get(10,TimeUnit.SECONDS) shouldBe true
      other.get(10,TimeUnit.SECONDS)
      success.get() shouldBe 12
      StageActors.one()(_=>42) shouldBe 42
    finally {cancelled.set(true);executor.shutdownNow()}
  }

  it should "reject nested worker stages instead of waiting for its own pool" in {
    intercept[IllegalArgumentException] {
      StageActors.one()(_=>StageActors.one()(_=>1))
    }.getMessage should include("Nested actor stages")
  }

  "Run coordinator" should "preserve stage order and stop at failure while keeping callbacks on the driver" in ActorRuntime.scoped { runtime=>
    val driver=Thread.currentThread()
    val executed=scala.collection.mutable.ArrayBuffer.empty[Int]
    intercept[IllegalArgumentException] {
      RunActors.run(runtime,5,()=>()) { index=>
        Thread.currentThread() shouldBe driver
        executed+=index
        if index==2 then throw IllegalArgumentException("stage failed")
      }
    }.getMessage shouldBe "stage failed"
    executed.toVector shouldBe Vector(0,1,2)
    executed.clear()
    RunActors.run(runtime,3,()=>())(index=>{executed+=index;()})
    executed.toVector shouldBe Vector(0,1,2)
  }
