package org.interscity.htc.parity

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.util.concurrent.{CountDownLatch,TimeUnit}

class TrainingProgressSpec extends AnyFlatSpec with Matchers:
  "Clustering progress" should "reach the driver while its worker is still running" in {
    val delivered=new CountDownLatch(1)
    val driver=Thread.currentThread()
    val messages=scala.collection.mutable.ArrayBuffer.empty[String]
    val result=Training.withClusteringProgress(message=>{
      Thread.currentThread() shouldBe driver
      messages+=message
      if message.contains("assignment started") then delivered.countDown()
    },()=>()) { (report,guard)=>
      report("assignment started")
      // Completion depends on live delivery: buffering until task completion would deadlock.
      require(delivered.await(5,TimeUnit.SECONDS),"Progress was buffered until completion")
      guard();report("assignment finished");42
    }
    result shouldBe 42
    messages.toVector shouldBe Vector("K-Shape: assignment started","K-Shape: assignment finished")
  }

  it should "preserve pending diagnostics when the worker fails" in {
    val messages=scala.collection.mutable.ArrayBuffer.empty[String]
    val error=intercept[IllegalStateException] {
      Training.withClusteringProgress(message=>{messages+=message;()},()=>()) { (report,_)=>
        report("native kernel failed")
        throw IllegalStateException("fixture failure")
      }
    }
    error.getMessage shouldBe "fixture failure"
    messages.toVector shouldBe Vector("K-Shape: native kernel failed")
  }


  it should "emit a heartbeat while a numerical step has no new milestones" in {
    val heartbeat=new CountDownLatch(1)
    val messages=scala.collection.mutable.ArrayBuffer.empty[String]
    Training.withClusteringProgress(message=>{
      messages+=message
      if message.startsWith("K-Shape still running:") then heartbeat.countDown()
    },()=>()) { (report,guard)=>
      report("long numerical step")
      require(heartbeat.await(15,TimeUnit.SECONDS),"Missing clustering heartbeat")
      guard()
    }
    val status=messages.find(_.startsWith("K-Shape still running:")).get
    status should include("long numerical step")
    status should include("seconds elapsed")
    status should include("heap")
  }
