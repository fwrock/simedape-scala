package org.interscity.htc.parity

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import spray.json.*
import Json.*
import java.nio.file.{Files,Path}
import java.util.concurrent.{CountDownLatch,TimeUnit}
import scala.jdk.CollectionConverters.*
import scala.util.Using

class RunTelemetrySpec extends AnyFlatSpec with Matchers:
  private def temporary(test: Path=>Unit): Unit =
    val root=Files.createTempDirectory("run-telemetry-")
    try test(root)
    finally Using.resource(Files.walk(root))(_.iterator().asScala.toVector.reverse.foreach(Files.delete(_)))
  private def fake(): ()=>ResourceReading =
    var tick=0L
    ()=>{
      tick+=1
      ResourceReading(tick.toDouble,tick*1000000000L,obj("process_cpu_time_ns"->JsNumber(tick*500000000L),
        "heap_used_bytes"->JsNumber(tick*100),"heap_max_bytes"->JsNumber(10000),"rss_bytes"->JsNull,
        "gc_collections_total"->JsNumber(tick),"gc_time_ms_total"->JsNumber(tick*10),"available_processors"->JsNumber(4)))
    }
  "Run telemetry" should "retain phase totals, bounded samples and measured work without inventing unknown totals" in temporary { root=>
    val updates=scala.collection.mutable.ArrayBuffer.empty[JsObject]
    val monitor=new RunTelemetry(root,e=>{updates+=e;()},60,3,fake())
    try
      monitor.start(1,"data_load")
      monitor.phase(PhaseProgress("events",Some(0),unit="events"))
      monitor.phase(PhaseProgress("events",Some(100),unit="events"))
      (1 to 8).foreach(_=>monitor.sample())
      monitor.end("completed")
      val stage=Json.read(root.resolve("run_metrics.json")).field("stages").values.head
      stage.field("status").text() shouldBe "completed"
      stage.field("samples").values.size shouldBe 3
      stage.field("resources").field("cpu_cores_mean").number() shouldBe 0.5 +- 1e-9
      stage.field("resources").field("latest").field("cpu_percent_capacity").number() shouldBe 12.5 +- 1e-9
      stage.field("resources").field("peaks").field("heap_used_bytes").number() should be > 0d
      stage.field("resources").field("latest").field("rss_bytes") shouldBe JsNull
      val work=stage.field("phases").values.find(_.field("name").text()=="events").get.field("work")
      work.field("completed").number() shouldBe 100
      work.field("percent") shouldBe JsNull
      work.field("eta_seconds") shouldBe JsNull
      work.field("rate_per_second").number() should be > 0d
      updates.last.field("metrics").field("samples") shouldBe JsNull
      updates.last.field("metrics").field("status").text() shouldBe "completed"
    finally monitor.close()
  }

  it should "restart repeated operations, freeze completed phases and retain failed stage measurements" in temporary { root=>
    var latest=Json.empty
    val monitor=new RunTelemetry(root,e=>latest=e,60,5,fake())
    try
      monitor.start(1,"clustering")
      monitor.phase(PhaseProgress("assignment",Some(0),Some(10),"series"))
      monitor.phase(PhaseProgress("assignment",Some(5),Some(10),"series"))
      monitor.sample()
      latest.field("metrics").field("phases").values.last.field("work").field("percent").number() shouldBe 50
      monitor.phase(PhaseProgress("assignment",Some(0),Some(10),"series",restart=true))
      monitor.sample()
      val repeated=latest.field("metrics").field("phases").values.last
      repeated.field("invocations").int() shouldBe 2
      repeated.field("work").field("percent").number() shouldBe 0
      repeated.field("work").field("eta_seconds") shouldBe JsNull
      monitor.end("failed")
      val first=Json.read(root.resolve("run_metrics.json")).field("stages").values.head
      monitor.start(2,"later")
      monitor.sample();monitor.end("completed")
      val saved=Json.read(root.resolve("run_metrics.json")).field("stages").values.head
      saved shouldBe first
      saved.field("phases").values.last.field("status").text() shouldBe "failed"
    finally monitor.close()
  }

  it should "sample a running native operation independently and stop after close" in temporary { root=>
    val sampled=new CountDownLatch(3)
    val monitor=new RunTelemetry(root,_=>sampled.countDown(),0.05,4)
    monitor.start(1,"native_kernel")
    try sampled.await(3,TimeUnit.SECONDS) shouldBe true
    finally monitor.close()
    val record=Json.read(root.resolve("run_metrics.json"))
    record.field("stages").values.head.field("status").text() shouldBe "cancelled"
    monitor.sample();monitor.close()
    Json.read(root.resolve("run_metrics.json")) shouldBe record
  }

  it should "report unsupported resource probes as missing without failing the run" in temporary { root=>
    val monitor=new RunTelemetry(root,_=>(),60,3,()=>throw UnsupportedOperationException("fixture probe"))
    try
      monitor.start(1,"fixture");monitor.phase(PhaseProgress("work"));monitor.end("completed")
      val result=Json.read(root.resolve("run_metrics.json"))
      result.field("collection_errors").number() should be > 0d
      val stage=result.field("stages").values.head
      stage.field("status").text() shouldBe "completed"
      stage.field("resources").field("cpu_seconds") shouldBe JsNull
    finally monitor.close()
  }
