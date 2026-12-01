package org.interscity.htc.parity

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.apache.pekko.actor.testkit.typed.scaladsl.ActorTestKit
import org.apache.pekko.actor.typed.ActorSystem
import java.nio.file.Files
import java.net.InetSocketAddress
import com.sun.net.httpserver.HttpServer
import java.util.concurrent.{Executors,Callable,CountDownLatch,TimeUnit}
import spray.json.*
import Json.*
import scala.jdk.CollectionConverters.*
import scala.util.Using

class ActorJobsSpec extends AnyFlatSpec with Matchers:
  "Native job shutdown" should "cancel queued jobs, drain active runs and reject further submissions" in {
    val kit=ActorTestKit("ActorJobsSpec")
    given ActorSystem[?]=kit.system
    val root=Files.createTempDirectory("actor-jobs-")
    val release=new CountDownLatch(1);val started=new CountDownLatch(1)
    val server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0)
    server.createContext("/",exchange=>{
      started.countDown();require(release.await(10,TimeUnit.SECONDS))
      val body=Vector(1,2).map(i=>obj("link_id"->JsString("1"),"tick"->JsNumber(i),"vehicle_id"->JsString(s"v$i"),"vehicle_count_on_link"->JsNumber(i)).compactPrint).mkString("\n").getBytes(java.nio.charset.StandardCharsets.UTF_8)
      exchange.sendResponseHeaders(200,body.length);exchange.getResponseBody.write(body);exchange.close()
    });server.start()
    val cfg=RunConfig(obj("data_source"->JsString("clickhouse"),"intervals"->obj("end_time"->JsNumber(60),"interval_size"->JsNumber(60)),
      "clickhouse"->obj("host"->JsString("127.0.0.1"),"port"->JsNumber(server.getAddress.getPort))))
    val executor=Executors.newSingleThreadExecutor()
    val jobs=new Jobs(root.resolve("jobs"),1)
    try
      val first=jobs.submit(cfg,Vector(StageRequest("data_load")),root.resolve("first"),None)
      started.await(5,TimeUnit.SECONDS) shouldBe true
      val second=jobs.submit(cfg,Vector(StageRequest("data_load")),root.resolve("second"),None)
      jobs.get(first).field("status").text() shouldBe "running"
      jobs.get(first).field("progress").field("stages").values.head.field("metrics").field("status").text() shouldBe "running"
      jobs.get(second).field("status").text() shouldBe "queued"
      val closing=executor.submit(new Callable[Unit]:
        def call(): Unit = jobs.close()
      )
      val closingDeadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(5)
      while jobs.get(second).field("status").text()!="cancelled" && System.nanoTime()<closingDeadline do Thread.`yield`()
      jobs.get(second).field("status").text() shouldBe "cancelled"
      closing.isDone shouldBe false
      release.countDown()
      closing.get(10,TimeUnit.SECONDS)
      jobs.get(first).field("status").text() shouldBe "cancelled"
      jobs.get(first).field("progress").field("stages").values.head.field("metrics").field("status").text() shouldBe "cancelled"
      intercept[IllegalArgumentException] {jobs.submit(cfg,Vector(StageRequest("data_load")),root.resolve("third"),None)}
      jobs.close()
    finally
      release.countDown();executor.shutdownNow();jobs.close();server.stop(0);kit.shutdownTestKit()
      Using.resource(Files.walk(root))(_.iterator().asScala.toVector.reverse.foreach(Files.delete(_)))
  }

  it should "allow cleanup after the hosting actor system has already terminated" in {
    val kit=ActorTestKit("LateJobCleanupSpec")
    given ActorSystem[?]=kit.system
    val root=Files.createTempDirectory("late-job-cleanup-")
    val jobs=new Jobs(root)
    try
      kit.shutdownTestKit()
      jobs.close();jobs.close()
    finally
      jobs.close()
      Using.resource(Files.walk(root))(_.iterator().asScala.toVector.reverse.foreach(Files.delete(_)))
  }


  "Interrupted job recovery" should "fail the active stage, preserve completed work and explain the interruption" in {
    val kit=ActorTestKit("InterruptedJobRecoverySpec")
    given ActorSystem[?]=kit.system
    val root=Files.createTempDirectory("interrupted-job-")
    val output=root.resolve("output")
    val metric=obj("status"->JsString("running"),"elapsed_seconds"->JsNumber(42),"current_phase"->JsString("events"),
      "phases"->JsArray(obj("name"->JsString("events"),"status"->JsString("running"))))
    Json.write(output.resolve("run_metrics.json"),obj("stages"->JsArray(metric)))
    val record=obj("meta"->obj("output_dir"->JsString(output.toString)),"run_id"->JsString("interrupted"),"status"->JsString("running"),"logs"->strings(Vector("original log")),
      "progress"->obj("current_stage"->JsString("data_load"),"completed"->JsNumber(1),"stages"->JsArray(
        obj("name"->JsString("previous"),"status"->JsString("completed"),"elapsed"->JsNumber(2)),
        obj("name"->JsString("data_load"),"status"->JsString("running"),"metrics"->metric,"started_at"->JsNumber(1)),
        obj("name"->JsString("clustering"),"status"->JsString("pending")))))
    Json.write(root.resolve("interrupted.json"),record)
    val jobs=new Jobs(root)
    try
      val saved=jobs.get("interrupted")
      saved.field("status").text() shouldBe "failed"
      saved.field("error").text() should include("stage: data_load")
      saved.field("progress").field("completed").int() shouldBe 1
      saved.field("progress").field("stages").values.map(_.field("status").text()) shouldBe Vector("completed","failed","pending")
      saved.field("logs").values.head.text() shouldBe "original log"
      saved.field("logs").values.last.text() should include("ERROR:")
      val recovered=saved.field("progress").field("stages").values(1).field("metrics")
      recovered.field("status").text() shouldBe "failed"
      recovered.field("interrupted").bool() shouldBe true
      recovered.field("elapsed_seconds").number() shouldBe 42
      Json.read(output.resolve("run_metrics.json")).field("stages").values.head shouldBe recovered
      Json.read(root.resolve("interrupted.json")) shouldBe saved
    finally
      jobs.close();kit.shutdownTestKit()
      Using.resource(Files.walk(root))(_.iterator().asScala.toVector.reverse.foreach(Files.delete(_)))
  }


  "Job metadata persistence" should "retain failure visibility and keep processing jobs when storage fills" in {
    val kit=ActorTestKit("FullMetadataStorageSpec")
    given ActorSystem[?]=kit.system
    val root=Files.createTempDirectory("full-metadata-storage-")
    val csv=root.resolve("csv");Files.createDirectories(csv)
    Files.writeString(csv.resolve("1.csv"),"time;vehicle;count\n1;v1;1\n2;v2;2\n")
    val cfg=RunConfig(obj("scenario_dir"->JsString(csv.toString),"intervals"->obj("end_time"->JsNumber(60),"interval_size"->JsNumber(60))))
    val jobs=new Jobs(root.resolve("jobs"),1,(path,value)=>{
      if value.field("status").text()!="queued" then throw java.io.IOException("No space left on device")
      Json.write(path,value)
    })
    try
      for index<-1 to 2 do
        val id=jobs.submit(cfg,Vector(StageRequest("data_load")),root.resolve(s"run-$index"),None)
        val deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(5)
        while Set("queued","running")(jobs.get(id).field("status").text()) && System.nanoTime()<deadline do Thread.sleep(10)
        jobs.get(id).field("status").text() shouldBe "completed"
        jobs.get(id).field("persistence_error").text() should include("No space left on device")
    finally
      jobs.close();kit.shutdownTestKit()
      Using.resource(Files.walk(root))(_.iterator().asScala.toVector.reverse.foreach(Files.delete(_)))
  }

  it should "bound shutdown waiting while a metadata writer is blocked" in {
    val kit=ActorTestKit("BoundedShutdownSpec")
    given ActorSystem[?]=kit.system
    val root=Files.createTempDirectory("bounded-job-shutdown-")
    val started=new CountDownLatch(1);val release=new CountDownLatch(1)
    val executor=Executors.newVirtualThreadPerTaskExecutor()
    val block=new java.util.concurrent.atomic.AtomicBoolean(false)
    val jobs=new Jobs(root.resolve("jobs"),writeRecord=(path,value)=>{
      if block.get() && value.field("name").text()=="blocked" then {started.countDown();require(release.await(10,TimeUnit.SECONDS))}
      Json.write(path,value)
    },shutdownSeconds=0.1)
    try
      val id=jobs.submit(RunConfig(obj("scenario_dir"->JsString(root.resolve("absent").toString))),Vector(StageRequest("data_load")),root.resolve("output"),None)
      // Hold the record lock in a persisted update, independently of worker cancellation.
      block.set(true)
      val writer=executor.submit(new Callable[Unit]:
        def call(): Unit={jobs.submit(RunConfig(obj("scenario_dir"->JsString(root.resolve("absent").toString))),Vector(StageRequest("data_load")),root.resolve("writer-output"),None,name="blocked");()}
      )
      started.await(5,TimeUnit.SECONDS) shouldBe true
      val before=System.nanoTime();jobs.close()
      (System.nanoTime()-before)/1e9 should be < 2.0
      release.countDown();writer.get(5,TimeUnit.SECONDS)
    finally {block.set(false);release.countDown();executor.shutdownNow();jobs.close();kit.shutdownTestKit();ModelIO.deletePathSpools(root)}
  }
