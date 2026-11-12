package org.interscity.htc.parity

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.apache.pekko.actor.testkit.typed.scaladsl.ActorTestKit
import org.apache.pekko.actor.typed.ActorSystem
import java.nio.file.{Files,Path}
import java.util.concurrent.TimeUnit
import spray.json.*
import Json.*

class SelectionSchedulingSpec extends AnyFlatSpec with Matchers:
  "Selection scheduling" should "separate saved membership selections from preparation, centroid selection and training" in {
    val input=Some(Path.of("saved"))
    Jobs.isParallelSelection(Vector(StageRequest("selection")),input) shouldBe true
    Jobs.isParallelSelection(Vector("data_load","process_dataset","selection").map(StageRequest(_)),input) shouldBe true
    Jobs.isParallelSelection(Vector(StageRequest("selection")),None) shouldBe false
    Jobs.isParallelSelection(Vector(StageRequest("selection",obj("strategy"->JsString("centroid_nearest")))),input) shouldBe false
    Jobs.isParallelSelection(Vector(StageRequest("clustering"),StageRequest("selection")),input) shouldBe false
    Jobs.mayLaunch(true,0,1,1,3) shouldBe true
    Jobs.mayLaunch(true,0,3,1,3) shouldBe false
    Jobs.mayLaunch(true,1,0,1,3) shouldBe false
    Jobs.mayLaunch(false,0,1,1,3) shouldBe false
    Jobs.mayLaunch(false,0,0,1,3) shouldBe true
  }

  it should "run selections concurrently, apply live limits without cancellation and persist the setting" in {
    assume(System.getProperty("os.name").toLowerCase.contains("linux"),"FIFO test requires Linux")
    val kit=ActorTestKit("ParallelSelectionsSpec")
    given ActorSystem[?]=kit.system
    val root=Files.createTempDirectory("parallel-selections-")
    val model=root.resolve("model");Files.createDirectories(model)
    val cfg=RunConfig(Json.empty)
    ModelIO.write(model.resolve("model.simedape"),TrainedModel(Json.empty,Vector("a-0-2","b-0-2"),
      Clusters(Array(0,0),Array(Array(-1d,1d)),Array(0)),Array(0d,0d),Array(1d,1d),Map.empty,Vector(Vector("v1"),Vector("v2"))))
    val pipes=Vector.tabulate(3)(i=>root.resolve(s"units-$i.json"))
    pipes.foreach { pipe=>new ProcessBuilder("mkfifo",pipe.toString).start().waitFor() shouldBe 0 }
    val jobs=new Jobs(root.resolve("jobs"),selectionParallelism=2,selectionMaxParallelism=4)
    val ids=scala.collection.mutable.ArrayBuffer.empty[String]
    def until(condition: =>Boolean): Unit =
      val deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(10)
      while !condition && System.nanoTime()<deadline do Thread.sleep(10)
      condition shouldBe true
    var released=false
    def release(): Unit = if !released then
      released=true
      pipes.foreach { pipe=>
        val thread=new Thread(new Runnable:
          def run(): Unit = try {Files.writeString(pipe,"{}");()} catch case _: Exception=>()
        )
        thread.setDaemon(true);thread.start()
      }
    try
      pipes.zipWithIndex.foreach { (pipe,i)=>
        ids+=jobs.submit(cfg,Vector(StageRequest("selection",obj("unit_map_file"->JsString(pipe.toString),"percentage"->JsNumber(100)))),root.resolve(s"out-$i"),Some(model))
      }
      until(ids.take(2).forall(id=>jobs.get(id).field("status").text()=="running"))
      jobs.get(ids(2)).field("status").text() shouldBe "queued"
      jobs.configureSelection(3).get(5,TimeUnit.SECONDS).field("selection_parallelism").int() shouldBe 3
      until(ids.forall(id=>jobs.get(id).field("status").text()=="running"))
      jobs.configureSelection(1).get(5,TimeUnit.SECONDS)
      ids.foreach(id=>jobs.get(id).field("status").text() shouldBe "running")
      intercept[IllegalArgumentException] {jobs.configureSelection(5)}
      release()
      until(ids.forall(id=>jobs.get(id).field("status").text()=="completed"))
      ids.foreach(id=>jobs.get(id).field("meta").field("execution").field("job_class").text() shouldBe "selection")
      jobs.configureSelection(2).get(5,TimeUnit.SECONDS)
      jobs.close()
      val restored=new Jobs(root.resolve("jobs"),selectionMaxParallelism=4)
      try restored.scheduling.field("selection_parallelism").int() shouldBe 2
      finally restored.close()
    finally
      release();jobs.close();kit.shutdownTestKit();ModelIO.deletePathSpools(root)
  }
