package org.interscity.htc.parity

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import spray.json.*
import Json.*
import java.nio.file.Files
import java.util.concurrent.CancellationException
import scala.collection.mutable.ArrayBuffer

class ComparisonProgressSpec extends AnyFlatSpec with Matchers:
  private val real=JsObject(Metrics.keys.map(_->arr(Vector(1d,2d,4d))).toMap+
    ("labels"->strings(Vector("a-0-3","b-0-3","c-0-3"))))
  private val estimated=JsObject(Metrics.keys.map(_->arr(Vector(5d,1.5d,99d))).toMap+
    ("labels"->strings(Vector("c-0-3","a-0-3","missing-0-3"))))
  private val context=obj("cluster_of"->obj("a-0-3"->JsNumber(0),"c-0-3"->JsNumber(1)),
    "length_of"->obj("a"->JsNumber(100),"c"->JsNumber(200)),"length_cuts"->arr(Vector(150d)))

  "Comparison progress" should "report every metric operation without changing paired statistics" in {
    val events=ArrayBuffer.empty[PhaseProgress]
    val expected=Metrics.compare(real,estimated,"avg",context)
    val actual=Metrics.compare(real,estimated,"avg",context,onPhase=e=>{events+=e;()})
    actual shouldBe expected
    actual.field("n_paired").int() shouldBe 2
    actual.field("robust").field("average_speed").field("rmse").number() shouldBe math.sqrt(.625)
    events.map(_.name).distinct.toVector shouldBe Vector("compare_pairing","compare_aggregate","compare_distribution","compare_robust","compare_worst","compare_scatter","compare_breakdowns")
    events.groupBy(_.name).values.foreach { updates=>
      updates.head.completed shouldBe Some(0L)
      updates.last.completed shouldBe Some(9L)
      updates.last.total shouldBe Some(9L)
      updates.map(_.completed.get).toVector shouldBe updates.map(_.completed.get).sorted.toVector
      updates.count(_.restart) shouldBe 1
      updates.last.details.field("variant").text() shouldBe "avg"
    }
  }

  it should "honour cancellation before the next metric" in {
    var checks=0
    intercept[CancellationException] {
      Metrics.compare(real,estimated,"avg",check=()=>{checks+=1;if checks==4 then throw new CancellationException("cancel compare")})
    }
    checks shouldBe 4
  }

  it should "persist variant counts, logs and report progress through the pipeline" in {
    val root=Files.createTempDirectory("compare-progress-")
    try
      Json.write(root.resolve("new_simulation.json"),real)
      Json.write(root.resolve("result_avg.json"),estimated)
      Json.write(root.resolve("result_base.json"),estimated)
      val logs=ArrayBuffer.empty[String]
      new Pipeline(RunConfig(Configuration.normalize(Json.empty)),root,log=s=>{logs+=s;()}).run(Vector(
        StageRequest("compare",obj("estimated_files"->strings(Vector("result_avg","result_base")),"generate_plots"->JsBoolean(true)))))
      val stage=Json.read(root.resolve("run_metrics.json")).field("stages").values.head
      stage.field("details").field("comparison_progress").field("finished_variants").int() shouldBe 2
      stage.field("details").field("comparison_progress").field("selected_variants").int() shouldBe 2
      val phases=stage.field("phases").values
      phases.find(_.field("name").text()=="compare_robust").get.field("status").text() shouldBe "completed"
      phases.exists(_.field("name").text()=="compare_report_figures") shouldBe true
      phases.exists(_.field("name").text()=="compare_report_write") shouldBe true
      logs.exists(_.startsWith("compare_read:")) shouldBe true
      logs.exists(_.startsWith("compare_variants: 2/2")) shouldBe true
      Json.read(root.resolve("compare_avg.json")) shouldBe Metrics.compare(real,estimated,"avg")
      Files.isRegularFile(root.resolve("plots/compare_consolidated.pdf")) shouldBe true
    finally ModelIO.deletePathSpools(root)
  }
