package org.interscity.htc.parity

import java.nio.file.{Files,Path}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import spray.json.*
import Json.*

class TrainingRecoverySpec extends AnyFlatSpec with Matchers:
  private def fixture(root: Path,cache: Boolean=true): (RunConfig,Path,JsObject) =
    val csv=Files.createDirectories(root.resolve("csv"))
    for i<-0 until 6 do Files.writeString(csv.resolve(s"${i+1}.csv"),"time;vehicle;count\n"+(1 to 16).map(j=>s"$j;v$i;${10+5*math.sin(j*.4+i%2)}").mkString("\n"))
    val roads=root.resolve("roads.csv");Files.writeString(roads,"link;length;capacity;freespeed\n"+(1 to 6).map(i=>s"$i;100;30;12").mkString("\n"))
    val cfg=RunConfig(Configuration.normalize(obj("scenario_dir"->JsString(csv.toString),"street_info_file"->JsString(roads.toString),"checkpoint_data"->JsBoolean(cache),
      "intervals"->obj("end_time"->JsNumber(16),"interval_size"->JsNumber(16)),"clustering"->obj("n_clusters"->JsNumber(2),"random_state"->JsNumber(10),"max_iter"->JsNumber(3)))))
    val source=root.resolve("source")
    val stages=Vector("data_load","process_dataset","clustering","simulation_points","warping_paths","pca_train").map(name=>StageRequest(name,if name=="pca_train" then obj("n_components"->JsNumber(2)) else Json.empty))
    new Pipeline(cfg,source).run(stages)
    val job=obj("run_id"->JsString("saved-training"),"name"->JsString("fixture"),"status"->JsString("failed"),"meta"->obj("training"->JsBoolean(true),
      "output_dir"->JsString(source.toString),"stages"->strings(stages.map(_.name):+"model_export"),"stage_params"->obj("pca_train"->obj("n_components"->JsNumber(2)))))
    (cfg,source,job)
  private def temporary(test: Path=>Unit): Unit =
    val root=Files.createTempDirectory("training-recovery-")
    try test(root) finally ModelIO.deletePathSpools(root)

  "Training recovery" should "reuse complete models without loading the source and preserve normalized caches across recovery chains" in temporary { root=>
    val (cfg,source,job)=fixture(root)
    val plan=TrainingRecovery.plan(job)
    plan.stages.map(_.name) shouldBe Vector("model_export")
    plan.json.field("restored_steps").names shouldBe Vector.empty
    plan.reused should contain allOf ("clustering","simulation_points","warping_paths","pca_train")
    ModelIO.deletePathSpools(root.resolve("csv"))
    val out=root.resolve("export-only")
    new Pipeline(plan.config,out,Some(source),recovery=Some(plan)).run(plan.stages)
    val saved=ModelIO.read(out.resolve("model.simedape"))
    saved.dtw.nonEmpty shouldBe true;saved.pca.nonEmpty shouldBe true
    val nextJob=JsObject(job.fields+("meta"->JsObject(job.field("meta").asJsObject.fields+("output_dir"->JsString(out.toString)))))
    val exportJob=JsObject(nextJob.fields+("meta"->JsObject(nextJob.field("meta").asJsObject.fields++Map("stages"->strings(Vector("model_export")),"stage_params"->Json.empty))))
    TrainingRecovery.plan(exportJob).stages.map(_.name) shouldBe Vector("model_export")
    val again=TrainingRecovery.plan(exportJob,obj("from_stage"->JsString("warping_paths"),"warping_paths"->obj("algorithm"->JsString("fastdtw"),"n_jobs"->JsNumber(2),"batch_size"->JsNumber(1))))
    again.reuseDataset shouldBe true;again.reusePrepared shouldBe true
    again.stages.map(_.name) should not contain "clustering"
    val recovered=root.resolve("recomputed")
    val logs=scala.collection.mutable.ArrayBuffer.empty[String]
    new Pipeline(again.config,recovered,Some(out),message=>{logs+=message;()},recovery=Some(again)).run(again.stages)
    logs.exists(_.contains("source ingestion is skipped")) shouldBe true
    logs.exists(_.contains("preprocessing is skipped")) shouldBe true
    ModelIO.read(recovered.resolve("model.simedape")).config.field("warping_paths").field("algorithm").text() shouldBe "fastdtw"
  }

  it should "invalidate affected fit steps and fall back explicitly when input caches are absent" in temporary { root=>
    val (_,source,job)=fixture(root,cache=false)
    val changed=TrainingRecovery.plan(job,obj("pca_components"->JsNumber(1)))
    changed.reused should contain ("warping_paths")
    changed.stages.map(_.name) shouldBe Vector("data_load","process_dataset","pca_train","model_export")
    changed.reuseDataset shouldBe false;changed.warnings.nonEmpty shouldBe true
    val clusters=TrainingRecovery.plan(job,obj("clustering"->obj("n_clusters"->JsNumber(3))))
    clusters.stages.map(_.name) should contain allOf ("clustering","warping_paths","pca_train")
    val raw=TrainingRecovery.plan(job,obj("from_stage"->JsString("data_load")))
    raw.reused shouldBe Vector.empty
    intercept[IllegalArgumentException](TrainingRecovery.plan(JsObject(job.fields+("status"->JsString("running")))))
    intercept[IllegalArgumentException](TrainingRecovery.plan(job,obj("scenario_dir"->JsString("/different"))))
    // Legacy runs have no processed-data receipt, but their clustering model still works.
    ModelIO.deletePathSpools(source.resolve(".checkpoints"))
    TrainingRecovery.plan(job,obj("from_stage"->JsString("warping_paths"))).reuseModel shouldBe true
  }

  it should "reject a changed baseline before applying a saved clustering model" in temporary { root=>
    val (_,source,job)=fixture(root)
    Files.delete(source.resolve(".checkpoints/dataset.bin"))
    val csv=root.resolve("csv/1.csv")
    val rows=Files.readAllLines(csv)
    rows.set(1,"1;v0;99.0");Files.write(csv,rows)
    val plan=TrainingRecovery.plan(job,obj("from_stage"->JsString("warping_paths")))
    plan.reuseModel shouldBe true;plan.reuseDataset shouldBe false
    val error=intercept[IllegalArgumentException] {
      new Pipeline(plan.config,root.resolve("changed"),Some(source),recovery=Some(plan)).run(plan.stages)
    }
    error.getMessage should include("Baseline data changed")
  }

  it should "save preparation-only runs and use them as inputs for a later model fit" in temporary { root=>
    val (cfg,_,job)=fixture(root)
    val prepared=root.resolve("prepared-only")
    new Pipeline(cfg,prepared).run(Vector(StageRequest("data_load"),StageRequest("process_dataset")))
    val source=JsObject(job.fields+("meta"->obj("training"->JsBoolean(true),"output_dir"->JsString(prepared.toString),"stages"->strings(Vector("data_load","process_dataset")))))
    val plan=TrainingRecovery.plan(source)
    plan.reuseDataset shouldBe true;plan.reusePrepared shouldBe true
    plan.reuseModel shouldBe false
    plan.stages.map(_.name) should contain allOf ("clustering","warping_paths")
  }
