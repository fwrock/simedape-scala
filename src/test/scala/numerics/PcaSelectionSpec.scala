package org.interscity.htc.parity
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import spray.json.*
import Json.*
import java.nio.file.{Files,Path}
import java.io.{ByteArrayInputStream,ByteArrayOutputStream}

class PcaSelectionSpec extends AnyFlatSpec with Matchers:
  private def temporary(test: Path=>Unit): Unit =
    val p=Files.createTempDirectory("pca-selection-")
    try test(p) finally ModelIO.deletePathSpools(p)
  "PCA variance selection" should "select a different minimal rank in each cluster and persist both rank and retained variance" in temporary { root=>
    val coefficients=Vector((3d,1d),(3d,-1d),(-3d,1d),(-3d,-1d))
    val raw=(coefficients.map((a,_)=>Array(10+a,10d,10d,10d))++coefficients.map((a,b)=>Array(10+a,10+b,10d,10d))++Vector.fill(4)(Array.fill(4)(10d)))
    val rows=raw.zipWithIndex.map((x,i)=>Series(i.toString,0,4,x,Vector.empty))
    val data=Sources.prepare(Dataset(rows,Map.empty,Map.empty,"fixture"),4)
    val groups=Clusters(Array.tabulate(12)(_ / 4),Array(data.normalized(0),data.normalized(4),data.normalized(8)),Array(0,4,8))
    val base=TrainedModel(Json.empty,rows.map(_.label),groups,data.means,data.stds,Map.empty,rows.map(_.vehicles))
    val trained=Training.pca(base,data,5,workers=2,varianceTarget=Some(.95))
    (0 until 3).map(k=>trained.pca(k).model.components().length).toVector shouldBe Vector(1,2,1)
    trained.pca(0).model.varianceRatio().sum shouldBe 1d +- 1e-12
    trained.pca(1).model.varianceRatio().sum shouldBe 1d +- 1e-12
    val file=root.resolve("model.simedape");val info=ModelIO.write(file,trained)
    val detail=info.field("summary").field("pca").field("per_cluster").values
    detail.map(_.field("n_components").int()) shouldBe Vector(1,2,1)
    detail(2).field("explained_variance_pct") shouldBe JsNull
    detail(2).field("target_met") shouldBe JsNull
    ModelIO.read(file).config.field("pca_training") shouldBe obj("selection_mode"->JsString("variance"),"variance_threshold"->num(.95))
    ModelIO.read(file).pca(1).trainWeights.map(_.toVector).toVector shouldBe trained.pca(1).trainWeights.map(_.toVector).toVector
  }
  it should "validate counts and variance fractions and keep legacy fixed-count settings canonical" in {
    PcaSelection.read(obj("n_components"->JsNumber(5))).json shouldBe obj("n_components"->JsNumber(5))
    PcaSelection.read(obj("variance_threshold"->num(.95))).mode shouldBe "variance"
    for value<-Vector(0d,-1d,95d,1.01d) do intercept[IllegalArgumentException] {PcaSelection.read(obj("selection_mode"->JsString("variance"),"variance_threshold"->num(value)))}
    intercept[IllegalArgumentException] {PcaSelection.read(obj("n_components"->num(2.5)))}
    intercept[IllegalArgumentException] {PcaSelection.read(obj("selection_mode"->JsString("unknown")))}
    intercept[IllegalArgumentException] {PcaSelection.read(obj("variance_threshold"->JsBoolean(true)))}
    intercept[IllegalArgumentException] {PcaSelection.read(obj("selection_mode"->JsNumber(1)))}
  }
  "PCA weight arrays" should "stream matrix rows and reject shape mismatches before allocating" in {
    val out=new ByteArrayOutputStream();out.write(Npy.header("<f8",Seq(3,2)));Vector(1d,2d,3d,4d,5d,6d).foreach(Npy.writeDouble(out,_))
    Npy.readMatrix(new ByteArrayInputStream(out.toByteArray),3,2).map(_.toVector).toVector shouldBe Vector(Vector(1d,2d),Vector(3d,4d),Vector(5d,6d))
    intercept[IllegalArgumentException] {Npy.readMatrix(new ByteArrayInputStream(out.toByteArray),4,2)}
    intercept[IllegalArgumentException] {Npy.readMatrix(new ByteArrayInputStream(out.toByteArray.dropRight(1)),3,2)}
  }
  "PCA recovery" should "preserve variance selection through exports and invalidate only PCA when its target changes" in temporary { root=>
    val csv=Files.createDirectories(root.resolve("csv"))
    for i<-0 until 8 do Files.writeString(csv.resolve(s"$i.csv"),"time;vehicle;count\n"+(1 to 12).map(j=>s"$j;v$i;${10+math.sin(j*.4+i%2)+i*.01}").mkString("\n"))
    val selection=obj("selection_mode"->JsString("variance"),"variance_threshold"->num(.95))
    val cfg=RunConfig(Configuration.normalize(obj("scenario_dir"->JsString(csv.toString),"checkpoint_data"->JsBoolean(true),"intervals"->obj("end_time"->JsNumber(12),"interval_size"->JsNumber(12)),"clustering"->obj("n_clusters"->JsNumber(2),"max_iter"->JsNumber(3)))))
    val source=root.resolve("source")
    new Pipeline(cfg,source).run(Vector(StageRequest("data_load"),StageRequest("process_dataset"),StageRequest("clustering"),StageRequest("pca_train",selection),StageRequest("model_export")))
    val job=obj("run_id"->JsString("variance"),"status"->JsString("completed"),"meta"->obj("training"->JsBoolean(true),"output_dir"->JsString(source.toString),"stages"->strings(Vector("clustering","pca_train","model_export")),"stage_params"->obj("pca_train"->selection)))
    TrainingRecovery.plan(job).stages.map(_.name) shouldBe Vector("model_export")
    TrainingRecovery.plan(job).config.json.field("pca_training") shouldBe selection
    val changed=TrainingRecovery.plan(job,obj("pca_training"->obj("selection_mode"->JsString("variance"),"variance_threshold"->num(.99))))
    changed.stages.map(_.name) shouldBe Vector("data_load","process_dataset","pca_train","model_export")
    changed.reuseDataset shouldBe true;changed.reusePrepared shouldBe true
    val originChanged=TrainingRecovery.plan(job,obj("pca_training"->JsObject(selection.fields+("centering"->JsString("simulation_point")))))
    originChanged.stages.map(_.name) shouldBe Vector("data_load","process_dataset","pca_train","model_export")
    originChanged.reuseDataset shouldBe true;originChanged.reusePrepared shouldBe true
    val originOutput=root.resolve("sp-recovery")
    new Pipeline(originChanged.config,originOutput,Some(source),recovery=Some(originChanged)).run(originChanged.stages)
    ModelIO.read(originOutput.resolve("model.simedape")).config.field("pca_training").field("centering").text() shouldBe "simulation_point"
    ModelIO.read(source.resolve("model.simedape")).config.field("pca_training").field("centering") shouldBe JsNull
    ModelIO.deletePathSpools(csv)
    val out=root.resolve("changed")
    new Pipeline(changed.config,out,Some(source),recovery=Some(changed)).run(changed.stages)
    val next=JsObject(job.fields+("meta"->JsObject(job.field("meta").asJsObject.fields+("output_dir"->JsString(out.toString)))))
    TrainingRecovery.plan(next).stages.map(_.name) shouldBe Vector("model_export")
    ModelIO.read(out.resolve("model.simedape")).config.field("pca_training").field("variance_threshold").number() shouldBe .99
    TrainingRecovery.plan(job,obj("pca_components"->JsNumber(2))).config.json.field("pca_training") shouldBe obj("n_components"->JsNumber(2))
    intercept[IllegalArgumentException] {TrainingRecovery.plan(job,obj("pca_training"->selection,"pca_components"->JsNumber(2)))}
  }
  it should "apply a variance target through the large-input batched solver with bounded input storage" in {
    val patterns=Vector((3d,1d),(3d,-1d),(-3d,1d),(-3d,-1d)).map { (a,b)=>
      val row=Array.fill(128)(10d);row(0)+=a;row(1)+=b;row
    }
    val n=131076 // n*128 exceeds the production SVD-to-batched threshold.
    val rows=Vector.tabulate(n)(i=>Series(i.toString,0,128,patterns(i%4),Vector.empty))
    val data=Sources.prepare(Dataset(rows,Map.empty,Map.empty,"large-variance"),128)
    val groups=Clusters(Array.fill(n)(0),Array(data.normalized(0)),Array(0))
    val model=TrainedModel(Json.empty,rows.map(_.label),groups,data.means,data.stds,Map.empty,rows.map(_.vehicles))
    val logs=scala.collection.mutable.ArrayBuffer.empty[String]
    val trained=Training.pca(model,data,5,workers=1,varianceTarget=Some(.95),progress=m=>{logs+=m;()})
    trained.pca(0).model.components().length shouldBe 2
    trained.pca(0).trainWeights.length shouldBe n
    trained.pca(0).model.varianceRatio().sum shouldBe 1d +- 1e-10
    logs.exists(_.contains("solver=batched covariance")) shouldBe true
  }

  "Simulation-point centering" should "persist a fixed training origin and transfer observed SP changes through delta weights" in temporary { root=>
    val raw=Vector(Array(10d,20d,30d,40d),Array(12d,20d,30d,40d),Array(14d,20d,30d,40d))
    val rows=raw.zipWithIndex.map((x,i)=>Series(i.toString,0,4,x,Vector.empty))
    val roads=rows.map(r=>r.link->Road(r.link,100,1000,10)).toMap
    val data=Sources.prepare(Dataset(rows,roads,Map.empty,"fixture"),4)
    val groups=Clusters(Array(0,0,0),Array(data.normalized(0)),Array(0))
    val base=TrainedModel(Json.empty,rows.map(_.label),groups,data.means,data.stds,roads,rows.map(_.vehicles))
    val trained=Training.pca(base,data,1,centering="simulation_point")
    trained.pca(0).model.mean().toVector shouldBe data.raw(0).toVector
    trained.pca(0).spWeights.foreach(_ shouldBe (0d +- 1e-12))
    val destination=root.resolve("sp.simedape")
    val summary=ModelIO.write(destination,trained).field("summary").field("pca")
    summary.field("centering").text() shouldBe "simulation_point"
    summary.field("spectrum_measure").text() shouldBe "residual_energy"
    intercept[IllegalArgumentException] {
      new Pipeline(RunConfig(obj("pca_training"->obj("centering"->JsString("cluster_mean")))),root.resolve("load-mismatch"),Some(destination))
        .execute(StageRequest("pca_train",obj("load_from_disk"->JsBoolean(true))))
    }.getMessage should include("Saved PCA centering differs")
    val loaded=ModelIO.read(destination)
    loaded.config.field("pca_training").field("centering").text() shouldBe "simulation_point"
    val partialRows=rows.map(r=>r.copy(values=Array(13d,20d,30d,40d)))
    val partial=Sources.prepare(Dataset(partialRows,roads,Map.empty,"partial"),4)
    val predicted=scala.collection.mutable.Map.empty[String,Array[Double]]
    Estimator.estimate(loaded,partial,Variants.get("pca_d_delta"),100)((label,values)=>{predicted(label)=values;()})
    rows.indices.foreach { i=>predicted(rows(i).label)(0) shouldBe (raw(i)(0)+3d +- 1e-8) }
    val constantRows=rows.map(r=>r.copy(values=raw(0).clone()))
    val constantData=Sources.prepare(Dataset(constantRows,roads,Map.empty,"constant"),4)
    val constantModel=Training.pca(base,constantData,2,centering="simulation_point")
    Estimator.estimate(constantModel,constantData,Variants.get("pca_sp_linear_eig"),100)((_,values)=>values.foreach(_.isFinite shouldBe true))
    val folder=root.resolve("parts");Files.createDirectories(folder)
    val selection=PcaSelection(components=1,centering="simulation_point")
    PcaArtifacts.save(folder,trained,1,0,trained.pca(0),"signature",()=>(),Some(selection))
    PcaArtifacts.load(folder,trained,1,"signature",()=>(),Some(selection)).size shouldBe 1
    PcaArtifacts.load(folder,trained,1,"signature",()=>(),Some(PcaSelection(components=1))).isEmpty shouldBe true
  }
  it should "validate centering settings and inherit the configured rank" in {
    intercept[IllegalArgumentException] {PcaSelection.read(obj("centering"->JsString("wrong")))}
    intercept[IllegalArgumentException] {PcaSelection.read(obj("centering"->JsBoolean(true)))}
    val config=RunConfig(obj("pca_training"->obj("n_components"->JsNumber(7))))
    PcaSelection.stage(config,obj("centering"->JsString("simulation_point"))) shouldBe PcaSelection(components=7,centering="simulation_point")
  }
