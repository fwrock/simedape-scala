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
