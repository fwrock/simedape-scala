package org.interscity.htc.parity
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import spray.json.*
import Json.*

class SelectionParitySpec extends AnyFlatSpec with Matchers:
  "Selection" should "match Python's ten strategies, seeded sampling, forced links and person mappings" in {
    val input=scala.io.Source.fromResource("parity/selection.json").mkString.parseJson
    val vehicles=input.field("vehicles").values.map(_.names)
    val labels=input.field("labels").names
    val clusters=input.field("clusters").values.map(_.int())
    val topology=input.field("topology").asJsObject.fields.map((k,v)=>k->v.names.toSet)
    input.field("cases").values.foreach { c=>
      val mapping=if c.field("mapping")==JsNull then None else Some(c.field("mapping").asJsObject.fields.map((k,v)=>k->v.text()))
      val u=Selection.universe(vehicles,labels,clusters,mapping,if mapping.nonEmpty then "person" else "vehicle")
      val result=Selection.manifest(u,"fixture",c.field("params"),c.field("sp").values.map(_.int()),input.field("distances").values.map(_.number()),topology)
      withClue(c.field("params").compactPrint+" "+mapping+": ") { result shouldBe c.field("expected") }
    }
  }

  it should "select from saved model memberships without accessing a missing baseline for new and legacy stage lists" in {
    val root=java.nio.file.Files.createTempDirectory("selection-snapshot-")
    try
      val cfg=RunConfig(obj("scenario_name"->JsString("saved"),"street_info_file"->JsString(root.resolve("missing-roads.csv").toString),"scenario_dir"->JsString(root.resolve("missing-source").toString),"checkpoint_data"->JsBoolean(true)))
      val saved=root.resolve("saved");java.nio.file.Files.createDirectories(saved)
      val m=TrainedModel(cfg.json,Vector("a-0-3600","b-0-3600"),Clusters(Array(0,1),Array(Array(0d,1d),Array(1d,0d)),Array(0,1)),Array(0d,0d),Array(1d,1d),Map.empty,Vector(Vector("original-a"),Vector("original-b")))
      ModelIO.write(saved.resolve("model.simedape"),m)
      for legacy<-Vector(false,true) do
        val out=root.resolve(if legacy then "legacy" else "new")
        val selection=StageRequest("selection",obj("strategy"->JsString("simulation_points"),"percentage"->JsNumber(100)))
        val stages=if legacy then Vector(StageRequest("data_load"),StageRequest("process_dataset"),selection) else Vector(selection)
        new Pipeline(cfg,out,Some(saved)).run(stages)
        val result=Json.read(out.resolve("selection.json"))
        result.field("selected").values.map(_.field("unit").text()).toSet shouldBe Set("original-a","original-b")
        result.field("universe").field("series").int() shouldBe 2
        java.nio.file.Files.exists(out.resolve(".checkpoints")) shouldBe false
    finally ModelIO.deletePathSpools(root)
  }

  it should "restore saved inputs for centroid selection without querying the baseline" in {
    val root=java.nio.file.Files.createTempDirectory("selection-centroid-")
    try
      val cfg=RunConfig(obj("scenario_dir"->JsString(root.resolve("missing-source").toString)))
      val saved=root.resolve("saved");java.nio.file.Files.createDirectories(saved)
      val rows=Vector(Series("a",0,3600,Array(1d,2d),Vector("a")),Series("b",0,3600,Array(2d,1d),Vector("b")))
      val data=Dataset(rows,Map.empty,Map.empty,"fixture");val prep=Sources.prepare(data,2)
      val m=TrainedModel(cfg.json,rows.map(_.label),Clusters(Array(0,0),Array(prep.normalized(0)),Array(0)),prep.means,prep.stds,Map.empty,rows.map(_.vehicles))
      ModelIO.write(saved.resolve("model.simedape"),m)
      val cached=new ProcessedCheckpoints(saved);cached.begin(cfg,Vector("dtw"))
      cached.saveDataset(data,cfg,()=>(),(_,_)=>());cached.savePrepared(prep,cfg,()=>(),(_,_)=>())
      val out=root.resolve("result")
      new Pipeline(cfg,out,Some(saved)).run(Vector(StageRequest("data_load"),StageRequest("process_dataset"),StageRequest("selection",obj("strategy"->JsString("centroid_nearest"),"percentage"->JsNumber(50)))))
      Json.read(out.resolve("selection.json")).field("selected").values.map(_.field("unit").text()) shouldBe Vector("a")
    finally ModelIO.deletePathSpools(root)
  }

  it should "reject changed centroid baseline identities before normalization or checkpoint writes" in {
    val root=java.nio.file.Files.createTempDirectory("selection-changed-")
    try
      val cfg=RunConfig(obj("scenario_dir"->JsString(root.resolve("missing-source").toString),"checkpoint_data"->JsBoolean(true)))
      val saved=root.resolve("saved");java.nio.file.Files.createDirectories(saved)
      val m=TrainedModel(cfg.json,Vector("original-0-3600"),Clusters(Array(0),Array(Array(-1d,1d)),Array(0)),Array(0d),Array(1d),Map.empty,Vector(Vector("original")))
      ModelIO.write(saved.resolve("model.simedape"),m)
      val cached=new ProcessedCheckpoints(saved);cached.begin(cfg,Vector("dtw"))
      cached.saveDataset(Dataset(Vector(Series("changed",0,3600,Array(1d,2d),Vector("changed"))),Map.empty,Map.empty,"changed"),cfg,()=>(),(_,_)=>())
      val out=root.resolve("result");val logs=scala.collection.mutable.ArrayBuffer.empty[String]
      val error=intercept[IllegalArgumentException] {
        new Pipeline(cfg,out,Some(saved),log=message=>logs+=message).run(Vector(StageRequest("data_load"),StageRequest("process_dataset"),StageRequest("selection",obj("strategy"->JsString("centroid_nearest")))))
      }
      error.getMessage should include("Selection baseline differs")
      logs.exists(_.contains("Prepared")) shouldBe false
      java.nio.file.Files.exists(out.resolve(".checkpoints")) shouldBe false
    finally ModelIO.deletePathSpools(root)
  }
