package org.interscity.htc.parity

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import spray.json.*
import Json.*
import java.nio.file.{Files,Path}
import java.util.zip.{ZipFile,ZipEntry,ZipOutputStream}
import scala.util.Using
import scala.jdk.CollectionConverters.*

class ModelStorageSpec extends AnyFlatSpec with Matchers:
  private val resource=Path.of(getClass.getResource("/parity/python-model.simedape").toURI)
  private def temporary(test: Path=>Unit): Unit =
    val root=Files.createTempDirectory("model-storage-spec-")
    try test(root) finally ModelIO.deletePathSpools(root)
  private def report = ClusterReport(obj("n_clusters"->JsNumber(2)),Map("centroid_distance"->ReportArray(Vector(2,2),Array(0.0,1.0,1.0,0.0),"float64")))
  private def fixture(root: Path): (RunConfig,Path,Path) =
    val reference=Using.resource(getClass.getResourceAsStream("/parity/estimation-reference.json"))(s=>new String(s.readAllBytes(),java.nio.charset.StandardCharsets.UTF_8).parseJson)
    val baseline=Files.createDirectories(root.resolve("baseline"));val partial=Files.createDirectories(root.resolve("partial"))
    for (folder,labels,values)<-Vector((baseline,reference.field("labels").names,reference.field("raw").values),(partial,reference.field("partial_labels").names,reference.field("partial").values)) do
      labels.zip(values).foreach { (label,series)=>
        Files.writeString(folder.resolve(label.takeWhile(_!='-')+".csv"),"time;vehicle;count\n"+series.values.zipWithIndex.map((v,i)=>s"${i+1};v$i;${v.number()}").mkString("\n"))
      }
    val model=ModelIO.read(resource)
    val roads=root.resolve("roads.csv")
    Files.writeString(roads,"link;length;capacity;freespeed\n"+model.roads.toVector.sortBy(_._1).map((id,r)=>s"$id;${r.length};${r.capacity};${r.freeSpeed}").mkString("\n"))
    val cfg=RunConfig(Configuration.normalize(obj("scenario_dir"->JsString(baseline.toString),"street_info_file"->JsString(roads.toString),
      "checkpoint_data"->JsBoolean(true),"intervals"->obj("end_time"->JsNumber(3600),"interval_size"->JsNumber(3600)))))
    (cfg,baseline,partial)

  "Model storage" should "stream escaped labels and memberships without changing portable values" in temporary { root=>
    val original=ModelIO.read(resource)
    val labels=original.labels.indices.map(i=>s"é/$i\\\"\n-0-3600").toVector
    val memberships=labels.map(label=>Vector(label,"vehicle-雪","quote\"slash\\line\n"))
    val value=original.copy(labels=labels,vehicles=memberships,storedSimulationVehicles=None,report=Some(report))
    val file=root.resolve("model.simedape");ModelIO.write(file,value)
    val restored=ModelIO.read(file)
    restored.labels shouldBe labels
    restored.vehicles shouldBe memberships
    restored.report.get.arrays("centroid_distance").values.toVector shouldBe report.arrays("centroid_distance").values.toVector
    restored.pca.keys shouldBe value.pca.keys
  }

  it should "read inference and reports without deserializing unrelated large model members" in temporary { root=>
    val file=root.resolve("complete.simedape");ModelIO.write(file,ModelIO.read(resource).copy(report=Some(report)))
    val damaged=root.resolve("unrelated-members-invalid.simedape")
    Using.resource(new ZipFile(file.toFile)) { zip=>
      Using.resource(new ZipOutputStream(Files.newOutputStream(damaged))) { out=>
        zip.entries().asScala.foreach { entry=>
          out.putNextEntry(new ZipEntry(entry.getName))
          if entry.getName.endsWith("train_weights.npy") || entry.getName=="json/street_series_vehicles.json" then out.write("invalid payload".getBytes())
          else Using.resource(zip.getInputStream(entry))(_.transferTo(out))
          out.closeEntry()
        }
      }
    }
    intercept[Exception](ModelIO.read(damaged))
    val lean=ModelIO.read(damaged,includeVehicles=false,includeReport=false,includePca=false)
    lean.labels shouldBe ModelIO.read(resource).labels
    lean.vehicles.forall(_.isEmpty) shouldBe true
    lean.pca shouldBe empty
    lean.report shouldBe None
    ModelIO.clusteringReport(damaged).api(None) shouldBe report.api(None)
  }

  it should "reject model arrays beyond the configured read budget before deserializing their payloads" in temporary { root=>
    val file=root.resolve("model.simedape");ModelIO.write(file,ModelIO.read(resource).copy(report=Some(report)))
    val error=intercept[IllegalArgumentException](ModelIO.read(file,maxPrimitiveBytes=1L))
    error.getMessage should include("per-read budget")
    intercept[IllegalArgumentException](ModelIO.clusteringReport(file,maxPrimitiveBytes=1L))
    ModelIO.read(file,includeVehicles=false,includeReport=false,includePca=false,maxPrimitiveBytes=4096L).labels shouldBe ModelIO.read(resource).labels
    ModelIO.clusteringReport(file,maxPrimitiveBytes=4096L).api(None) shouldBe report.api(None)
  }

  it should "keep a snapshot immutable when its source checkpoint is replaced" in temporary { root=>
    val source=root.resolve("model.simedape");val alias=root.resolve("pca_models.simedape")
    val original=ModelIO.read(resource);ModelIO.write(source,original);ModelIO.snapshot(source,alias)
    Files.mismatch(source,alias) shouldBe -1L
    ModelIO.write(source,original.copy(means=original.means.map(_+1)))
    ModelIO.read(alias).means.toVector shouldBe original.means.toVector
    ModelIO.read(source).means.toVector shouldBe original.means.map(_+1).toVector
  }

  "Inference jobs" should "preserve all 100 estimates while avoiding duplicate checkpoints and releasing baseline buffers" in temporary { root=>
    val (cfg,_,partial)=fixture(root)
    val stages=Vector("data_load","process_dataset","scenario_metrics").map(StageRequest(_)):+
      StageRequest("estimation_variants",obj("variants"->strings(Vector("all")),"second_scenario_dir"->JsString(partial.toString)))
    val reference=new Pipeline(cfg,root.resolve("reference"),Some(resource))
    stages.foreach(reference.execute)
    val output=root.resolve("inference")
    val result=new Pipeline(cfg,output,Some(resource)).run(stages)
    result.field("n_series").int() shouldBe 6
    Files.exists(output.resolve(".checkpoints")) shouldBe false
    Selection.read(output.resolve("new_simulation.json")) shouldBe Selection.read(root.resolve("reference/new_simulation.json"))
    Variants.catalog.foreach { variant=>
      Selection.read(output.resolve(s"result_${variant.key}.json")) shouldBe Selection.read(root.resolve(s"reference/result_${variant.key}.json"))
    }
    val metrics=Json.read(output.resolve("run_metrics.json"))
    metrics.field("stages").values.find(_.field("name").text()=="scenario_metrics").get.field("details").field("released_baseline_value_bytes").number() should be > 0.0
    Pipeline.isTrainingRun(stages,checkpointData=true) shouldBe false
    Pipeline.isTrainingRun(Vector(StageRequest("data_load"),StageRequest("process_dataset")),checkpointData=true) shouldBe true
  }

  it should "estimate an explicit partial without loading or normalizing an unavailable baseline" in temporary { root=>
    val (cfg,baseline,partial)=fixture(root)
    ModelIO.deletePathSpools(baseline)
    val output=root.resolve("inference")
    new Pipeline(cfg,output,Some(resource)).run(Vector(StageRequest("data_load"),StageRequest("process_dataset"),
      StageRequest("estimation_variants",obj("variants"->strings(Vector("avg")),"second_scenario_dir"->JsString(partial.toString)))))
    Json.read(output.resolve("variants_status.json")).field("avg").field("ok").bool() shouldBe true
    Files.exists(output.resolve(".checkpoints")) shouldBe false
  }

  it should "reuse fingerprint-matched snapshot data and normalization when reference metrics need the baseline" in temporary { root=>
    val (cfg,baseline,partial)=fixture(root)
    val parent=root.resolve("parent");Files.createDirectories(parent)
    val model=ModelIO.read(resource);ModelIO.write(parent.resolve("model.simedape"),model)
    val data=Sources.load(cfg);val store=new ProcessedCheckpoints(parent)
    store.begin(cfg,Vector("dtw"));store.saveDataset(data,cfg,()=>(),(_,_)=>())
    store.savePrepared(Sources.prepare(data,data.maxSize),cfg,()=>(),(_,_)=>())
    store.recordModel(model)
    ModelIO.deletePathSpools(baseline)
    val output=root.resolve("cached-inference")
    new Pipeline(cfg,output,Some(parent)).run(Vector(StageRequest("data_load"),StageRequest("process_dataset"),StageRequest("scenario_metrics"),
      StageRequest("estimation_variants",obj("variants"->strings(Vector("avg")),"second_scenario_dir"->JsString(partial.toString)))))
    Json.read(output.resolve("variants_status.json")).field("avg").field("ok").bool() shouldBe true
    Files.exists(output.resolve(".checkpoints")) shouldBe false
    val incompatible=RunConfig(JsObject(cfg.json.fields+("scenario_dir"->JsString(root.resolve("different-baseline").toString))))
    store.dataset(incompatible) shouldBe None
    store.prepared(incompatible) shouldBe None
  }

  "Final export" should "reuse the complete checkpoint and preserve the standalone PCA snapshot" in temporary { root=>
    val (cfg,_,_)=fixture(root)
    val output=root.resolve("trained")
    val pipeline=new Pipeline(cfg,output,Some(resource))
    Vector("data_load","process_dataset").foreach(name=>pipeline.execute(StageRequest(name)))
    pipeline.execute(StageRequest("pca_train",obj("n_components"->JsNumber(2))))
    val checkpoint=output.resolve("model.simedape");val alias=output.resolve("pca_models.simedape")
    Files.mismatch(checkpoint,alias) shouldBe -1L
    val modified=Files.getLastModifiedTime(checkpoint)
    pipeline.execute(StageRequest("model_export"))
    Files.getLastModifiedTime(checkpoint) shouldBe modified
    ModelIO.read(alias).pca.keySet shouldBe ModelIO.read(checkpoint).pca.keySet
    ModelIO.read(alias).dtw.nonEmpty shouldBe true
    pipeline.execute(StageRequest("model_export",obj("include_vehicles"->JsBoolean(false))))
    ModelIO.read(checkpoint).vehicles.forall(_.isEmpty) shouldBe true
    ModelIO.read(alias).vehicles.exists(_.nonEmpty) shouldBe true
  }

  "Reference metric coverage" should "fail after loading and before normalization when the road catalogue is incomplete" in temporary { root=>
    val (cfg,_,_)=fixture(root)
    val rows=Files.readAllLines(Path.of(cfg.streetInfo)).asScala.toVector
    Files.writeString(Path.of(cfg.streetInfo),rows.dropRight(1).mkString("\n")+"\n")
    val logs=scala.collection.mutable.ArrayBuffer.empty[String]
    val output=root.resolve("bad-metadata")
    val error=intercept[IllegalArgumentException] {
      new Pipeline(cfg,output,Some(resource),log=message=>{logs+=message;()}).run(Vector("data_load","process_dataset","scenario_metrics").map(StageRequest(_)))
    }
    error.getMessage should include("Reference metrics cannot silently omit")
    error.getMessage should include(cfg.streetInfo)
    logs.exists(_.startsWith("Prepared")) shouldBe false
    Files.exists(output.resolve("new_simulation.json")) shouldBe false
    val stages=Json.read(output.resolve("run_metrics.json")).field("stages").values
    stages.size shouldBe 1
    stages.head.field("name").text() shouldBe "data_load"
    stages.head.field("status").text() shouldBe "failed"
  }

  it should "reject incomplete metadata in a directly executed metric stage" in temporary { root=>
    val (cfg,_,_)=fixture(root)
    Files.writeString(Path.of(cfg.streetInfo),"link;length;capacity;freespeed\n")
    val logs=scala.collection.mutable.ArrayBuffer.empty[String]
    val error=intercept[IllegalArgumentException] {
      new Pipeline(cfg,root.resolve("direct"),log=message=>{logs+=message;()}).execute(StageRequest("scenario_metrics"))
    }
    error.getMessage should include("loaded 0 metadata entries")
    logs.exists(_.startsWith("Prepared")) shouldBe false
  }

  it should "use an explicitly corrected catalogue consistently without rewriting the trained snapshot" in temporary { root=>
    val (cfg,_,partial)=fixture(root)
    val original=ModelIO.read(resource)
    val id=original.roads.keys.toVector.sorted.head
    val corrected=original.roads(id).copy(length=original.roads(id).length*2)
    val rows=original.roads.updated(id,corrected).toVector.map((key,r)=>s"$key;${r.length};${r.capacity};${r.freeSpeed}")
    Files.writeString(Path.of(cfg.streetInfo),"link;length;capacity;freespeed\n"+rows.mkString("\n"))
    val pipeline=new Pipeline(cfg,root.resolve("corrected"),Some(resource))
    pipeline.run(Vector(StageRequest("estimation_variants",obj("variants"->strings(Vector("avg")),"second_scenario_dir"->JsString(partial.toString)))))
    pipeline.model.roads(id) shouldBe corrected
    ModelIO.read(resource).roads(id) shouldBe original.roads(id)
  }

  it should "reject an empty road path before reading baseline events" in temporary { root=>
    val (cfg,_,_)=fixture(root)
    val empty=RunConfig(JsObject(cfg.json.fields.updated("street_info_file",JsString(""))))
    val logs=scala.collection.mutable.ArrayBuffer.empty[String]
    val error=intercept[IllegalArgumentException] {
      new Pipeline(empty,root.resolve("empty-road-path"),Some(resource),log=message=>{logs+=message;()})
        .run(Vector("data_load","process_dataset","scenario_metrics").map(StageRequest(_)))
    }
    error.getMessage should include("street_info_file is empty")
    logs.exists(_.startsWith("Loaded")) shouldBe false
    logs.exists(_.startsWith("Prepared")) shouldBe false
  }
