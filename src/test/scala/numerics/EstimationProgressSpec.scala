package org.interscity.htc.parity

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import spray.json.*
import Json.*
import java.io.ByteArrayInputStream
import java.nio.file.{Files,Path}
import java.util.concurrent.CancellationException
import scala.collection.mutable.ArrayBuffer
import scala.util.Using
import scala.jdk.CollectionConverters.*

class EstimationProgressSpec extends AnyFlatSpec with Matchers:
  private val source=Path.of(getClass.getResource("/parity/python-model.simedape").toURI)
  private def temporary(test: Path=>Unit): Unit =
    val root=Files.createTempDirectory("estimation-progress-")
    try test(root) finally ModelIO.deletePathSpools(root)
  private def fixture(root: Path,roads: Map[String,Road]): (RunConfig,Path) =
    val ref=Using.resource(getClass.getResourceAsStream("/parity/estimation-reference.json"))(in=>new String(in.readAllBytes(),java.nio.charset.StandardCharsets.UTF_8).parseJson)
    val partial=Files.createDirectories(root.resolve("partial"))
    ref.field("partial_labels").names.zip(ref.field("partial").values).foreach { (label,values)=>
      Files.writeString(partial.resolve(label.takeWhile(_!='-')+".csv"),"time;vehicle;count\n"+values.values.zipWithIndex.map((v,i)=>s"${i+1};v$i;${v.number()}").mkString("\n"))
    }
    val metadata=root.resolve("roads.csv")
    Files.writeString(metadata,"link;length;capacity;freespeed\n"+roads.toVector.map((id,r)=>s"$id;${r.length};${r.capacity};${r.freeSpeed}").mkString("\n"))
    val config=RunConfig(Configuration.normalize(obj("scenario_dir"->JsString(root.resolve("unavailable-baseline").toString),
      "street_info_file"->JsString(metadata.toString),"intervals"->obj("end_time"->JsNumber(3600),"interval_size"->JsNumber(3600)))))
    (config,partial)
  private def stages(partial: Path)=Vector(StageRequest("estimation_variants",obj("variants"->strings(Vector("avg")),"second_scenario_dir"->JsString(partial.toString))))

  "DTW loading progress" should "report real bytes for spilled fields and preserve path values" in temporary { root=>
    val events=ArrayBuffer.empty[(String,Long,Long,Boolean)]
    Using.resource(ModelIO.paths(source,0,maxInMemoryBytes=0,progress=(key,done,total,disk)=>events+=((key,done,total,disk)))) { paths=>
      paths.size should be > 0
      paths.path(0) should not be empty
    }
    events.map(_._1).toSet shouldBe ModelIO.pathKeys.toSet
    events.groupBy(_._1).values.foreach { field=>
      field.head._2 shouldBe 0L
      field.last._2 shouldBe field.last._3
      field.map(_._2).toVector shouldBe field.map(_._2).sorted.toVector
      all(field.map(_._4)) shouldBe true
    }
  }

  it should "cancel a disk copy between chunks and remove its temporary file" in temporary { root=>
    val bytes=2*1024*1024
    val payload=Npy.header("|u1",Seq(bytes))++new Array[Byte](bytes)
    var copied=0L
    intercept[CancellationException] {
      PathArray.read(new ByteArrayInputStream(payload),0,root,
        check=()=>if copied>0 then throw new CancellationException("test cancellation"),
        progress=(done,_,_)=>copied=done)
    }
    copied shouldBe 1024*1024L
    Using.resource(Files.list(root))(_.count()) shouldBe 0L
  }

  "Estimation progress" should "advance beyond preparation to DTW bytes, reconstruction and result writing without changing output" in temporary { root=>
    val model=ModelIO.read(source);val (config,partial)=fixture(root,model.roads)
    val logs=ArrayBuffer.empty[String]
    val output=root.resolve("output")
    new Pipeline(config,output,Some(source),log=message=>logs.synchronized {logs+=message;()}).run(stages(partial))
    logs.exists(_.startsWith("dtw_path_load:")) shouldBe true
    logs.exists(_.startsWith("dtw_reconstruct:")) shouldBe true
    logs.exists(_.startsWith("estimation_write:")) shouldBe true
    val stage=Json.read(output.resolve("run_metrics.json")).field("stages").values.head
    val phases=stage.field("phases").values
    phases.find(_.field("name").text()=="resample_normalize").get.field("status").text() shouldBe "completed"
    phases.exists(_.field("name").text()=="dtw_path_load") shouldBe true
    val cleanup=phases.find(_.field("name").text()=="estimation_cleanup").get
    cleanup.field("status").text() shouldBe "completed"
    cleanup.field("details").field("resource").text() shouldBe "DTW cache"
    stage.field("details").field("dtw_cache").field("closed").bool() shouldBe true
    stage.field("details").field("estimation_progress").field("finished_variants").int() shouldBe 1
    val reference=root.resolve("reference")
    new Pipeline(config,reference,Some(source)).execute(stages(partial).head)
    Selection.read(output.resolve("result_avg.json")) shouldBe Selection.read(reference.resolve("result_avg.json"))
  }

  "Road metadata" should "supplement an incomplete saved map from the configured source" in temporary { root=>
    val original=ModelIO.read(source);val (config,partial)=fixture(root,original.roads)
    val missing=original.roads.keys.toVector.sorted.head
    val file=root.resolve("incomplete.simedape");ModelIO.write(file,original.copy(roads=original.roads-missing))
    val logs=ArrayBuffer.empty[String]
    val output=root.resolve("output")
    new Pipeline(config,output,Some(file),log=message=>logs.synchronized {logs+=message;()}).run(stages(partial))
    logs.exists(_.contains("checking the configured street metadata source")) shouldBe true
    val reference=root.resolve("reference")
    new Pipeline(config,reference,Some(source)).run(stages(partial))
    Selection.read(output.resolve("result_avg.json")) shouldBe Selection.read(reference.resolve("result_avg.json"))
  }

  it should "reject unavailable metadata before partial preparation or DTW decompression" in temporary { root=>
    val original=ModelIO.read(source);val missing=original.roads.keys.toVector.sorted.head
    val (config,partial)=fixture(root,original.roads-missing)
    val file=root.resolve("incomplete.simedape");ModelIO.write(file,original.copy(roads=original.roads-missing))
    val logs=ArrayBuffer.empty[String]
    val error=intercept[IllegalArgumentException] {
      new Pipeline(config,root.resolve("output"),Some(file),log=message=>{logs+=message;()}).run(stages(partial))
    }
    error.getMessage should include("Missing road metadata")
    error.getMessage should include("examples: "+missing)
    logs.exists(_.startsWith("Prepared")) shouldBe false
    logs.exists(_.startsWith("dtw_path_load:")) shouldBe false
    val partialData=Sources.prepare(Sources.load(config,partial.toString),original.length)
    val events=ArrayBuffer.empty[PhaseProgress]
    intercept[IllegalArgumentException] {
      Estimator.dtwBatch(original.copy(roads=original.roads-missing),partialData,Vector(Variants.get("avg")),5,onPhase=e=>events+=e)((_,_,_)=>())
    }
    events shouldBe empty
  }

  "PCA reconstruction" should "report inspected series through completion" in temporary { root=>
    val model=ModelIO.read(source);val (config,partial)=fixture(root,model.roads)
    val prepared=Sources.prepare(Sources.load(config,partial.toString),model.length)
    val events=ArrayBuffer.empty[(Long,Long)]
    Estimator.estimate(model,prepared,Variants.get("pca_ind"),100,onProgress=(done,total)=>events+=((done,total)))((_,_)=>())
    events.head shouldBe ((0L,model.labels.size.toLong))
    events.last shouldBe ((model.labels.size.toLong,model.labels.size.toLong))
  }
