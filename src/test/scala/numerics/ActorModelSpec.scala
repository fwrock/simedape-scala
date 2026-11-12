package org.interscity.htc.parity

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import spray.json.*
import Json.*
import java.nio.file.{Files,Path}
import java.util.concurrent.CancellationException
import scala.jdk.CollectionConverters.*
import scala.util.Using

class ActorModelSpec extends AnyFlatSpec with Matchers:
  private def withFolder(body: Path=>Unit): Unit =
    val root=Files.createTempDirectory("actor-model-")
    try body(root)
    finally Using.resource(Files.walk(root))(_.iterator().asScala.toVector.reverse.foreach(Files.delete(_)))

  "Actor PCA" should "match single-worker models and preserve cancellation without publishing partial models" in ActorRuntime.scoped { _=>
    val rows=Vector.tabulate(60)(i=>Series(i.toString,0,60,Array.tabulate(24)(j=>math.sin(i*0.3+j*0.4)+i*0.1),Vector.empty))
    val data=Sources.prepare(Dataset(rows,Map.empty,Map.empty,"pca-test"),24)
    val clusters=Clusters(Array.tabulate(rows.size)(_%3),Array.tabulate(3)(data.normalized(_)),Array(0,1,2))
    val model=TrainedModel(Json.empty,rows.map(_.label),clusters,data.means,data.stds,Map.empty,rows.map(_.vehicles))
    val driver=Thread.currentThread()
    val serial=Training.pca(model,data,3,workers=1)
    val parallel=Training.pca(model,data,3,workers=3,progress=_=>Thread.currentThread() shouldBe driver)
    for k<-0 until clusters.count do
      val a=serial.pca(k);val b=parallel.pca(k)
      b.model.eigenvalues().toVector shouldBe a.model.eigenvalues().toVector
      b.model.components().map(_.toVector).toVector shouldBe a.model.components().map(_.toVector).toVector
      b.trainWeights.map(_.toVector).toVector shouldBe a.trainWeights.map(_.toVector).toVector
      b.spWeights.toVector shouldBe a.spWeights.toVector
      b.members.toVector shouldBe a.members.toVector
    intercept[CancellationException] {
      Training.pca(model,data,3,workers=2,progress=_=>throw new CancellationException("cancel PCA"))
    }
    model.pca shouldBe Map.empty[Int,PCACluster]
    Training.pca(model,data,3,workers=2).pca.size shouldBe 3
  }

  private lazy val source=Path.of(getClass.getResource("/parity/python-model.simedape").toURI)
  private def partial(root: Path): RunConfig =
    val fixture=Using.resource(getClass.getResourceAsStream("/parity/estimation-reference.json"))(s=>new String(s.readAllBytes(),java.nio.charset.StandardCharsets.UTF_8).parseJson)
    fixture.field("partial_labels").names.zip(fixture.field("partial").values).foreach { (label,values)=>
      val link=label.replaceFirst("-[0-9]+-[0-9]+$", "")
      Files.writeString(root.resolve(s"$link.csv"),"time;vehicle;count\n"+values.values.zipWithIndex.map((v,j)=>s"${j+1};v$j;${v.number()}").mkString("\n"))
    }
    RunConfig(obj("scenario_dir"->JsString(root.toString),"intervals"->obj("end_time"->JsNumber(3600),"interval_size"->JsNumber(3600))))

  "Actor estimation" should "match all 100 single-worker variant outputs with parallel workers" in withFolder { root=>
    val cfg=partial(root)
    val a=root.resolve("serial");val b=root.resolve("parallel")
    val keys=Variants.catalog.map(_.key)
    val serial=new Pipeline(cfg,a,Some(source)).variants(keys,"",25,"result",1)()
    val driver=Thread.currentThread()
    val parallel=new Pipeline(cfg,b,Some(source)).variants(keys,"",25,"result",4)((_,_)=>Thread.currentThread() shouldBe driver)
    keys.foreach { key=>
      serial.field(key).field("ok").bool() shouldBe true
      parallel.field(key).field("ok").bool() shouldBe true
      Json.read(b.resolve(s"result_$key.json")) shouldBe Json.read(a.resolve(s"result_$key.json"))
    }
  }

  it should "isolate worker errors to their variants and propagate cancellation" in withFolder { root=>
    val cfg=partial(root)
    val broken=root.resolve("missing-pca.simedape")
    ModelIO.write(broken,ModelIO.read(source).copy(pca=Map.empty))
    val out=root.resolve("isolated")
    val status=new Pipeline(cfg,out,Some(broken)).variants(Vector("avg","pca_sp","pca_d_base","unknown"),"",25,"result",3)()
    status.field("avg").field("ok").bool() shouldBe true
    Vector("pca_sp","pca_d_base","unknown").foreach(k=>status.field(k).field("ok").bool() shouldBe false)
    intercept[CancellationException] {
      new Pipeline(cfg,root.resolve("cancelled"),Some(source),log=message=>{
        if message.endsWith(": completed") then throw new CancellationException("cancel estimates")
      }).variants(Vector("avg","pca_sp"),"",25,"result",2)()
    }
    Using.resource(Files.walk(root)) { paths=>
      paths.iterator().asScala.exists(_.getFileName.toString.startsWith(".metrics-")) shouldBe false
    }
  }
