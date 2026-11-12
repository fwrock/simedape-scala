package org.interscity.htc.parity

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import spray.json.*
import Json.*
import java.nio.file.{Files,Path}
import java.util.zip.{ZipFile,ZipOutputStream,ZipEntry}
import java.util.concurrent.CancellationException
import scala.jdk.CollectionConverters.*
import scala.util.Using
import org.interscity.htc.data.Models.WarpingStep

class DtwFinalizationSpec extends AnyFlatSpec with Matchers:
  private def temporary(body: Path=>Unit): Unit =
    val p=Files.createTempDirectory("dtw-finalization-")
    try body(p) finally ModelIO.deletePathSpools(p)
  private def legacy(file: Path): Unit =
    val temp=file.resolveSibling("legacy.tmp")
    Using.resource(new ZipFile(file.toFile)) { zip=>
      Using.resource(new ZipOutputStream(Files.newOutputStream(temp))) { out=>
        zip.entries().asScala.filterNot(_.getName=="final_costs.npy").foreach { e=>
          out.putNextEntry(new ZipEntry(e.getName));Using.resource(zip.getInputStream(e))(_.transferTo(out));out.closeEntry()
        }
      }
    }
    Files.move(temp,file,java.nio.file.StandardCopyOption.REPLACE_EXISTING)
  "DTW diagnostics" should "read final costs from legacy and new archives without spilling cost fields and honor cancellation" in temporary { root=>
    val expected=Vector(List.empty[WarpingStep],List(WarpingStep(0,0,.5,false),WarpingStep(1,1,2,false)),List(WarpingStep(0,0,3,false)))
    ModelIO.writePaths(root,0,expected.size,expected.iterator)
    ModelIO.finalCosts(root,0) shouldBe Vector(2d,3d)
    legacy(root.resolve("cluster_0.wpz"))
    val progress=scala.collection.mutable.ArrayBuffer.empty[Long]
    ModelIO.finalCosts(root,0,progress=(n,_)=>{progress+=n;()}) shouldBe Vector(2d,3d)
    progress.last shouldBe 3L
    Using.resource(Files.list(root)) { files=>files.iterator().asScala.exists(_.getFileName.toString.startsWith(".path-array-")) shouldBe false }
    intercept[CancellationException] {ModelIO.finalCosts(root,0,()=>throw new CancellationException("cancel diagnostics"))}
  }
  "Recovery" should "adopt complete legacy standalone paths after interrupted diagnostics without loading or recalculating the baseline" in temporary { root=>
    val csv=Files.createDirectories(root.resolve("csv"))
    for i<-0 until 6 do Files.writeString(csv.resolve(s"${i+1}.csv"),"time;vehicle;count\n"+(1 to 12).map(j=>s"$j;v$i;${10+math.sin(j*.4+i%2)}").mkString("\n"))
    val cfg=RunConfig(Configuration.normalize(obj("scenario_dir"->JsString(csv.toString),"intervals"->obj("end_time"->JsNumber(12),"interval_size"->JsNumber(12)),"clustering"->obj("n_clusters"->JsNumber(2),"max_iter"->JsNumber(3)))))
    val source=root.resolve("source")
    intercept[CancellationException] {
      new Pipeline(cfg,source,log=message=>if message.startsWith("DTW finished:") then throw new CancellationException("simulated interruption before receipt and diagnostics"))
        .run(Vector("data_load","process_dataset","clustering","simulation_points","warping_paths").map(StageRequest(_)))
    }
    for k<-0 until 2 do legacy(source.resolve(s"warping_paths/cluster_$k.wpz"))
    val original=Files.readAllBytes(source.resolve("model.simedape")).toVector
    val hashes=(0 until 2).map(k=>Files.readAllBytes(source.resolve(s"warping_paths/cluster_$k.wpz")).toVector)
    val job=obj("run_id"->JsString("interrupted"),"status"->JsString("failed"),"meta"->obj("training"->JsBoolean(true),"output_dir"->JsString(source.toString),"stages"->strings(Vector("clustering","warping_paths","model_export"))))
    val plan=TrainingRecovery.plan(job)
    plan.reused should contain("warping_paths")
    plan.stages.map(_.name) shouldBe Vector("dtw_diagnostics","model_export")
    plan.dtwSource shouldBe Some(source.resolve("warping_paths"))
    ModelIO.deletePathSpools(csv)
    val logs=scala.collection.mutable.ArrayBuffer.empty[String]
    val dest=root.resolve("resumed")
    new Pipeline(plan.config,dest,Some(source),log=m=>{logs+=m;()},recovery=Some(plan)).run(plan.stages)
    val result=ModelIO.read(dest.resolve("model.simedape"))
    result.dtw.nonEmpty shouldBe true
    result.report.get.summary.field("clusters").values.forall(_.field("dtw_distance")!=JsNull) shouldBe true
    logs.exists(_.startsWith("DTW started:")) shouldBe false
    Files.readAllBytes(source.resolve("model.simedape")).toVector shouldBe original
    for k<-0 until 2 do Files.readAllBytes(source.resolve(s"warping_paths/cluster_$k.wpz")).toVector shouldBe hashes(k)
    TrainingRecovery.plan(job,obj("warping_paths"->obj("algorithm"->JsString("fastdtw")))).stages.map(_.name) should contain("warping_paths")
    Files.delete(source.resolve("warping_paths/cluster_1.wpz"))
    TrainingRecovery.plan(job).dtwSource shouldBe None
  }
