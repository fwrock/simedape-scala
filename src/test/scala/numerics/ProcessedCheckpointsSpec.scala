package org.interscity.htc.parity

import java.nio.file.{Files,Path}
import java.util.concurrent.CancellationException
import java.io.RandomAccessFile
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import spray.json.*
import Json.*

class ProcessedCheckpointsSpec extends AnyFlatSpec with Matchers:
  private def temporary(test: Path=>Unit): Unit =
    val root=Files.createTempDirectory("processed-checkpoints-")
    try test(root) finally ModelIO.deletePathSpools(root)
  private val cfg=RunConfig(Configuration.normalize(obj("data_source"->JsString("csv"),"scenario_dir"->JsString("/unchanged/baseline"),
    "clickhouse"->obj("password"->JsString("private-fixture-password")))))
  private val rows=Vector(Series("é/1",0,60,Array(1.0,3.0,2.0),Vector("v-a","v-b")),Series("2",0,60,Array(7.0,7.0),Vector.empty))
  private val data=Dataset(rows,Map("é/1"->Road("é/1",100,30,12)),Map("é/1"->Vector(Vector("v-a"),Vector("v-b"))),"fixture-source")
  private val check=()=>()
  private val progress=(done: Int,total: Int)=>()

  "Processed checkpoints" should "round-trip ragged data, Unicode, vehicle membership and normalized arrays exactly" in temporary { root=>
    val store=new ProcessedCheckpoints(root)
    store.begin(cfg,Vector("dtw"))
    store.saveDataset(data,cfg,check,progress)
    val prepared=Sources.prepare(data,8)
    store.savePrepared(prepared,cfg,check,progress)
    val restored=store.loadDataset(store.dataset(cfg).get,check,progress)
    restored.source shouldBe data.source
    restored.roads shouldBe data.roads
    restored.streetVehicles shouldBe data.streetVehicles
    restored.series.map(_.label) shouldBe data.series.map(_.label)
    restored.series.zip(rows).foreach { (got,want)=>
      got.values.toVector shouldBe want.values.toVector
      got.vehicles shouldBe want.vehicles
    }
    val normalized=store.loadPrepared(store.prepared(cfg).get,restored,check,progress)
    normalized.means.toVector shouldBe prepared.means.toVector
    normalized.stds.toVector shouldBe prepared.stds.toVector
    normalized.normalized.map(_.toVector).toVector shouldBe prepared.normalized.map(_.toVector).toVector
    Files.readString(store.folder.resolve("training.json")) should not include "private-fixture-password"
    val changed=RunConfig(JsObject(cfg.json.fields+("scenario_dir"->JsString("/other/baseline"))))
    store.dataset(changed) shouldBe None
    store.prepared(changed) shouldBe None
  }

  it should "reject damaged payloads and avoid publishing cancelled writes" in temporary { root=>
    val store=new ProcessedCheckpoints(root)
    store.begin(cfg,Vector("dtw"));store.saveDataset(data,cfg,check,progress)
    val ref=store.dataset(cfg).get
    val file=new RandomAccessFile(Path.of(ref.field("path").text()).toFile,"rw")
    try
      file.seek(file.length()-5);val value=file.readByte();file.seek(file.length()-5);file.writeByte(value ^ 1)
    finally file.close()
    intercept[IllegalArgumentException](store.loadDataset(ref,check,progress)).getMessage should include("checksum")
    val other=new ProcessedCheckpoints(root.resolve("cancelled"));other.begin(cfg,Vector("dtw"))
    intercept[CancellationException] {
      other.saveDataset(data,cfg,()=>throw new CancellationException("fixture"),progress)
    }
    other.dataset(cfg) shouldBe None
    Files.exists(other.folder.resolve("dataset.bin")) shouldBe false
  }

  it should "retain immutable parent references without copying processed arrays" in temporary { root=>
    val parent=new ProcessedCheckpoints(root.resolve("parent"));parent.begin(cfg,Vector("dtw"))
    parent.saveDataset(data,cfg,check,progress);parent.savePrepared(Sources.prepare(data,8),cfg,check,progress)
    val child=new ProcessedCheckpoints(root.resolve("child"));child.begin(cfg,Vector("dtw"),Some(parent))
    child.dataset(cfg) shouldBe parent.dataset(cfg)
    child.prepared(cfg) shouldBe parent.prepared(cfg)
    Files.exists(child.folder.resolve("dataset.bin")) shouldBe false
    Files.exists(child.folder.resolve("prepared.bin")) shouldBe false
  }
