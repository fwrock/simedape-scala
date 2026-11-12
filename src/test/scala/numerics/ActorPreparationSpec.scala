package org.interscity.htc.parity

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.tslearn.preprocessing.TimeSeriesResampler
import java.nio.file.{Files,Path}
import java.util.concurrent.CancellationException
import scala.jdk.CollectionConverters.*
import scala.util.Using
import spray.json.*

class ActorPreparationSpec extends AnyFlatSpec with Matchers:
  private def dataset(count: Int): Dataset =
    val rows=Vector.tabulate(count) { i=>
      val values=Array.tabulate(5+i%11)(j=>if i%7==0 then 7.25 else math.sin(j*0.4+i)+i*0.2)
      Series(s"link-$i",0,60,values,Vector(s"vehicle-$i"))
    }
    Dataset(rows,Map.empty,Map.empty,"preparation-fixture")

  "Actor preparation" should "preserve every row and normalization value across interpolation methods" in {
    val data=dataset(193)
    val caller=Thread.currentThread()
    for method<-Vector("tslearn","linear","poly","spline","newton","lagrange","vandermonde") do
      val serial=Sources.prepare(data,24,method,workers=1)
      val messages=scala.collection.mutable.ArrayBuffer.empty[String]
      val parallel=Sources.prepare(data,24,method,workers=3,check=()=>{
        Thread.currentThread() shouldBe caller
      },progress=message=>{
        Thread.currentThread() shouldBe caller
        messages+=message
      })
      parallel.dataset shouldBe data
      parallel.means.toVector shouldBe serial.means.toVector
      parallel.stds.toVector shouldBe serial.stds.toVector
      parallel.normalized.map(_.toVector).toVector shouldBe serial.normalized.map(_.toVector).toVector
      for i<-data.series.indices do
        val raw=TimeSeriesResampler.resample(data.series(i).values,24,method)
        val mean=raw.sum/raw.length
        val sigma=math.sqrt(raw.iterator.map(v=>(v-mean)*(v-mean)).sum/raw.length)
        parallel.means(i) shouldBe mean
        parallel.stds(i) shouldBe (if sigma==0 then 1.0 else sigma)
        parallel.normalized(i).toVector shouldBe raw.map(v=>(v-mean)/(if sigma==0 then 1.0 else sigma)).toVector
      messages.last shouldBe "Prepared 4/4 batches"
  }

  it should "propagate cancellation and worker errors without returning partial preparation" in {
    val data=dataset(193)
    intercept[CancellationException] {
      Sources.prepare(data,24,workers=3,progress=_=>throw new CancellationException("requested"))
    }.getMessage shouldBe "requested"
    intercept[IllegalArgumentException] {Sources.prepare(data,24,"unknown",workers=3)}
    intercept[IllegalArgumentException] {Sources.prepare(data,24,workers=0)}
    intercept[IllegalArgumentException] {Sources.prepare(data,24,workers=257)}
    // A subsequent invocation must remain usable after either failure path.
    Sources.prepare(data,24,workers=2).normalized.length shouldBe data.series.size
  }

  private def withFiles(body: Path=>Unit): Unit =
    val root=Files.createTempDirectory("actor-csv-")
    try
      Vector("2-b","10-a","2-a","3-a").zipWithIndex.foreach { (name,index)=>
        Files.writeString(root.resolve(s"$name.csv"),s"\uFEFFtime;vehicle;count\n1;\"v;$index\";${index+1}\n2;v$index;${index+2}\n61;w$index;4\n62;x$index;5\n")
      }
      body(root)
    finally Using.resource(Files.walk(root))(_.iterator().asScala.toVector.reverse.foreach(Files.delete(_)))

  private def config(root: Path): RunConfig = RunConfig(Json.obj(
    "scenario_dir"->JsString(root.toString),"intervals"->Json.obj("start_time"->JsNumber(0),"end_time"->JsNumber(120),"interval_size"->JsNumber(60))))

  "Actor CSV loading" should "preserve sorted file order, duplicate link membership and quoted fields" in withFiles { root=>
    val caller=Thread.currentThread()
    val serial=Sources.load(config(root),workers=1)
    val messages=scala.collection.mutable.ArrayBuffer.empty[String]
    val parallel=Sources.load(config(root),workers=3,check=()=>{
      Thread.currentThread() shouldBe caller
    },progress=message=>{
      Thread.currentThread() shouldBe caller
      messages+=message
    })
    parallel.series.map(_.label) shouldBe serial.series.map(_.label)
    parallel.series.map(_.values.toVector) shouldBe serial.series.map(_.values.toVector)
    parallel.series.map(_.vehicles) shouldBe serial.series.map(_.vehicles)
    parallel.streetVehicles shouldBe serial.streetVehicles
    parallel.streetVehicles("2").size shouldBe 4
    parallel.series.head.vehicles.head shouldBe "v;1"
    messages.last shouldBe "Loaded 4/4 CSV files"
  }

  it should "propagate malformed input and cancellation and allow another load afterward" in withFiles { root=>
    val bad=root.resolve("0-bad.csv")
    Files.writeString(bad,"time;vehicle\n1;v\n")
    intercept[IllegalArgumentException] {Sources.load(config(root),workers=2)}.getMessage should include("Missing")
    Files.delete(bad)
    intercept[CancellationException] {
      Sources.load(config(root),workers=2,progress=_=>throw new CancellationException("cancel loading"))
    }.getMessage shouldBe "cancel loading"
    Sources.load(config(root),workers=2).series.size shouldBe 8
    intercept[IllegalArgumentException] {Sources.load(config(root),workers=0)}
  }
