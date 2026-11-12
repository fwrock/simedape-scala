package org.interscity.htc.parity

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.interscity.htc.warping.DTWComputer
import java.nio.file.Files
import scala.jdk.CollectionConverters.*
import scala.util.Using

class ActorWarpingSpec extends AnyFlatSpec with Matchers:
  "Actor DTW progress" should "report path counts and storage completion on the driver" in {
    val rows=Vector.tabulate(300) { i=>
      Series(i.toString,0,60,Array.tabulate(24)(j=>math.sin(j*0.4)+i*0.001),Vector.empty)
    }
    val prepared=Sources.prepare(Dataset(rows,Map.empty,Map.empty,"progress-fixture"),24)
    val clusters=Clusters(Array.fill(rows.size)(0),Array(prepared.normalized(0)),Array(0))
    val model=TrainedModel(Json.empty,rows.map(_.label),clusters,prepared.means,prepared.stds,Map.empty,rows.map(_.vehicles))
    val root=Files.createTempDirectory("actor-dtw-progress-")
    val driver=Thread.currentThread()
    val counts=scala.collection.mutable.ArrayBuffer.empty[Long]
    val logs=scala.collection.mutable.ArrayBuffer.empty[String]
    try
      Training.warping(model,prepared,root,progress=message=>{
        Thread.currentThread() shouldBe driver
        logs+=message
      },onPhase=phase=>{
        Thread.currentThread() shouldBe driver
        if phase.name=="compute_and_store_paths" then counts+=phase.completed.get
      })
      counts.head shouldBe 0L
      counts.last shouldBe rows.size.toLong
      counts.toVector shouldBe counts.sorted.toVector
      logs.head should include("DTW started:")
      logs.find(_.startsWith("DTW finished:")).get should include("1/1")
      logs.find(_.startsWith("DTW finished:")).get should include("300/300 paths computed")
    finally Using.resource(Files.walk(root))(_.iterator().asScala.toVector.reverse.foreach(Files.delete(_)))
  }

  "Actor DTW training" should "preserve sequential paths, member order and both portable precisions" in {
    val rows=Vector.tabulate(12) { i=>
      Series(i.toString,0,60,Array.tabulate(24)(j=>math.sin(j*0.4+i%3)+i*0.02),Vector.empty)
    }
    val prepared=Sources.prepare(Dataset(rows,Map.empty,Map.empty,"actor-fixture"),24)
    val labels=Array.tabulate(12)(_%3)
    val clusters=Clusters(labels,Array.tabulate(3)(prepared.normalized(_)),Array(0,1,2))
    val model=TrainedModel(Json.empty,rows.map(_.label),clusters,prepared.means,prepared.stds,Map.empty,rows.map(_.vehicles))
    val root=Files.createTempDirectory("actor-dtw-")
    try
      for precision<-Vector("float64","float32") do
        val serial=Training.warping(model,prepared,root.resolve(s"serial-$precision"),1,precision)
        val parallel=Training.warping(model,prepared,root.resolve(s"parallel-$precision"),2,precision,batchSize=2)
        for k<-0 until clusters.count do
          val a=ModelIO.paths(serial.dtw.get,k)
          val b=ModelIO.paths(parallel.dtw.get,k)
          a.size shouldBe clusters.members(k).length
          b.size shouldBe a.size
          for (member,position)<-clusters.members(k).zipWithIndex do
            b.path(position) shouldBe a.path(position)
            val expected=DTWComputer.warpingPath(clusters.centroids(k),prepared.normalized(member))._1
            val actual=b.path(position)
            actual.map(s=>(s.i,s.j,s.descending)) shouldBe expected.map(s=>(s.i,s.j,s.descending))
            actual.zip(expected).foreach { (got,want)=>got.cost shouldBe want.cost +- (if precision=="float32" then 1e-5 else 1e-12) }
      Using.resource(Files.walk(root)) { stream=>
        stream.iterator().asScala.exists(_.getFileName.toString.startsWith(".paths-")) shouldBe false
      }
    finally Using.resource(Files.walk(root))(_.iterator().asScala.toVector.reverse.foreach(Files.delete(_)))
  }

  it should "persist every FastDTW batch and preserve algorithm settings through export and reload" in {
    val rows=Vector.tabulate(19)(i=>Series(i.toString,0,60,Array.tabulate(65)(j=>math.sin(j*.2+i*.1)),Vector.empty))
    val data=Sources.prepare(Dataset(rows,Map.empty,Map.empty,"fast-fixture"),65)
    val model=TrainedModel(Json.empty,rows.map(_.label),Clusters(Array.fill(rows.size)(0),Array(data.normalized(0)),Array(0)),data.means,data.stds,Map.empty,rows.map(_.vehicles))
    val root=Files.createTempDirectory("fast-dtw-")
    try
      val trained=Training.warping(model,data,root.resolve("paths"),workers=3,algorithm="fastdtw",radius=2,batchSize=3)
      val paths=ModelIO.paths(trained.dtw.get,0)
      paths.size shouldBe rows.size
      for i<-rows.indices do
        paths.path(i) shouldBe org.interscity.htc.warping.FastDTWComputer.warpingPath(data.normalized(0),data.normalized(i),2)._1
        paths.translate(i,data.normalized(0)).zip(data.normalized(i)).foreach((a,b)=>a shouldBe b +- 1e-6)
      val file=root.resolve("model.simedape")
      ModelIO.write(file,trained)
      import Json.*
      ModelIO.read(file).config.field("warping_paths").field("algorithm").text() shouldBe "fastdtw"
      ModelIO.paths(file,0).path(18) shouldBe paths.path(18)
    finally ModelIO.deletePathSpools(root)
  }

  it should "drain workers and remove batch spools when cancelled during computation" in {
    val rows=Vector.tabulate(100)(i=>Series(i.toString,0,60,Array.tabulate(128)(j=>math.sin(j*.1+i)),Vector.empty))
    val data=Sources.prepare(Dataset(rows,Map.empty,Map.empty,"cancel-fixture"),128)
    val model=TrainedModel(Json.empty,rows.map(_.label),Clusters(Array.fill(rows.size)(0),Array(data.normalized(0)),Array(0)),data.means,data.stds,Map.empty,rows.map(_.vehicles))
    val root=Files.createTempDirectory("cancel-dtw-")
    var checks=0
    try
      intercept[java.util.concurrent.CancellationException] {
        Training.warping(model,data,root,workers=2,batchSize=1,check=()=>{
          checks+=1
          if checks>=3 then throw new java.util.concurrent.CancellationException("fixture cancellation")
        })
      }
      Using.resource(Files.list(root))(_.iterator().asScala.exists(_.getFileName.toString.startsWith(".paths-"))) shouldBe false
    finally ModelIO.deletePathSpools(root)
  }
