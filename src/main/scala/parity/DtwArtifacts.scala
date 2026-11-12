package org.interscity.htc.parity

import java.nio.file.{Files,Path}
import java.util.zip.ZipFile
import java.security.{MessageDigest,DigestOutputStream}
import java.io.{DataOutputStream,OutputStream}
import scala.util.{Try,Using}
import spray.json.*
import Json.*

/** Complete cluster archives are independently recoverable before diagnostics/export. */
private[parity] object DtwArtifacts:
  def signature(model: TrainedModel): String =
    val digest=MessageDigest.getInstance("SHA-256")
    val out=new DataOutputStream(new DigestOutputStream(OutputStream.nullOutputStream(),digest))
    model.labels.foreach { label=>val b=label.getBytes(java.nio.charset.StandardCharsets.UTF_8);out.writeInt(b.length);out.write(b) }
    model.clusters.labels.foreach(out.writeInt);model.clusters.simulationPoints.foreach(out.writeInt)
    model.clusters.centroids.foreach(_.foreach(out.writeDouble))
    model.means.foreach(out.writeDouble);model.stds.foreach(out.writeDouble);out.close()
    ProcessedCheckpoints.hex(digest.digest())
  def inspect(folder: Path,sizes: Vector[Int],precision: String,check: ()=>Unit=()=>()): JsObject =
    val files=sizes.indices.map { k=>
      check();val file=folder.resolve(s"cluster_$k.wpz")
      Using.resource(new ZipFile(file.toFile)) { zip=>
        val headers=ModelIO.pathKeys.map { key=>
          val entry=Option(zip.getEntry(key+".npy")).getOrElse(throw IllegalArgumentException(s"Incomplete DTW archive: $file ($key)"))
          val h=Using.resource(zip.getInputStream(entry))(Npy.readHeader)
          require(h.shape.size==1 && entry.getSize>=h.bytes,s"Invalid DTW field $key")
          key->h
        }.toMap
        require(headers("offsets").dtype=="<i8" && headers("offsets").elements==sizes(k)+1L,"DTW member count differs from clustering")
        val steps=Using.resource(ModelIO.paths(folder,k,Vector("offsets"))) { paths=>
          require(paths.offset(0)==0,"Invalid first DTW offset")
          var previous=0L
          for i<-1 to paths.size do
            if i%4096==0 then check()
            val current=paths.offset(i);require(current>=previous,"Nonmonotonic DTW offsets");previous=current
          previous
        }
        for key<-Vector("i0","j0") do require(headers(key).dtype=="<i4" && headers(key).elements==sizes(k),"Invalid DTW starting coordinates")
        for key<-Vector("di","dj","d","fun") do require(headers(key).elements==steps,s"Truncated DTW field $key")
        require(headers("d").dtype==(if precision=="float32" then "<f4" else "<f8"),"DTW precision differs from requested settings")
        for key<-Vector("di","dj","fun") do require(headers(key).dtype=="|u1",s"Invalid DTW field dtype $key")
        obj("cluster"->JsNumber(k),"paths"->JsNumber(sizes(k)),"steps"->JsNumber(steps),"bytes"->JsNumber(Files.size(file)),"modified"->JsNumber(Files.getLastModifiedTime(file).toMillis))
      }
    }.toVector
    obj("clusters"->JsArray(files),"paths"->JsNumber(sizes.map(_.toLong).sum))
  def record(folder: Path,model: TrainedModel,settings: JsObject,precision: String,check: ()=>Unit): Unit =
    val details=inspect(folder,(0 until model.clusters.count).map(model.clusters.members(_).length).toVector,precision,check)
    Json.write(folder.resolve("complete.json"),JsObject(details.fields++Map("version"->JsNumber(1),"model_signature"->JsString(signature(model)),"settings"->settings,"precision"->JsString(precision))))
  def verify(folder: Path,model: TrainedModel,precision: String,check: ()=>Unit=()=>()): Unit =
    inspect(folder,(0 until model.clusters.count).map(model.clusters.members(_).length).toVector,precision,check)
    val receipt=folder.resolve("complete.json")
    if Files.isRegularFile(receipt) then require(Json.read(receipt).field("model_signature").text()==signature(model),"Saved DTW paths belong to different clustering")
  def discover(source: Path,sizes: Vector[Int],precision: String,settings: JsValue): Option[Path] =
    val folder=source.resolve("warping_paths")
    if sizes.isEmpty || !Files.isDirectory(folder) then None
    else Try {
      inspect(folder,sizes,precision)
      val receipt=folder.resolve("complete.json")
      if Files.isRegularFile(receipt) then
        val saved=Json.read(receipt)
        require(saved.field("version").int()==1 && saved.field("precision").text()==precision,"Invalid DTW completion receipt")
        val a=saved.field("settings");val algorithm=settings.field("algorithm").text("exact")
        require(a.field("algorithm").text("exact")==algorithm && (algorithm!="fastdtw" || a.field("radius").int(1)==settings.field("radius").int(1)),"DTW settings differ")
      folder
    }.toOption
