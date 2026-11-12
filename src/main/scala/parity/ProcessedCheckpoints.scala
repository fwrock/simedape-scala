package org.interscity.htc.parity

import spray.json.*
import Json.*
import java.io.{DataInputStream,DataOutputStream,BufferedInputStream,BufferedOutputStream}
import java.nio.{ByteBuffer,ByteOrder}
import java.nio.file.{Files,Path,StandardCopyOption,AtomicMoveNotSupportedException}
import java.security.{MessageDigest,DigestInputStream,DigestOutputStream}
import scala.util.Using

/** Immutable, streamed training inputs. Receipts are published only after the binary file is complete. */
private[parity] final class ProcessedCheckpoints(val output: Path):
  val folder: Path = output.resolve(".checkpoints")
  private val manifest=folder.resolve("training.json")
  def state: JsObject =
    if !Files.isRegularFile(manifest) then Json.empty
    else
      val value=Json.read(manifest).asJsObject
      require(value.field("version").int()==1,"Unsupported training checkpoint version")
      value
  def begin(config: RunConfig,methods: Vector[String],inherit: Option[ProcessedCheckpoints]=None,reuseDataset: Boolean=true,reusePrepared: Boolean=true,modelReference: Option[JsObject]=None): Unit =
    val previous=inherit.map(_.state).getOrElse(Json.empty)
    Json.write(manifest,obj("version"->JsNumber(1),"config"->ProcessedCheckpoints.safeConfig(config.json),"methods"->Json.strings(methods),
      "model"->modelReference.getOrElse(JsNull),"dataset"->(if reuseDataset then previous.field("dataset") else JsNull),"prepared"->(if reusePrepared then previous.field("prepared") else JsNull)))
  private def update(key: String,value: JsValue): Unit = Json.write(manifest,JsObject(state.fields+(key->value)))
  def reference(kind: String,config: RunConfig): Option[JsObject] =
    state.field(kind) match
      case ref: JsObject if ref.field("fingerprint").text()==ProcessedCheckpoints.fingerprint(config)=>
        val path=Path.of(ref.field("path").text())
        if Files.isRegularFile(path) && Files.size(path)==ref.field("bytes").number().toLong then Some(ref) else None
      case _=>None
  def dataset(config: RunConfig): Option[JsObject] = reference("dataset",config)
  def prepared(config: RunConfig): Option[JsObject] = for
    data<-dataset(config)
    prep<-reference("prepared",config)
    if prep.field("dataset_sha256")==data.field("sha256")
  yield prep
  def recordModel(model: TrainedModel): Unit =
    val file=output.resolve("model.simedape")
    val selection=PcaSelection.read(model.config.field("pca_training",state.field("model").field("pca_selection",obj("n_components"->state.field("model").field("pca_components",JsNumber(5))))))
    val components=JsNumber(selection.components)
    update("model",obj("path"->JsString(file.toAbsolutePath.toString),"bytes"->JsNumber(Files.size(file)),"modified"->JsNumber(Files.getLastModifiedTime(file).toMillis),"pca_components"->components,"pca_selection"->selection.json,"dataset_sha256"->state.field("dataset").field("sha256")))
  def modelReference: Option[JsObject] =
    val local=output.resolve("model.simedape")
    val candidate=if Files.isRegularFile(manifest) then state.field("model") else if Files.isRegularFile(local) then
      obj("path"->JsString(local.toAbsolutePath.toString),"bytes"->JsNumber(Files.size(local)),"modified"->JsNumber(Files.getLastModifiedTime(local).toMillis))
    else JsNull
    candidate match
      case ref: JsObject=>
        val file=Path.of(ref.field("path").text())
        Option.when(Files.isRegularFile(file) && Files.size(file)==ref.field("bytes").number().toLong && Files.getLastModifiedTime(file).toMillis==ref.field("modified").number().toLong)(ref)
      case _=>None
  def validModel: Boolean = modelReference.nonEmpty

  private def write(kind: String,config: RunConfig,count: Int,maxLength: Int,extra: JsObject=Json.empty,check: ()=>Unit)(body: DataOutputStream=>Unit): Unit =
    Files.createDirectories(folder)
    val temporary=Files.createTempFile(folder,s".$kind-",".tmp")
    val destination=folder.resolve(s"$kind.bin")
    val digest=MessageDigest.getInstance("SHA-256")
    try
      Storage.writing(destination,s"Save $kind checkpoint") {
        Using.resource(new DataOutputStream(new BufferedOutputStream(new DigestOutputStream(Files.newOutputStream(temporary),digest),1024*1024)))(body)
        check()
        try Files.move(temporary,destination,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING)
        catch case _: AtomicMoveNotSupportedException=>Files.move(temporary,destination,StandardCopyOption.REPLACE_EXISTING)
        update(kind,JsObject(extra.fields++Map("path"->JsString(destination.toAbsolutePath.toString),"bytes"->JsNumber(Files.size(destination)),
          "sha256"->JsString(ProcessedCheckpoints.hex(digest.digest())),"fingerprint"->JsString(ProcessedCheckpoints.fingerprint(config)),
          "series"->JsNumber(count),"max_length"->JsNumber(maxLength))))
      }
    finally Files.deleteIfExists(temporary)
  private def read[A](ref: JsObject,check: ()=>Unit)(body: DataInputStream=>A): A =
    val digest=MessageDigest.getInstance("SHA-256")
    Using.resource(new DataInputStream(new BufferedInputStream(new DigestInputStream(Files.newInputStream(Path.of(ref.field("path").text())),digest),1024*1024))) { in=>
      val value=body(in)
      require(in.read()== -1,"Extra data in processed checkpoint")
      require(ProcessedCheckpoints.hex(digest.digest())==ref.field("sha256").text(),"Processed checkpoint checksum mismatch")
      check();value
    }
  private def text(out: DataOutputStream,value: String): Unit =
    val bytes=value.getBytes(java.nio.charset.StandardCharsets.UTF_8);out.writeInt(bytes.length);out.write(bytes)
  private def text(in: DataInputStream): String =
    val count=in.readInt();require(count>=0 && count<=16777216,"Invalid checkpoint string length")
    val bytes=in.readNBytes(count);require(bytes.length==count,"Truncated checkpoint string")
    new String(bytes,java.nio.charset.StandardCharsets.UTF_8)
  private def strings(out: DataOutputStream,values: Vector[String]): Unit = {out.writeInt(values.size);values.foreach(text(out,_))}
  private def strings(in: DataInputStream): Vector[String] =
    val count=in.readInt();require(count>=0,"Invalid checkpoint string count");Vector.fill(count)(text(in))
  // Bulk primitive blocks avoid one digest/I/O operation per double on city-sized arrays.
  private def doubles(out: DataOutputStream,values: Array[Double],buffer: ByteBuffer): Unit =
    out.writeInt(values.length)
    var position=0
    while position<values.length do
      buffer.clear()
      val count=math.min(values.length-position,buffer.capacity()/8)
      var i=0
      while i<count do {buffer.putDouble(values(position+i));i+=1}
      out.write(buffer.array(),0,count*8);position+=count
  private def doubles(in: DataInputStream,maxLength: Int,buffer: ByteBuffer): Array[Double] =
    val size=in.readInt();require(size>=0 && size<=maxLength,"Invalid checkpoint series length")
    val values=new Array[Double](size);var position=0
    while position<size do
      val count=math.min(size-position,buffer.capacity()/8)
      in.readFully(buffer.array(),0,count*8);buffer.position(0)
      var i=0
      while i<count do {values(position+i)=buffer.getDouble();i+=1}
      position+=count
    values
  private def tick(index: Int,total: Int,check: ()=>Unit,progress: (Int,Int)=>Unit): Unit =
    if index%4096==0 || index==total then {check();progress(index,total)}
  private def datasetBody(out: DataOutputStream,value: Dataset,check: ()=>Unit,progress: (Int,Int)=>Unit): Unit =
    text(out,"simedape.dataset.v1");text(out,value.source)
    out.writeInt(value.roads.size)
    value.roads.toVector.sortBy(_._1).foreach { (id,r)=>check();text(out,id);out.writeDouble(r.length);out.writeDouble(r.capacity);out.writeDouble(r.freeSpeed) }
    out.writeInt(value.streetVehicles.size)
    value.streetVehicles.toVector.sortBy(_._1).foreach { (id,groups)=>
      check();text(out,id);out.writeInt(groups.size);groups.foreach(strings(out,_))
    }
    out.writeInt(value.series.size)
    val buffer=ByteBuffer.allocate(65536).order(ByteOrder.BIG_ENDIAN)
    value.series.iterator.zipWithIndex.foreach { (s,i)=>
      tick(i,value.series.size,check,progress)
      text(out,s.link);out.writeLong(s.left);out.writeLong(s.right);doubles(out,s.values,buffer);strings(out,s.vehicles)
    }
    tick(value.series.size,value.series.size,check,progress)
  def saveDataset(value: Dataset,config: RunConfig,check: ()=>Unit,progress: (Int,Int)=>Unit): Unit =
    write("dataset",config,value.series.size,value.maxSize,check=check)(out=>datasetBody(out,value,check,progress))
  def datasetDigest(value: Dataset,check: ()=>Unit,progress: (Int,Int)=>Unit): String =
    val digest=MessageDigest.getInstance("SHA-256")
    Using.resource(new DataOutputStream(new BufferedOutputStream(new DigestOutputStream(java.io.OutputStream.nullOutputStream(),digest),1024*1024))) { out=>
      datasetBody(out,value,check,progress)
    }
    ProcessedCheckpoints.hex(digest.digest())
  def loadDataset(ref: JsObject,check: ()=>Unit,progress: (Int,Int)=>Unit): Dataset = read(ref,check) { in=>
    require(text(in)=="simedape.dataset.v1","Unsupported dataset checkpoint")
    val source=text(in)
    val roadCount=in.readInt();require(roadCount>=0,"Invalid road count")
    val roads=Vector.fill(roadCount) { check();val id=text(in);id->Road(id,in.readDouble(),in.readDouble(),in.readDouble()) }.toMap
    val groupCount=in.readInt();require(groupCount>=0,"Invalid vehicle group count")
    val groups=Vector.fill(groupCount) { check();val id=text(in);val count=in.readInt();require(count>=0,"Invalid vehicle groups");id->Vector.fill(count)(strings(in)) }.toMap
    val count=in.readInt();require(count==ref.field("series").int(),"Checkpoint series count mismatch")
    val buffer=ByteBuffer.allocate(65536).order(ByteOrder.BIG_ENDIAN)
    val series=Vector.tabulate(count) { i=>
      tick(i,count,check,progress)
      Series(text(in),in.readLong(),in.readLong(),doubles(in,ref.field("max_length").int(),buffer),strings(in))
    }
    tick(count,count,check,progress);Dataset(series,roads,groups,source)
  }
  def savePrepared(value: Prepared,config: RunConfig,check: ()=>Unit,progress: (Int,Int)=>Unit): Unit =
    val raw=dataset(config).getOrElse(throw IllegalArgumentException("Save the dataset before its processed checkpoint"))
    write("prepared",config,value.normalized.length,value.normalized.iterator.map(_.length).max, obj("dataset_sha256"->raw.field("sha256")),check) { out=>
      text(out,"simedape.prepared.v1");out.writeInt(value.normalized.length)
      val buffer=ByteBuffer.allocate(65536).order(ByteOrder.BIG_ENDIAN)
      value.normalized.indices.foreach { i=>
        tick(i,value.normalized.length,check,progress)
        out.writeDouble(value.means(i));out.writeDouble(value.stds(i));doubles(out,value.normalized(i),buffer)
      }
      tick(value.normalized.length,value.normalized.length,check,progress)
    }
  def loadPrepared(ref: JsObject,data: Dataset,check: ()=>Unit,progress: (Int,Int)=>Unit): Prepared = read(ref,check) { in=>
    require(text(in)=="simedape.prepared.v1","Unsupported processed checkpoint")
    val count=in.readInt();require(count==data.series.size && count==ref.field("series").int(),"Processed series count mismatch")
    val means=new Array[Double](count);val stds=new Array[Double](count)
    val buffer=ByteBuffer.allocate(65536).order(ByteOrder.BIG_ENDIAN)
    val values=Array.tabulate(count) { i=>
      tick(i,count,check,progress)
      means(i)=in.readDouble();stds(i)=in.readDouble();doubles(in,ref.field("max_length").int(),buffer)
    }
    tick(count,count,check,progress);Prepared(data,values,means,stds)
  }

private[parity] object ProcessedCheckpoints:
  def safeConfig(config: JsObject): JsObject =
    val ch=config.field("clickhouse",Json.empty).asJsObject
    JsObject(config.fields+("clickhouse"->JsObject(ch.fields-"password")))
  def hex(bytes: Array[Byte]): String = bytes.map(b=>f"${b & 255}%02x").mkString
  private def canonical(value: JsValue): String = value match
    case JsObject(fields)=>fields.toVector.sortBy(_._1).map((k,v)=>JsString(k).compactPrint+":"+canonical(v)).mkString("{",",","}")
    case JsArray(values)=>values.map(canonical).mkString("[",",","]")
    case other=>other.compactPrint
  def fingerprint(config: RunConfig): String =
    val fields=Set("data_source","scenario_dir","street_info_file","street_info_source","csv_sep","transport_modes","intervals","clickhouse")
    val normalized=safeConfig(Configuration.normalize(config.json))
    val intervals=normalized.field("intervals").asJsObject
    val compatible=if config.window.observationMode=="events" then JsObject(intervals.fields-"observation_mode") else intervals
    val data=JsObject((normalized.fields+("intervals"->compatible)).filter((key,_)=>fields(key)))
    hex(MessageDigest.getInstance("SHA-256").digest(canonical(data).getBytes(java.nio.charset.StandardCharsets.UTF_8)))
