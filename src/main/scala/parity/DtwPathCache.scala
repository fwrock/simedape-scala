package org.interscity.htc.parity

import java.io.InputStream
import java.nio.file.{Files,Path}
import scala.collection.mutable
import scala.util.Using
import spray.json.*
import Json.*

/** Per-estimation ownership, with JVM-wide budgets shared by concurrent jobs.
  * Retain admitted entries instead of cycling an oversized model through an LRU on every interpolation.
  */
final class DtwPathCache(base: Path,diskLimit: Long=DtwPathCache.diskLimit,memoryLimit: Long=DtwPathCache.memoryLimit) extends AutoCloseable:
  require(diskLimit>=0 && memoryLimit>=0,"Negative DTW cache limit")
  private case class Entry(header: Npy.Header,memory: Option[PathArray],file: Option[Path],modified: java.nio.file.attribute.FileTime,var readers: Int=0)
  private val entries=mutable.Map.empty[String,Entry]
  private var folder: Option[Path]=None
  private var disk=0L;private var memory=0L;private var hits=0L;private var misses=0L;private var reused=0L;private var decoded=0L
  private var closed=false
  private var transientReaders=0
  private def removeDirectory(): Unit =
    if closed && entries.isEmpty && transientReaders==0 then folder.foreach(p=>{Files.deleteIfExists(p);folder=None})
  private def directory: Path = folder.getOrElse {
    Files.createDirectories(base)
    val path=Files.createTempDirectory(base,".dtw-cache-");folder=Some(path);path
  }
  def stats: JsObject = synchronized {obj("hits"->JsNumber(hits),"misses"->JsNumber(misses),"reused_payload_bytes"->JsNumber(reused),
    "decoded_payload_bytes"->JsNumber(decoded),"disk_limit_bytes"->JsNumber(diskLimit),"memory_limit_bytes"->JsNumber(memoryLimit),"disk_bytes"->JsNumber(disk),"memory_bytes"->JsNumber(memory),"closed"->JsBoolean(closed))}
  private def dispose(key: String,e: Entry): Unit =
    e.file.foreach(Files.deleteIfExists(_))
    entries.remove(key)
    if e.memory.nonEmpty then {memory-=e.header.bytes;DtwPathCache.memoryBudget.release(e.header.bytes)}
    else {disk-=e.header.bytes;DtwPathCache.diskBudget.release(e.header.bytes)}
    removeDirectory()
  private def lease(key: String,e: Entry): PathArray =
    val array=e.memory.getOrElse(new PathArray.Disk(e.file.get,e.header,deleteOnClose=false))
    e.readers+=1
    new PathArray:
      private var released=false
      def size: Long=array.size
      def integer(index: Long): Long=array.integer(index)
      def number(index: Long): Double=array.number(index)
      def close(): Unit=BlockingIo() {DtwPathCache.this.synchronized {
        if !released then
          released=true
          if e.memory.isEmpty then array.close()
          e.readers-=1
          if closed && e.readers==0 then dispose(key,e)
      }}
  private def transientLease(array: PathArray): PathArray =
    transientReaders+=1
    new PathArray:
      private var released=false
      def size: Long=array.size
      def integer(index: Long): Long=array.integer(index)
      def number(index: Long): Double=array.number(index)
      def close(): Unit=BlockingIo() {DtwPathCache.this.synchronized {
        if !released then
          array.close();released=true;transientReaders-=1;removeDirectory()
      }}
  private[parity] def read(key: String,open: ()=>InputStream,threshold: Long,check: ()=>Unit,
    progress: (Long,Long,Boolean)=>Unit,hit: Long=>Unit): PathArray = BlockingIo(check) {synchronized {
    require(!closed,"DTW cache is closed");check()
    entries.get(key).foreach { e=>
      val valid=e.file.forall(p=>Files.isRegularFile(p) && Files.size(p)==e.header.bytes && Files.getLastModifiedTime(p)==e.modified)
      if !valid then
        require(e.readers==0,"DTW cache file changed while leased")
        dispose(key,e)
    }
    entries.get(key) match
      case Some(e)=>hits+=1;reused+=e.header.bytes;hit(e.header.bytes);lease(key,e)
      case None=>
        misses+=1
        Using.resource(open()) { in=>
          val header=Npy.readHeader(in)
          val keepMemory=header.bytes<=threshold && header.bytes<Int.MaxValue && header.elements<=Int.MaxValue &&
            header.bytes<=memoryLimit-memory && DtwPathCache.memoryBudget.reserve(header.bytes)
          val keepDisk= !keepMemory && header.bytes<=diskLimit-disk && DtwPathCache.diskBudget.reserve(header.bytes)
          var committed=false
          var created: Option[PathArray]=None
          try
            val array=PathArray.readPayload(in,header,if keepMemory then threshold else 0,
              directory,check,progress,retainDisk=keepDisk)
            created=Some(array)
            decoded+=header.bytes
            if keepMemory || keepDisk then
              val file=if keepDisk then Some(array.asInstanceOf[PathArray.Disk].file) else None
              if keepDisk then array.close()
              val e=Entry(header,if keepMemory then Some(array) else None,file,file.map(Files.getLastModifiedTime(_)).getOrElse(java.nio.file.attribute.FileTime.fromMillis(0L)))
              entries(key)=e
              if keepMemory then memory+=header.bytes else disk+=header.bytes
              committed=true;lease(key,e)
            else transientLease(array)
          finally
            if !committed then
              if keepMemory || keepDisk then created.foreach { array=>
                array.close()
                array match
                  case disk: PathArray.Disk=>Files.deleteIfExists(disk.file)
                  case _=>()
              }
              if keepMemory then DtwPathCache.memoryBudget.release(header.bytes)
              if keepDisk then DtwPathCache.diskBudget.release(header.bytes)
        }
  }}
  def close(): Unit = BlockingIo() {synchronized {
    closed=true
    entries.toVector.foreach { (key,e)=>if e.readers==0 then dispose(key,e) }
    removeDirectory()
  }}

private[parity] object DtwPathCache:
  private def megabytes(name: String,default: Long): Long =
    val value=sys.env.get(name).fold(default)(_.toLong)
    require(value>=0 && value<=Long.MaxValue/1048576,s"$name must be a nonnegative MiB count")
    value*1048576
  val diskLimit=megabytes("SIMEDAPE_DTW_CACHE_DISK_MB",131072)
  val memoryLimit=megabytes("SIMEDAPE_DTW_CACHE_MEMORY_MB",128)
  private[parity] final class Budget(val limit: Long):
    private var used=0L
    def reserve(bytes: Long): Boolean = synchronized {
      if bytes>limit-used then false else {used+=bytes;true}
    }
    def release(bytes: Long): Unit=synchronized {used-=bytes;require(used>=0,"Invalid DTW cache reservation")}
    def reserved: Long=synchronized {used}
  val diskBudget=new Budget(diskLimit)
  val memoryBudget=new Budget(memoryLimit)

/** Reserve not-yet-written bytes against free space across concurrent extractions. */
private[parity] object DtwDiskSpace:
  private val pending=mutable.Map.empty[String,Long]
  def writing[A](path: Path,bytes: Long)(body: =>A): A =
    val store=Files.getFileStore(path)
    val key=store.name()+"/"+store.`type`()
    synchronized {
      val held=pending.getOrElse(key,0L)
      require(bytes<=math.max(0L,store.getUsableSpace-held-Storage.minimum),
        s"DTW spill needs $bytes bytes beyond the free-space reserve; free space or reduce concurrent estimations")
      pending(key)=Math.addExact(held,bytes)
    }
    try body finally synchronized {
      val rest=pending(key)-bytes
      if rest==0 then pending.remove(key) else pending(key)=rest
    }
