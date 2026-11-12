package org.interscity.htc.parity

import java.io.IOException
import java.nio.file.{Files,Path}
import scala.util.Try
import spray.json.*
import Json.*

/** Inspect the destination filesystem; the allocation probe also checks current writability. */
private[parity] object Storage:
  val defaultMinimum: Long = 1073741824L
  def minimum: Long = sys.env.get("SIMEDAPE_MIN_FREE_DISK_BYTES").flatMap(_.toLongOption).filter(_>=0).getOrElse(defaultMinimum)

  def space(path: Path): JsObject =
    val target=path.toAbsolutePath.normalize()
    val existing=Iterator.iterate(target)(_.getParent).takeWhile(_!=null).find(Files.exists(_))
      .getOrElse(throw IOException(s"No existing ancestor for $target"))
    val store=Files.getFileStore(existing)
    obj("path"->JsString(target.toString),"filesystem"->JsString(store.name()),"type"->JsString(store.`type`()),
      "total_bytes"->JsNumber(store.getTotalSpace),"usable_bytes"->JsNumber(store.getUsableSpace),
      "unallocated_bytes"->JsNumber(store.getUnallocatedSpace),"read_only"->JsBoolean(store.isReadOnly),
      "minimum_free_bytes"->JsNumber(minimum),"below_minimum"->JsBoolean(store.getUsableSpace<minimum))

  def summary(path: Path): String = Try {
    val s=space(path)
    s"filesystem=${s.field("filesystem").text()}; usable=${s.field("usable_bytes").number().toLong} bytes; total=${s.field("total_bytes").number().toLong} bytes"
  }.getOrElse("filesystem space unavailable")

  def writing[A](path: Path,operation: String)(write: =>A): A =
    try write
    catch case error: IOException=>
      throw IOException(s"$operation failed at ${path.toAbsolutePath.normalize()} (${summary(path)}): ${error.getMessage}. Check free bytes, inodes and filesystem quotas on this destination.",error)

  def preflight(output: Path,minBytes: Long=minimum,inspect: Path=>JsObject=space): JsObject =
    require(minBytes>=0,"Minimum free disk bytes cannot be negative")
    writing(output,"Output storage preflight") {
      Files.createDirectories(output)
      val s=inspect(output)
      require(s.field("usable_bytes")!=JsNull,"Storage probe returned no usable-space reading")
      if s.field("read_only").bool() || s.field("usable_bytes").number()<minBytes then
        throw IOException(s"Insufficient writable space: usable=${s.field("usable_bytes").number().toLong} bytes; required free reserve=$minBytes bytes. Free space or move SimEDaPE data to a larger filesystem before retrying. SIMEDAPE_MIN_FREE_DISK_BYTES controls this reserve; it is not a prediction of model size.")
      // An allocation probe also catches an already exhausted inode pool or quota.
      val probe=Files.createTempFile(output,".storage-probe-",".tmp")
      try Files.write(probe,Array[Byte](0))
      finally Files.deleteIfExists(probe)
      s
    }
