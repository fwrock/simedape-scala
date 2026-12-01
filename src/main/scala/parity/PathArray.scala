package org.interscity.htc.parity

import java.io.{EOFException,InputStream}
import java.nio.{ByteBuffer,ByteOrder}
import java.nio.channels.FileChannel
import java.nio.file.{Files,Path,StandardOpenOption}
import scala.util.Using

/** DTW arrays use Long element positions. Large ZIP members spill to disk rather
 * than becoming a single JVM byte array; each open field has a bounded read window.
 */
private[parity] trait PathArray extends AutoCloseable:
  def size: Long
  def integer(index: Long): Long
  def number(index: Long): Double

private[parity] object PathArray:
  private final class Memory(data: Npy.ArrayData) extends PathArray:
    def size: Long = data.size.toLong
    private def position(index: Long): Int =
      require(index>=0 && index<size,"Path array index out of bounds");index.toInt
    def integer(index: Long): Long = data.integer(position(index))
    def number(index: Long): Double = data.number(position(index))
    def close(): Unit = ()

  private[parity] final class Disk(val file: Path,val header: Npy.Header,deleteOnClose: Boolean=true) extends PathArray:
    require(header.shape.size==1 && header.dtype.matches("[<>=|](f[48]|[iu][1248]|b1)"),"Expected a numeric path array")
    private val width=header.dtype.drop(2).toInt
    private val channel=FileChannel.open(file,StandardOpenOption.READ)
    private val buffer=ByteBuffer.allocate(65536).order(if header.dtype.startsWith(">") then ByteOrder.BIG_ENDIAN else ByteOrder.LITTLE_ENDIAN)
    private var base = -1L
    private var closed=false
    def size: Long = header.elements
    private def position(index: Long): Int =
      require(!closed,"Path array is closed")
      require(index>=0 && index<size,"Path array index out of bounds")
      val offset=Math.multiplyExact(index,width.toLong)
      if base<0 || offset<base || offset+width>base+buffer.limit() then
        base=offset/buffer.capacity()*buffer.capacity()
        buffer.clear();buffer.limit(math.min(buffer.capacity().toLong,header.bytes-base).toInt)
        var read=0L
        while buffer.hasRemaining do
          val n=BlockingIo() {channel.read(buffer,base+read)}
          if n<0 then throw EOFException("Truncated disk-backed path array")
          read+=n
        buffer.flip()
      (offset-base).toInt
    def integer(index: Long): Long = synchronized {
      val pos=position(index)
      (header.dtype.charAt(1),width) match
        case ('i',8)=>buffer.getLong(pos)
        case ('i',4)=>buffer.getInt(pos).toLong
        case ('i',2)=>buffer.getShort(pos).toLong
        case ('i',1)=>buffer.get(pos).toLong
        case ('u',1) | ('b',1)=>(buffer.get(pos)&255).toLong
        case ('u',2)=>(buffer.getShort(pos)&65535).toLong
        case ('u',4)=>java.lang.Integer.toUnsignedLong(buffer.getInt(pos))
        case _=>throw IllegalArgumentException("Unsupported path integer dtype")
    }
    def number(index: Long): Double = synchronized {
      if header.dtype.charAt(1)=='f' then
        val pos=position(index)
        if width==8 then buffer.getDouble(pos) else buffer.getFloat(pos).toDouble
      else integer(index).toDouble
    }
    def close(): Unit = synchronized {
      if !closed then
        closed=true
        try channel.close()
        finally if deleteOnClose then Files.deleteIfExists(file)
    }

  def read(stream: InputStream,maxInMemoryBytes: Long,cache: Path,check: ()=>Unit=()=>(),progress: (Long,Long,Boolean)=>Unit=(_,_,_)=>()): PathArray =
    readPayload(stream,Npy.readHeader(stream),maxInMemoryBytes,cache,check,progress)

  private[parity] def readPayload(stream: InputStream,header: Npy.Header,maxInMemoryBytes: Long,cache: Path,
    check: ()=>Unit,progress: (Long,Long,Boolean)=>Unit,retainDisk: Boolean=false): PathArray =
    require(header.shape.size==1 && header.dtype.matches("[<>=|](f[48]|[iu][1248]|b1)"),"Expected a numeric path array")
    check()
    val spilled=header.bytes>maxInMemoryBytes || header.bytes>=Int.MaxValue || header.elements>Int.MaxValue
    progress(0L,header.bytes,spilled)
    def copy(out: java.io.OutputStream): Long =
      val buffer=new Array[Byte](1024*1024);var done=0L
      var n=stream.read(buffer)
      while n>=0 do
        check()
        if n>0 then {out.write(buffer,0,n);done+=n;progress(done,header.bytes,spilled)}
        n=stream.read(buffer)
      done
    if header.bytes<=maxInMemoryBytes && header.bytes<Int.MaxValue && header.elements<=Int.MaxValue then
      val data=new Array[Byte](header.bytes.toInt);var done=0
      while done<data.length do
        check()
        val n=stream.read(data,done,math.min(1024*1024,data.length-done))
        require(n>0,"Truncated NPY path member");done+=n;progress(done.toLong,header.bytes,false)
      new Memory(Npy.ArrayData(header.dtype,header.shape.map(_.toInt),data))
    else
      Files.createDirectories(cache)
      val file=Files.createTempFile(cache,".path-array-",".tmp")
      try
        val copied=DtwDiskSpace.writing(cache,header.bytes) {Storage.writing(file,"Cache large DTW array") {
          Using.resource(Files.newOutputStream(file))(copy)
        }}
        require(copied==header.bytes,"Truncated or oversized NPY path member")
        new Disk(file,header,deleteOnClose = !retainDisk)
      catch case scala.util.control.NonFatal(error)=>
        Files.deleteIfExists(file);throw error
