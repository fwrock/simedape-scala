package org.interscity.htc.parity

import java.io.ByteArrayInputStream
import java.nio.{ByteBuffer,ByteOrder}
import java.nio.channels.FileChannel
import java.nio.file.{Files,Path,StandardOpenOption}
import org.interscity.htc.data.Models.WarpingStep
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import scala.util.Using
import scala.jdk.CollectionConverters.*

class LargePathStorageSpec extends AnyFlatSpec with Matchers:
  private def temporary(test: Path=>Unit): Unit =
    val root=Files.createTempDirectory("large-path-storage-")
    try test(root)
    finally ModelIO.deletePathSpools(root)

  "64-bit path storage" should "preserve NPY dimensions beyond the signed 32-bit limit" in {
    val size=Int.MaxValue.toLong+123
    val header=Npy.readHeader(new ByteArrayInputStream(Npy.header64("<f8",Seq(size))))
    header.shape shouldBe Vector(size)
    header.bytes shouldBe size*8
  }

  it should "read path steps beyond 2^31 through sparse disk arrays without allocating their logical size" in temporary { root=>
    val start=Int.MaxValue.toLong+5;val end=start+2
    def disk(name: String,dtype: String,entries: Seq[(Long,Long)],size: Long): PathArray =
      val width=dtype.drop(2).toInt
      val file=root.resolve(name)
      Using.resource(FileChannel.open(file,StandardOpenOption.CREATE,StandardOpenOption.WRITE)) { out=>
        // Extending a sparse file writes a single byte, not the intervening billions of elements.
        out.write(ByteBuffer.wrap(Array[Byte](0)),size*width-1)
        entries.foreach { (position,value)=>
          val bytes=ByteBuffer.allocate(width).order(ByteOrder.LITTLE_ENDIAN)
          if width==8 then bytes.putLong(value) else if width==4 then bytes.putInt(value.toInt) else bytes.put(value.toByte)
          bytes.flip();out.write(bytes,position*width)
        }
      }
      new PathArray.Disk(file,Npy.Header(dtype,Vector(size),size*width))
    val arrays=Map(
      "offsets"->disk("offsets","<i8",Seq(0L->0L,1L->start,2L->end),3),
      "i0"->disk("i0","<i4",Seq(1L->0L),2),"j0"->disk("j0","<i4",Seq(1L->0L),2),
      "di"->disk("di","|u1",Seq((start+1)->1L),end),"dj"->disk("dj","|u1",Seq((start+1)->1L),end),
      "d"->disk("d","<f8",Seq(start->java.lang.Double.doubleToLongBits(1.0),(start+1)->java.lang.Double.doubleToLongBits(math.sqrt(2))),end),
      "fun"->disk("fun","|u1",Seq.empty,end))
    Using.resource(new ClusterPaths(arrays)) { paths=>
      paths.stepCount shouldBe end
      paths.path(1).map(s=>(s.i,s.j)) shouldBe List((0,0),(1,1))
      paths.translate(1,Array(0.0,0.0)).foreach(_ shouldBe 1.0 +- 1e-12)
      paths.finalCosts.last shouldBe math.sqrt(2)
    }
    Using.resource(Files.list(root))(_.count()) shouldBe 0L
  }

  it should "spill oversized archive fields, retain random access and remove caches on close" in temporary { root=>
    val expected=List(WarpingStep(0,0,.5,false),WarpingStep(1,1,1.0,true))
    ModelIO.writePaths(root,0,3,Iterator.fill(3)(expected))
    Using.resource(ModelIO.paths(root,0,maxInMemoryBytes=0)) { paths=>
      paths.size shouldBe 3
      paths.path(2) shouldBe expected
      paths.path(0) shouldBe expected
      paths.finalCosts shouldBe Vector(1.0,1.0,1.0)
      Using.resource(Files.list(root))(_.iterator().asScala.exists(_.getFileName.toString.startsWith(".path-array-"))) shouldBe true
    }
    Using.resource(Files.list(root))(_.iterator().asScala.exists(_.getFileName.toString.startsWith(".path-array-"))) shouldBe false
  }

  it should "remove earlier cache fields when a later member is missing" in temporary { root=>
    ModelIO.writePaths(root,0,1,Iterator(List(WarpingStep(0,0,0.0,false))))
    intercept[IllegalArgumentException] {
      ModelIO.paths(root,0,Vector("offsets","nonexistent"),maxInMemoryBytes=0)
    }
    Using.resource(Files.list(root))(_.iterator().asScala.exists(_.getFileName.toString.startsWith(".path-array-"))) shouldBe false
  }
