package org.interscity.htc.parity

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.io.IOException
import java.nio.file.{Files,Path}
import spray.json.*
import Json.*
import scala.jdk.CollectionConverters.*
import scala.util.Using

class StorageSpec extends AnyFlatSpec with Matchers:
  private def temporary(test: Path=>Unit): Unit =
    val root=Files.createTempDirectory("storage-spec-")
    try test(root)
    finally Using.resource(Files.walk(root))(_.iterator().asScala.toVector.reverse.foreach(Files.delete(_)))

  "Storage preflight" should "reject insufficient usable space before numerical work" in temporary { root=>
    val error=intercept[IOException] {
      Storage.preflight(root,1024,_=>obj("usable_bytes"->JsNumber(100),"read_only"->JsBoolean(false)))
    }
    error.getMessage should include(root.toString)
    error.getMessage should include("required free reserve=1024")
    error.getMessage should include("inodes")
    error.getCause should not be null
  }

  it should "inspect the actual destination and leave no allocation probe behind" in temporary { root=>
    val output=root.resolve("new-output")
    val result=Storage.preflight(output,0)
    result.field("path").text() shouldBe output.toString
    result.field("usable_bytes").number() should be >= 0d
    Using.resource(Files.list(output))(_.count()) shouldBe 0
  }

  "Storage errors" should "identify the write destination and preserve the original cause" in temporary { root=>
    val destination=root.resolve("model.simedape")
    val cause=IOException("No space left on device")
    val failure=intercept[IOException] {Storage.writing(destination,"Write portable model")(throw cause)}
    failure.getCause shouldBe cause
    failure.getMessage should include(destination.toString)
    failure.getMessage should include("Write portable model")
    failure.getMessage should include("No space left on device")
  }
