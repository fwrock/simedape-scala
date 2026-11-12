package org.interscity.htc.parity

import java.nio.file.{Files,Path}
import java.util.zip.ZipFile
import java.security.MessageDigest
import scala.util.Using
import spray.json.*
import org.interscity.htc.warping.DTWComputer

/** Compare cluster scheduling with batch scheduling, including identical persistent output. */
object DynamicWarpingBenchmark:
  def main(args: Array[String]): Unit = ActorRuntime.scoped { runtime=>
    val rows=Vector.tabulate(256)(i=>Series(i.toString,0,60,Array.tabulate(1024)(j=>math.sin(j*.03+i*.01)+.2*math.cos(j*.08+i*.03)),Vector.empty))
    val data=Sources.prepare(Dataset(rows,Map.empty,Map.empty,"dynamic-benchmark"),1024)
    val model=TrainedModel(Json.empty,rows.map(_.label),Clusters(Array.fill(rows.size)(0),Array(data.normalized(0)),Array(0)),data.means,data.stds,Map.empty,rows.map(_.vehicles))
    val root=Files.createTempDirectory("dynamic-warping-benchmark-")
    def legacy(folder: Path): Unit = StageActors.run(1,4) { (_,guard)=>
      ModelIO.writePaths(folder,0,rows.size,rows.indices.iterator.map(i=>{guard();DTWComputer.warpingPath(data.normalized(0),data.normalized(i))._1}))
      ()
    }
    def signature(folder: Path): String = Using.resource(new ZipFile(folder.resolve("cluster_0.wpz").toFile)) { zip=>
      val digest=MessageDigest.getInstance("SHA-256")
      ModelIO.pathKeys.foreach { key=>
        Using.resource(zip.getInputStream(zip.getEntry(s"$key.npy"))) { in=>
          val buffer=new Array[Byte](65536)
          var n=in.read(buffer)
          while n>=0 do
            digest.update(buffer,0,n);n=in.read(buffer)
        }
      }
      digest.digest().map(b=>f"${b & 255}%02x").mkString
    }
    try
      val cases=Vector("cluster-exact","batch-exact-1","batch-exact-4","batch-fastdtw-4")
      def run(name: String,folder: Path): Unit = name match
        case "cluster-exact"=>legacy(folder)
        case "batch-exact-1"=>Training.warping(model,data,folder,workers=1);()
        case "batch-exact-4"=>Training.warping(model,data,folder,workers=4);()
        case _=>Training.warping(model,data,folder,workers=4,algorithm="fastdtw");()
      cases.foreach(name=>run(name,root.resolve(s"warm-$name")))
      var expected=""
      val samples=(0 until 3).flatMap { round=>
        (if round%2==0 then cases else cases.reverse).map { name=>
          val folder=root.resolve(s"$round-$name")
          val start=System.nanoTime();run(name,folder);val seconds=(System.nanoTime()-start)/1e9
          val hash=signature(folder)
          if name=="cluster-exact" then expected=hash
          if !name.contains("fastdtw") && expected.nonEmpty then require(hash==expected,"Exact output changed")
          Json.obj("case"->JsString(name),"round"->JsNumber(round),"seconds"->Json.num(seconds),"path_sha256"->JsString(hash))
        }
      }.toVector
      val result=Json.obj("kind"->JsString("synthetic-single-cluster-compute-and-store"),"series"->JsNumber(rows.size),"length"->JsNumber(1024),
        "worker_budget"->JsNumber(runtime.budget),"dtw_memory_budget_bytes"->JsNumber(runtime.memoryBudgetBytes),
        "notes"->JsString("Shared warmed JVM; one warmup per case, three alternating measurements; includes raw spooling, ordered merge and compression. Not a city workload or accuracy evaluation."),
        "samples"->JsArray(samples),"median_seconds"->JsObject(cases.map(name=>name->Json.num(samples.filter(_.fields("case")==JsString(name)).map(_.fields("seconds").asInstanceOf[JsNumber].value.toDouble).sorted.apply(1))).toMap))
      Json.write(Path.of(args.headOption.getOrElse("output/dynamic-warping-benchmark.json")),result)
      println(result.prettyPrint)
    finally ModelIO.deletePathSpools(root)
  }
