package org.interscity.htc.parity

import java.lang.management.ManagementFactory
import java.nio.file.{Files,Path}
import java.util.concurrent.{Executors,TimeUnit}
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters.*
import scala.util.Using
import spray.json.*

/** Opt-in bounded synthetic benchmark, separate from correctness tests. */
object ActorWarpingBenchmark:
  def main(args: Array[String]): Unit =
    val rows=Vector.tabulate(1200) { i=>
      Series(i.toString,0,60,Array.tabulate(256)(j=>math.sin(j*0.07+i%8)+0.2*math.cos(j*0.13+i*0.01)),Vector.empty)
    }
    val data=Sources.prepare(Dataset(rows,Map.empty,Map.empty,"actor-benchmark"),256)
    val clusters=Clusters(Array.tabulate(rows.size)(_%8),Array.tabulate(8)(data.normalized(_)),Array.tabulate(8)(identity))
    val model=TrainedModel(Json.empty,rows.map(_.label),clusters,data.means,data.stds,Map.empty,rows.map(_.vehicles))
    val root=Files.createTempDirectory("actor-warping-benchmark-")
    val memory=ManagementFactory.getMemoryMXBean
    try
      Training.warping(model,data,root.resolve("warmup"),1)
      val results=Vector(1,4).map { workers=>
        val peak=new AtomicLong(memory.getHeapMemoryUsage.getUsed)
        val sampler=Executors.newSingleThreadScheduledExecutor()
        sampler.scheduleAtFixedRate(new Runnable {
          def run(): Unit = {peak.accumulateAndGet(memory.getHeapMemoryUsage.getUsed,(a,b)=>math.max(a,b));()}
        },0,5,TimeUnit.MILLISECONDS)
        val started=System.nanoTime()
        try Training.warping(model,data,root.resolve(s"workers-$workers"),workers)
        finally {sampler.shutdownNow();sampler.awaitTermination(5,TimeUnit.SECONDS)}
        Json.obj("workers"->JsNumber(workers),"seconds"->Json.num((System.nanoTime()-started)/1e9),"sampled_jvm_heap_peak_bytes"->JsNumber(peak.get()))
      }
      val result=Json.obj("kind"->JsString("synthetic-smoke-not-city-benchmark"),"series"->JsNumber(rows.size),"length"->JsNumber(256),"clusters"->JsNumber(8),
        "notes"->JsString("One warmed run per worker count, includes actor startup and disk output; heap sampled every 5 ms in the same JVM, not isolated RSS."),"results"->JsArray(results))
      val destination=Path.of(args.headOption.getOrElse("output/actor-warping-benchmark.json"))
      Files.createDirectories(destination.toAbsolutePath.getParent)
      Json.write(destination,result)
      println(result.prettyPrint)
    finally Using.resource(Files.walk(root))(_.iterator().asScala.toVector.reverse.foreach(Files.delete(_)))
