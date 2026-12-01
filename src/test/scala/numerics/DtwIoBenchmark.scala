package org.interscity.htc.parity

import java.nio.file.{Files,Path}
import java.lang.management.ManagementFactory
import scala.util.Using
import spray.json.*
import Json.*
import org.interscity.htc.data.Models.WarpingStep

/** Local synthetic benchmark: payload/allocated bytes, not process peak RSS or a Beluga ETA. */
object DtwIoBenchmark:
  def main(args: Array[String]): Unit =
    val destination=Path.of(args.headOption.getOrElse("target/dtw-io-benchmark.json"))
    val root=Files.createTempDirectory("dtw-io-benchmark-")
    try
      val random=new java.util.Random(519)
      val series=Array.fill(500,4018)(random.nextDouble()*20)
      val road=Road("x",100,1000,12.5)
      val bean=ManagementFactory.getThreadMXBean match
        case b: com.sun.management.ThreadMXBean if b.isThreadAllocatedMemorySupported=>b.setThreadAllocatedMemoryEnabled(true);Some(b)
        case _=>None
      def measure(name: String,iteration: Int)(body: =>Double): JsObject =
        val allocated=bean.map(_.getThreadAllocatedBytes(Thread.currentThread().getId))
        val start=System.nanoTime();val checksum=body;val elapsed=(System.nanoTime()-start)/1e9
        val bytes=allocated.zip(bean).headOption.map((before,b)=>b.getThreadAllocatedBytes(Thread.currentThread().getId)-before)
        obj("name"->JsString(name),"iteration"->JsNumber(iteration),"seconds"->num(elapsed),"thread_allocated_bytes"->bytes.map(JsNumber(_)).getOrElse(JsNull),"checksum"->num(checksum))
      val metrics=(for iteration<-0 to 3;name<-Vector("legacy_metrics","primitive_metrics") yield
        measure(name,iteration) {
          series.iterator.map(row=>(if name=="legacy_metrics" then LegacyMetricReference.calculate(row,road) else Metrics.calculate(row,road))("average_vehicles")).sum
        }).toVector
      val count=10000;val length=256
      val archive=ModelIO.writePaths(root.resolve("paths"),0,count,(0 until count).iterator.map { _=>
        var cost=0.0
        (0 until length).map { i=>cost+=random.nextDouble();WarpingStep(i,i,math.sqrt(cost),false) }.toList
      },"float64")
      var coldBytes=0L
      val cold=measure("uncached_seven_groups",0) {
        (0 until 7).iterator.map { _=>
          Using.resource(ModelIO.paths(archive.getParent,0,maxInMemoryBytes=0,progress=(_,done,total,_)=>if done==total then coldBytes+=done))(_.path(0).last.cost)
        }.sum
      }
      val cache=new DtwPathCache(root.resolve("cache"),diskLimit=256L*1024*1024,memoryLimit=0)
      var cachedBytes=0L
      val warm=measure("cached_seven_groups",0) {try
        (0 until 7).iterator.map { _=>
          Using.resource(ModelIO.paths(archive.getParent,0,maxInMemoryBytes=0,pathCache=Some(cache),progress=(_,done,total,_)=>if done==total then cachedBytes+=done))(_.path(0).last.cost)
        }.sum
      finally cache.close()}
      val result=obj("kind"->JsString("synthetic-dtw-io"),"seed"->JsNumber(519),"metrics_series"->JsNumber(500),"metrics_length"->JsNumber(4018),
        "metrics_samples"->JsArray(metrics),"paths"->obj("count"->JsNumber(count),"length"->JsNumber(length),"groups"->JsNumber(7),
          "uncached"->cold,"cached"->warm,"uncached_decoded_bytes"->JsNumber(coldBytes),"cached_decoded_bytes"->JsNumber(cachedBytes),"cache"->cache.stats),
        "notes"->JsString("Metrics iteration 0 is warm-up. Calling-thread allocation is not retained heap or peak RSS. Path timings use local filesystem and warm OS caches; no urban workload or guaranteed speedup. Cold path loading runs before the reusable cache trial."))
      Json.write(destination,result);println(result.prettyPrint)
    finally ModelIO.deletePathSpools(root)
