package org.interscity.htc.parity

import java.nio.file.Path
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import spray.json.*
import Json.*

/** Opt-in real-server benchmark; never runs as an automated performance assertion. */
object ClickHouseReadBenchmark:
  def main(args: Array[String]): Unit =
    require(args.length>=1 && args.length<=3,"Usage: ClickHouseReadBenchmark pipeline.yml [repetitions=3] [output.json]")
    val document=Configuration.load(Path.of(args(0)))
    val base=Configuration.normalize(document.field("config",document).asJsObject)
    require(RunConfig(base).source=="clickhouse","Benchmark requires data_source=clickhouse")
    val repetitions=if args.length>1 then args(1).toInt else 3
    require(repetitions>0,"repetitions must be positive")
    val results=scala.collection.mutable.ArrayBuffer.empty[ClickHouseReadStats]
    var reference: Option[String]=None
    def run(format: String,measured: Boolean): Unit =
      val config=RunConfig(JsObject(base.fields+("clickhouse"->JsObject(base.field("clickhouse").asJsObject.fields+("read_format"->JsString(format))))))
      var stats: Option[ClickHouseReadStats]=None
      val data=Sources.load(config,onRead=s=>stats=Some(s))
      val digest=MessageDigest.getInstance("SHA-256")
      def text(s: String): Unit =
        val bytes=s.getBytes(UTF_8)
        digest.update(java.nio.ByteBuffer.allocate(4).putInt(bytes.length).array());digest.update(bytes)
      data.series.foreach { s=>
        text(s.label);s.values.foreach(v=>text(java.lang.Double.toHexString(v)))
        text(s.vehicles.size.toString);s.vehicles.foreach(text)
      }
      data.streetVehicles.toVector.sortBy(_._1).foreach { (link,windows)=>
        text(link);text(windows.size.toString)
        windows.foreach { vehicles=>text(vehicles.size.toString);vehicles.foreach(text) }
      }
      data.roads.toVector.sortBy(_._1).foreach((id,r)=>{text(id);text(r.json.compactPrint)})
      val hash=digest.digest().map(b=>f"${b & 255}%02x").mkString
      reference.foreach(expected=>require(hash==expected,s"Dataset mismatch for $format"));reference=Some(hash)
      val measurement=stats.get
      println(obj("warmup"->JsBoolean(!measured),"measurement"->measurement.json,"dataset_sha256"->JsString(hash)).compactPrint)
      if measured then results+=measurement
    run("json",false);run("rowbinary",false)
    for i<-0 until repetitions do
      (if i%2==0 then Vector("json","rowbinary") else Vector("rowbinary","json")).foreach(run(_,true))
    def median(format: String): Double =
      val times=results.filter(_.format==format).map(_.totalSeconds).sorted
      (times((times.size-1)/2)+times(times.size/2))/2
    val report=obj("dataset_sha256"->JsString(reference.get),"measurements"->JsArray(results.toVector.map(_.json)),
      "median_json_seconds"->num(median("json")),"median_rowbinary_seconds"->num(median("rowbinary")),
      "median_speedup"->num(median("json")/median("rowbinary")))
    if args.length>2 then Json.write(Path.of(args(2)),report)
    println(report.prettyPrint)
