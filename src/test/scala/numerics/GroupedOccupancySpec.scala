package org.interscity.htc.parity

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import spray.json.*
import Json.*
import java.io.ByteArrayInputStream
import java.net.{InetSocketAddress,URLDecoder}
import java.nio.file.Files
import com.sun.net.httpserver.HttpServer

class GroupedOccupancySpec extends AnyFlatSpec with Matchers:
  private def event(t: Double,n: Int,kind: String,id: String="v")=FlowEvent("1",t,id,n,kind)
  private val events=Vector(event(0,1,"enter","a"),event(5,2,"enter","b"))++
    (3 to 7).map(n=>event(25,n,"enter",s"v$n"))++
    Vector(event(42,6,"leave"),event(42,5,"leave"),event(42,4,"leave"),event(50,5,"enter"))
  private val w=Window(0,60,60,0,"grouped")
  private def data(rows: Vector[FlowEvent],window: Window=w)=Sources.fromEvents(rows.iterator,window,Map("1"->Road("1",100,10,10)))

  "Grouped occupancy" should "emit final counts once per timestamp independent of simultaneous row order and keep vehicles" in {
    val shuffled=events.groupBy(_.tick).toVector.sortBy(_._1).flatMap(_._2.reverse)
    val result=data(shuffled)
    result.series.head.values.toVector shouldBe Vector(1d,2d,7d,4d,5d)
    result.series.head.vehicles.toSet shouldBe events.map(_.vehicle).toSet
    data(events,Window(0,60,60)).series.head.values.length shouldBe events.size-1 // legacy boundaries unchanged
    data(shuffled).series.head.values.toVector shouldBe data(events).series.head.values.toVector
  }
  it should "carry history into a later start and place boundary events in the following window" in {
    val rows=Vector(event(0,1,"enter"),event(10,2,"enter"),event(20,3,"enter"),event(25,2,"leave"),event(30,3,"enter"),event(35,2,"leave"),event(40,1,"leave"))
    val result=data(rows,Window(20,40,10,0,"grouped"))
    result.series.map(_.values.toVector) shouldBe Vector(Vector(3d,2d),Vector(3d,2d))
    result.series.map(_.left) shouldBe Vector(20L,30L)
  }
  it should "accept mixed simultaneous arrivals and departures and zero-net changes" in {
    val rows=Vector(event(0,1,"enter"),event(5,1,"leave"),event(5,2,"enter"),event(10,2,"enter"))
    data(rows).series.head.values.toVector shouldBe Vector(1d,1d,2d)
  }
  it should "reject missing event types, invalid transitions, disconnected histories and unknown modes" in {
    intercept[IllegalArgumentException] {data(Vector(FlowEvent("1",0,"a",1)))}
    intercept[IllegalArgumentException] {data(Vector(event(0,2,"enter")))}
    intercept[IllegalArgumentException] {data(Vector(event(0,1,"enter"),event(5,4,"enter"),event(5,3,"leave")))}
    intercept[IllegalArgumentException] {data(Vector(event(0,0,"leave")))}
    intercept[IllegalArgumentException] {data(Vector(event(0,1,"enter"),event(0,1,"enter")))}
    intercept[IllegalArgumentException] {Window(observationMode="sum")}
  }
  it should "integrate grouped final states when regular sampling is explicitly enabled" in {
    val rows=Vector(event(0,1,"enter"),event(5,2,"enter"),event(5,3,"enter"),event(10,2,"leave"))
    data(rows,Window(0,20,20,5,"grouped")).series.head.values.toVector shouldBe Vector(1d,3d,2d,2d)
  }
  it should "keep legacy checkpoint fingerprints compatible but invalidate caches when representation changes" in {
    val original=RunConfig(Configuration.normalize(obj("intervals"->obj("interval_size"->JsNumber(60)))))
    def mode(name: String)=RunConfig(JsObject(original.json.fields+("intervals"->JsObject(original.json.field("intervals").asJsObject.fields+("observation_mode"->JsString(name))))))
    ProcessedCheckpoints.fingerprint(original) shouldBe ProcessedCheckpoints.fingerprint(mode("events"))
    ProcessedCheckpoints.fingerprint(original) should not be ProcessedCheckpoints.fingerprint(mode("grouped"))
  }
  it should "read full ClickHouse history with event types in both JSON and RowBinary formats" in {
    val server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0)
    var queries=Vector.empty[String]
    server.createContext("/",exchange=>{
      val query=URLDecoder.decode(exchange.getRequestURI.getRawQuery,"UTF-8");queries :+= query
      val bytes=if query.contains("FORMAT RowBinary") then BinaryFlowFixture.encode(events,true) else events.map(e=>obj("link_id"->JsString(e.link),"tick"->num(e.tick),"vehicle_id"->JsString(e.vehicle),"vehicle_count_on_link"->num(e.count),"event_type"->JsString(e.eventType)).compactPrint).mkString("\n").getBytes("UTF-8")
      exchange.sendResponseHeaders(200,bytes.length);exchange.getResponseBody.write(bytes);exchange.close()
    });server.start()
    try
      for format<-Vector("json","rowbinary") do
        val cfg=RunConfig(obj("data_source"->JsString("clickhouse"),"intervals"->Window(25,60,35,0,"grouped").json,
          "clickhouse"->obj("host"->JsString("127.0.0.1"),"port"->JsNumber(server.getAddress.getPort),"simulation_id"->JsString("baseline"),"read_format"->JsString(format))))
        Sources.load(cfg).series.head.values.toVector shouldBe Vector(7d,4d,5d)
        queries.last should include("param_start_time=0")
        queries.last should include("event_type")
      ClickHouseFlowReader.binary(new ByteArrayInputStream(BinaryFlowFixture.encode(events,true)),true).toVector shouldBe events
    finally server.stop(0)
  }
  it should "support explicit CSV event types and reject legacy CSV when grouped mode is requested" in {
    val folder=Files.createTempDirectory("grouped-csv-");val file=folder.resolve("1.csv")
    try
      Files.writeString(file,"time;vehicle;count;event_type\n"+events.map(e=>s"${e.tick};${e.vehicle};${e.count};${e.eventType}").mkString("\n"))
      val cfg=RunConfig(obj("scenario_dir"->JsString(folder.toString),"intervals"->w.json))
      Sources.load(cfg).series.head.values.toVector shouldBe Vector(1d,2d,7d,4d,5d)
      Files.writeString(file,"time;vehicle;count\n1;a;1\n2;b;2\n")
      intercept[IllegalArgumentException] {Sources.load(cfg)}
    finally {Files.delete(file);Files.delete(folder)}
  }
  it should "persist the representation and reject loading a model with a different input mode" in {
    val folder=Files.createTempDirectory("grouped-model-")
    try
      val cfg=RunConfig(Configuration.normalize(obj("intervals"->w.json)))
      val fitted=TrainedModel(cfg.json,Vector("1-0-60"),Clusters(Array(0),Array(Array(-1d,1d)),Array(0)),
        Array(1d),Array(1d),Map("1"->Road("1",100,10,10)),Vector(Vector("v")))
      ModelIO.write(folder.resolve("model.simedape"),fitted)
      new Pipeline(cfg,folder.resolve("matching"),Some(folder)).model.config.field("intervals").field("observation_mode").text() shouldBe "grouped"
      val incompatible=RunConfig(Configuration.normalize(obj("intervals"->Window(0,60,60).json)))
      intercept[IllegalArgumentException] {new Pipeline(incompatible,folder.resolve("mismatch"),Some(folder)).model}.getMessage should include("differs")
    finally ModelIO.deletePathSpools(folder)
  }
  it should "limit an integer-second hour to 3600 grouped observations while preserving every vehicle" in {
    val rows=(0 until 3600).toVector.flatMap(t=>Vector(event(t,2*t+1,"enter",s"a$t"),event(t,2*t+2,"enter",s"b$t")))
    val result=data(rows,Window(0,3600,3600,0,"grouped"))
    result.series.head.values.length shouldBe 3600
    result.series.head.values.take(3).toVector shouldBe Vector(2d,4d,6d)
    result.series.head.values.last shouldBe 7200d
    result.series.head.vehicles.size shouldBe 7200
  }
