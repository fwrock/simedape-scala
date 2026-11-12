package org.interscity.htc.parity

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import spray.json.*
import Json.*
import java.io.{ByteArrayInputStream,ByteArrayOutputStream,EOFException}
import java.net.{InetSocketAddress,URLDecoder}
import java.nio.file.Files
import java.nio.charset.StandardCharsets.UTF_8
import com.sun.net.httpserver.HttpServer
import scala.collection.mutable

private[parity] object BinaryFlowFixture:
  def encode(events: Iterable[FlowEvent],withEventType: Boolean=false): Array[Byte] =
    val out=new ByteArrayOutputStream()
    def string(s: String): Unit =
      val bytes=s.getBytes(UTF_8);var size=bytes.length
      while size>=128 do {out.write((size & 127)|128);size >>>= 7}
      out.write(size);out.write(bytes)
    def double(value: Double): Unit =
      val bits=java.lang.Double.doubleToRawLongBits(value)
      (0 until 8).foreach(i=>out.write((bits >>> (8*i)).toInt & 255))
    events.foreach { e=>string(e.link);double(e.tick);string(e.vehicle);double(e.count);if withEventType then string(e.eventType) }
    out.toByteArray

class ClickHouseBinarySpec extends AnyFlatSpec with Matchers:
  private val fixture=scala.io.Source.fromResource("parity/occupancy.json").mkString.parseJson
  private val events=fixture.field("events").values.sortBy(e=>(e.field("link_id").text(),e.field("tick").number())).map(e=>
    FlowEvent(e.field("link_id").text(),e.field("tick").number(),e.field("vehicle_id").text(),e.field("vehicle_count_on_link").number()))

  "RowBinary decoder" should "preserve Unicode, long strings, empty strings and little-endian doubles" in {
    val rows=Vector(FlowEvent("via-東京",0,"",0),FlowEvent("x"*256,4294967297d,"vélo\n\"",12.5))
    ClickHouseFlowReader.binary(new ByteArrayInputStream(BinaryFlowFixture.encode(rows))).toVector shouldBe rows
    ClickHouseFlowReader.binary(new ByteArrayInputStream(Array.emptyByteArray)).hasNext shouldBe false
  }

  it should "reject every truncated row and oversized or malformed string lengths" in {
    val row=BinaryFlowFixture.encode(Vector(FlowEvent("link",123,"vehicle",4)))
    (1 until row.length).foreach { n=>
      intercept[EOFException] {ClickHouseFlowReader.binary(new ByteArrayInputStream(row.take(n))).toVector}
    }
    Vector(Array.fill[Byte](5)(0x80.toByte),Array[Byte](0xff.toByte,0xff.toByte,0xff.toByte,0x7f)).foreach { bytes=>
      intercept[IllegalArgumentException] {ClickHouseFlowReader.binary(new ByteArrayInputStream(bytes)).toVector}
    }
  }

  "ClickHouse binary ingestion" should "match JSON occupancy and legacy datasets and persist read measurements" in {
    val requests=new java.util.concurrent.ConcurrentLinkedQueue[String]()
    val binary=BinaryFlowFixture.encode(events)
    val json=fixture.field("events").values.sortBy(e=>(e.field("link_id").text(),e.field("tick").number())).map(_.compactPrint).mkString("\n").getBytes(UTF_8)
    val server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0)
    server.createContext("/",exchange=>{
      val query=URLDecoder.decode(exchange.getRequestURI.getRawQuery,"UTF-8");requests.add(query)
      val bytes=if query.contains("FORMAT RowBinary") then binary else json
      exchange.sendResponseHeaders(200,bytes.length);exchange.getResponseBody.write(bytes);exchange.close()
    });server.start()
    val root=Files.createTempDirectory("binary-ingestion-")
    val roads=root.resolve("roads.csv")
    Files.writeString(roads,"link;length;capacity;freespeed\n"+fixture.field("roads").asJsObject.fields.map((k,v)=>s"$k;${v.values.map(_.number()).mkString(";")}").mkString("\n"))
    def config(format: String,period: Int): RunConfig = RunConfig(Configuration.normalize(obj(
      "data_source"->JsString("clickhouse"),"street_info_file"->JsString(roads.toString),
      "intervals"->JsObject(fixture.field("intervals").asJsObject.fields+("sample_period"->JsNumber(period))),
      "clickhouse"->obj("host"->JsString("127.0.0.1"),"port"->JsNumber(server.getAddress.getPort),"simulation_id"->JsString("test'quoted"),"read_format"->JsString(format)))))
    try
      for period<-Vector(0,fixture.field("intervals").field("sample_period").int()) do
        val stats=mutable.ArrayBuffer.empty[ClickHouseReadStats]
        val logs=mutable.ArrayBuffer.empty[String]
        val reference=Sources.load(config("json",period),onRead=s=>{stats+=s;()})
        val actual=Sources.load(config("rowbinary",period),progress=s=>{logs+=s;()},onRead=s=>{stats+=s;()})
        actual.roads shouldBe reference.roads
        actual.streetVehicles shouldBe reference.streetVehicles
        actual.series.map(s=>(s.label,s.values.toVector,s.vehicles)) shouldBe reference.series.map(s=>(s.label,s.values.toVector,s.vehicles))
        stats.map(_.rows).toVector shouldBe Vector(events.size.toLong,events.size.toLong)
        stats.map(_.bytes).toVector shouldBe Vector(json.length.toLong,binary.length.toLong)
        stats.forall(s=>s.completed && s.totalSeconds>=s.headersSeconds.get && s.sampledHeapPeakBytes>0) shouldBe true
        stats.map(_.queryId).distinct.size shouldBe 2
        stats.last.json.field("rows_per_second").number() should be > 0d
        logs.last should startWith("ClickHouse read: completed;")
        logs.last should include("sampled heap peak")
        logs.last should include("max")
        logs.exists(_.startsWith("Loaded ")) shouldBe true
        logs.size should be <= 4
      import scala.jdk.CollectionConverters.*
      requests.iterator().asScala.exists(q=>q.contains("CAST(link_id AS String),CAST(tick AS Float64),CAST(vehicle_id AS String),CAST(vehicle_count_on_link AS Float64)") && q.contains("SETTINGS cast_keep_nullable=0") && q.contains("param_simulation_id=test'quoted")) shouldBe true
      val pipeline=new Pipeline(config("rowbinary",0),root.resolve("output"))
      pipeline.run(Vector(StageRequest("data_load")))
      val stats=Json.read(root.resolve("output/clickhouse_reads.json")).values
      stats.size shouldBe 1
      stats.head.field("completed").bool() shouldBe true
      stats.head.field("format").text() shouldBe "rowbinary"
    finally
      server.stop(0)
      val files=Files.walk(root)
      try
        import scala.jdk.CollectionConverters.*
        files.iterator().asScala.toVector.reverse.foreach(Files.delete)
      finally files.close()
  }

  it should "report an incomplete read on HTTP and truncated binary failures" in {
    for status<-Vector(200,500) do
      val server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0)
      server.createContext("/",exchange=>{
        val bytes=if status==200 then BinaryFlowFixture.encode(events.take(1)).dropRight(1) else "fixture database failure".getBytes(UTF_8)
        exchange.sendResponseHeaders(status,bytes.length);exchange.getResponseBody.write(bytes);exchange.close()
      });server.start()
      try
        val cfg=RunConfig(obj("data_source"->JsString("clickhouse"),"clickhouse"->obj("host"->JsString("127.0.0.1"),"port"->JsNumber(server.getAddress.getPort),"read_format"->JsString("rowbinary"))))
        val stats=mutable.ArrayBuffer.empty[ClickHouseReadStats]
        intercept[Exception] {Sources.load(cfg,onRead=s=>{stats+=s;()})}
        stats.size shouldBe 1
        stats.head.completed shouldBe false
      finally server.stop(0)
    intercept[IllegalArgumentException] {RunConfig(obj("clickhouse"->obj("read_format"->JsString("invalid"))))}
  }
