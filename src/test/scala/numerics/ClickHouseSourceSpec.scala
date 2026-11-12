package org.interscity.htc.parity
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import spray.json.*
import Json.*
import com.sun.net.httpserver.HttpServer
import java.net.{InetSocketAddress,URLDecoder}
import java.nio.file.Files

class ClickHouseSourceSpec extends AnyFlatSpec with Matchers:
  "ClickHouse ingestion" should "stream authenticated JSONEachRow with typed simulation and horizon parameters" in {
    val fixture=scala.io.Source.fromResource("parity/occupancy.json").mkString.parseJson
    val rows=fixture.field("events").values.sortBy(e=>(e.field("link_id").text(),e.field("tick").number()))
    val server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0)
    var query="";var user="";var password=""
    server.createContext("/",exchange=>{
      query=URLDecoder.decode(exchange.getRequestURI.getRawQuery,"UTF-8");user=exchange.getRequestHeaders.getFirst("X-ClickHouse-User");password=exchange.getRequestHeaders.getFirst("X-ClickHouse-Key")
      val data=rows.map(_.compactPrint).mkString("\n").getBytes(java.nio.charset.StandardCharsets.UTF_8)
      exchange.sendResponseHeaders(200,data.length);exchange.getResponseBody.write(data);exchange.close()
    });server.start()
    val roadFile=Files.createTempFile("roads-",".csv")
    Files.writeString(roadFile,"link;length;capacity;freespeed\n"+fixture.field("roads").asJsObject.fields.map((k,v)=>s"$k;${v.values.map(_.number()).mkString(";")}").mkString("\n"))
    try
      val config=RunConfig(obj("data_source"->JsString("clickhouse"),"street_info_file"->JsString(roadFile.toString),"intervals"->fixture.field("intervals"),
        "clickhouse"->obj("host"->JsString("127.0.0.1"),"port"->JsNumber(server.getAddress.getPort),"user"->JsString("fixture"),"password"->JsString("secret-fixture"),"simulation_id"->JsString("test'quoted"))))
      val data=Sources.load(config)
      data.series.map(_.label) shouldBe fixture.field("labels").names
      data.series.zip(fixture.field("series").values).foreach((s,v)=>s.values.toVector shouldBe v.values.map(_.number()))
      query should include("simulation_id = {simulation_id:String}")
      query should include("param_simulation_id=test'quoted")
      query should include("ORDER BY link_id,tick FORMAT JSONEachRow")
      user shouldBe "fixture";password shouldBe "secret-fixture"
    finally {server.stop(0);Files.delete(roadFile)}
  }
  it should "reject conflicting simultaneous occupancy and unknown catalogue links" in {
    val roads=Map("1"->Road("1",100,10,10))
    val window=Window(0,60,60,10)
    intercept[IllegalArgumentException] {Sources.fromEvents(Iterator(FlowEvent("1",10,"a",1),FlowEvent("1",10,"b",2)),window,roads)}
    intercept[IllegalArgumentException] {Sources.fromEvents(Iterator(FlowEvent("2",10,"a",1)),window,roads)}
  }

  private def metadataServer(body: String)(check: (RunConfig,()=>Vector[String])=>Unit): Unit =
    val requests=new java.util.concurrent.ConcurrentLinkedQueue[String]()
    val fixture=scala.io.Source.fromResource("parity/occupancy.json").mkString.parseJson
    val events=fixture.field("events").values.sortBy(e=>(e.field("link_id").text(),e.field("tick").number())).map(_.compactPrint).mkString("\n")
    val server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0)
    server.createContext("/",exchange=>{
      val query=URLDecoder.decode(exchange.getRequestURI.getRawQuery,"UTF-8");requests.add(query)
      val data=(if query.contains("SELECT link,length,capacity,freespeed") then body else events).getBytes(java.nio.charset.StandardCharsets.UTF_8)
      exchange.sendResponseHeaders(200,data.length);exchange.getResponseBody.write(data);exchange.close()
    });server.start()
    try
      val config=RunConfig(Configuration.normalize(obj("data_source"->JsString("clickhouse"),"street_info_source"->JsString("clickhouse"),"intervals"->fixture.field("intervals"),
        "clickhouse"->obj("host"->JsString("127.0.0.1"),"port"->JsNumber(server.getAddress.getPort),"simulation_id"->JsString("training'run"),"street_info_table"->JsString("htc.link_metadata")))))
      import scala.jdk.CollectionConverters.*
      check(config,()=>requests.iterator().asScala.toVector)
    finally server.stop(0)

  it should "load the full road catalogue from ClickHouse without a CSV and preserve occupancy series" in {
    val fixture=scala.io.Source.fromResource("parity/occupancy.json").mkString.parseJson
    val expected=fixture.field("roads").asJsObject.fields.map { (id,v)=>id->Road(id,v.values(0).number(),v.values(1).number(),v.values(2).number()) }
    val rows=expected.values.map(r=>obj("link"->JsString(r.id),"length"->num(r.length),"capacity"->num(r.capacity),"freespeed"->num(r.freeSpeed)).compactPrint).mkString("\n")
    metadataServer(rows) { (config,requests)=>
      val data=Sources.load(config)
      data.roads shouldBe expected
      data.series.map(_.label) shouldBe fixture.field("labels").names
      data.series.zip(fixture.field("series").values).foreach((s,v)=>s.values.toVector shouldBe v.values.map(_.number()))
      requests().head should include("FROM htc.link_metadata WHERE simulation_id = {simulation_id:String}")
      requests().head should include("param_simulation_id=training'run")
      val overrideConfig=RunConfig(JsObject(config.json.fields+("clickhouse"->JsObject(config.clickhouse.asJsObject.fields+("street_info_simulation_id"->JsString("network-run"))))))
      Sources.roads(overrideConfig) shouldBe expected
      requests().last should include("param_simulation_id=network-run")
    }
  }

  it should "reject missing, invalid or conflicting database metadata rather than silently losing links" in {
    val valid="""{"link":"1","length":100,"capacity":10,"freespeed":10}"""
    val conflict="""{"link":"1","length":200,"capacity":10,"freespeed":10}"""
    val missing="""{"link":"1","length":100,"freespeed":10}"""
    Vector("",valid+"\n"+conflict,missing).foreach { body=>
      metadataServer(body) { (config,_)=>intercept[IllegalArgumentException] {Sources.roads(config)} }
    }
    metadataServer(valid+"\n"+valid) { (config,_)=>Sources.roads(config).size shouldBe 1 }
  }

  it should "require a scoped run and a valid table for ClickHouse road metadata" in {
    intercept[IllegalArgumentException] {RunConfig(obj("street_info_source"->JsString("clickhouse")))}
    intercept[IllegalArgumentException] {RunConfig(obj("street_info_source"->JsString("clickhouse"),"clickhouse"->obj("simulation_id"->JsString("run"),"street_info_table"->JsString("roads; DROP TABLE roads"))))}
  }
