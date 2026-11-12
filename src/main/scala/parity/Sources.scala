package org.interscity.htc.parity

import spray.json.*
import Json.*
import java.nio.file.{Files,Path}
import java.net.{URI,URLEncoder}
import java.net.http.{HttpClient,HttpRequest,HttpResponse}
import java.time.Duration
import java.io.{BufferedInputStream,FilterInputStream,InputStream}
import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.Using
import org.tslearn.preprocessing.TimeSeriesResampler

final case class FlowEvent(link: String,tick: Double,vehicle: String,count: Double,eventType: String="")

object Sources:
  private def defaultWorkers(name: String): Int =
    sys.env.get(name).fold(math.min(8,Runtime.getRuntime.availableProcessors()))(_.toInt)

  private def gib(bytes: Long): String = "%.2f GiB".formatLocal(java.util.Locale.ROOT,bytes/1073741824.0)
  private def heapSummary: String =
    val r=Runtime.getRuntime
    s"heap ${gib(r.totalMemory()-r.freeMemory())} / ${gib(r.maxMemory())} max"

  private val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(30)).build()
  def csv(line: String, separator: Char): Vector[String] =
    val out=Vector.newBuilder[String];val cell=new StringBuilder;var quote: Char=0;var i=0
    while i<line.length do
      val c=line(i)
      if quote!=0 then
        if c==quote && i+1<line.length && line(i+1)==quote then {cell.append(c);i+=1}
        else if c==quote then quote=0
        else cell.append(c)
      else if (c=='\'' || c=='"') && cell.isEmpty then quote=c
      else if c==separator then {out+=cell.toString;cell.clear()}
      else cell.append(c)
      i+=1
    require(quote==0,"Unterminated CSV field")
    out+=cell.toString
    out.result()

  def roads(path: String,separator: Char): Map[String,Road] =
    if path.isEmpty then Map.empty
    else Using.resource(Files.newBufferedReader(Path.of(path))) { reader =>
      val header=Option(reader.readLine()).getOrElse(throw IllegalArgumentException("Empty street metadata"))
      val names=csv(header.stripPrefix("\uFEFF"),separator);val idx=Vector("link","length","capacity","freespeed").map(names.indexOf)
      require(idx.forall(_>=0),"Street metadata needs link,length,capacity,freespeed")
      reader.lines().iterator().asScala.filter(_.nonEmpty).map { line =>
        val row=csv(line,separator);val id=row(idx(0));id->Road(id,row(idx(1)).toDouble,row(idx(2)).toDouble,row(idx(3)).toDouble)
      }.toMap
    }

  def roads(config: RunConfig): Map[String,Road] =
    if config.streetInfoSource == "csv" then roads(config.streetInfo,config.separator)
    else
      val result=mutable.LinkedHashMap.empty[String,Road]
      val sql=s"SELECT link,length,capacity,freespeed FROM ${config.streetInfoTable} WHERE simulation_id = {simulation_id:String} ORDER BY link FORMAT JSONEachRow"
      query(config,sql,Map("simulation_id"->config.streetInfoSimulation)) { rows =>
        rows.foreach { row =>
          val id=row.field("link").text()
          val road=Road(id,row.field("length").number(Double.NaN),row.field("capacity").number(Double.NaN),row.field("freespeed").number(Double.NaN))
          require(id.nonEmpty && road.capacity.isFinite && road.capacity>=0,"Invalid ClickHouse street metadata")
          require(!result.contains(id) || result(id)==road,s"Conflicting ClickHouse street metadata for link $id")
          result(id)=road
        }
      }
      require(result.nonEmpty,s"No ClickHouse street metadata for simulation ${config.streetInfoSimulation}")
      result.toMap

  def query(config: RunConfig,sql: String,params: Map[String,String]=Map.empty)(consume: Iterator[JsValue] => Unit): Unit =
    response(config,sql,params,java.util.UUID.randomUUID().toString) { (body,_)=>
      val reader=new java.io.BufferedReader(new java.io.InputStreamReader(body,java.nio.charset.StandardCharsets.UTF_8))
      consume(reader.lines().iterator().asScala.filter(_.nonEmpty).map(_.parseJson))
    }

  private def response[A](config: RunConfig,sql: String,params: Map[String,String],queryId: String)(consume: (InputStream,Double)=>A): A =
    val started=System.nanoTime()
    val secure=config.clickhouse.field("secure").bool()
    val parameters=Map("database"->config.ch("database","htc"),"query"->sql,"query_id"->queryId)++params.map((k,v)=>s"param_$k"->v)
    val encoded=parameters.iterator.map((k,v)=>s"${URLEncoder.encode(k,"UTF-8")}=${URLEncoder.encode(v,"UTF-8")}").mkString("&")
    val uri=URI.create(s"${if secure then "https" else "http"}://${config.ch("host","localhost")}:${config.ch("port","8123")}/?$encoded")
    val request=HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(config.clickhouse.field("timeout").int(3600)))
      .header("X-ClickHouse-User",config.ch("user","default")).header("X-ClickHouse-Key",config.ch("password",""))
      .POST(HttpRequest.BodyPublishers.noBody()).build()
    val response=http.send(request,HttpResponse.BodyHandlers.ofInputStream())
    val headersSeconds=(System.nanoTime()-started)/1e9
    Using.resource(response.body()) { body =>
      if response.statusCode()!=200 then throw IllegalStateException(s"ClickHouse HTTP ${response.statusCode()}: ${new String(body.readNBytes(65536),java.nio.charset.StandardCharsets.UTF_8)}")
      consume(body,headersSeconds)
    }

  private def flow(config: RunConfig,sql: String,params: Map[String,String],progress: String=>Unit,onRead: ClickHouseReadStats=>Unit,onPhase: PhaseProgress=>Unit)
    (consume: Iterator[FlowEvent]=>Dataset): Dataset =
    val queryId=java.util.UUID.randomUUID().toString
    val started=System.nanoTime();var rows=0L;var bytes=0L;var completed=false
    var headersSeconds: Option[Double]=None
    def heap: Long = Runtime.getRuntime.totalMemory()-Runtime.getRuntime.freeMemory()
    var sampledHeapPeak=heap
    onPhase(PhaseProgress("events",Some(0),unit="events",details=obj("query_id"->JsString(queryId),"read_format"->JsString(config.readFormat))))
    progress(s"ClickHouse read started: simulation=${params.getOrElse("simulation_id","all")}; ticks ${config.window.start}–${config.window.end}; interval ${config.window.width}s; sample period ${config.window.period}s; format=${config.readFormat}; query_id=$queryId; $heapSummary")
    try
      val result=response(config,sql,params,queryId) { (body,headers)=>
        headersSeconds=Some(headers)
        val counted=new FilterInputStream(body):
          override def read(): Int =
            val b=in.read();if b>=0 then bytes+=1;b
          override def read(b: Array[Byte],off: Int,len: Int): Int =
            val n=in.read(b,off,len);if n>0 then bytes+=n;n
        val buffered=new BufferedInputStream(counted,64*1024)
        val events=if config.readFormat=="rowbinary" then ClickHouseFlowReader.binary(buffered,config.window.observationMode=="grouped")
          else
            val reader=new java.io.BufferedReader(new java.io.InputStreamReader(buffered,java.nio.charset.StandardCharsets.UTF_8))
            reader.lines().iterator().asScala.filter(_.nonEmpty).map { line=>
              val row=line.parseJson
              FlowEvent(row.field("link_id").text(),row.field("tick").number(),row.field("vehicle_id").text(),row.field("vehicle_count_on_link").number(Double.NaN),row.field("event_type").text())
            }
        consume(events.map { event=>
          rows+=1
          if rows%65536==0 then
            sampledHeapPeak=sampledHeapPeak.max(heap)
            onPhase(PhaseProgress("events",Some(rows),unit="events",details=obj("response_bytes"->JsNumber(bytes))))
          event
        })
      }
      completed=true
      result
    finally
      val stats=ClickHouseReadStats(queryId,config.readFormat,rows,bytes,headersSeconds,(System.nanoTime()-started)/1e9,sampledHeapPeak.max(heap),completed)
      onRead(stats)
      val state=if completed then "completed" else "incomplete"
      val rate=if stats.totalSeconds>0 then rows/stats.totalSeconds else 0.0
      progress(s"ClickHouse read: $state; $rows events; ${gib(bytes)} received; ${"%.1f".formatLocal(java.util.Locale.ROOT,stats.totalSeconds)}s; ${"%.0f".formatLocal(java.util.Locale.ROOT,rate)} events/s; sampled heap peak ${gib(stats.sampledHeapPeakBytes)}; $heapSummary; query_id=$queryId")

  def simulations(config: RunConfig): JsArray =
    require(config.table.matches("[A-Za-z0-9_.]+"),"Invalid ClickHouse table")
    var names=Set.empty[String]
    query(config,s"DESCRIBE TABLE ${config.table} FORMAT JSONEachRow")(rows=>names=rows.map(_.field("name").text()).toSet)
    val extra=if names("scenario_id") then ",any(scenario_id) AS scenario_id" else ""
    var result=Vector.empty[JsValue]
    query(config,s"SELECT simulation_id,uniqExact(link_id) AS link_count,count() AS events$extra FROM ${config.table} GROUP BY simulation_id ORDER BY simulation_id FORMAT JSONEachRow") { rows=>
      result=rows.map { row=>JsObject(Map("id"->row.field("simulation_id"),"link_count"->num(row.field("link_count").number()),"events"->num(row.field("events").number()))++
        (if row.field("scenario_id")==JsNull then Map.empty else Map("scenario_id"->row.field("scenario_id")))) }.toVector
    }
    JsArray(result)

  def load(config: RunConfig,location: String="",progress: String=>Unit=_=>(),onRead: ClickHouseReadStats=>Unit=_=>(),
    workers: Int=sys.env.get("SIMEDAPE_LOAD_WORKERS").fold(1)(_.toInt),check: ()=>Unit=()=>(),onPhase: PhaseProgress=>Unit=_=>()): Dataset =
    require(workers>=1 && workers<=256,"SIMEDAPE_LOAD_WORKERS must be in [1,256]")
    check()
    onPhase(PhaseProgress("metadata"))
    progress(s"Occupancy observation mode: ${config.window.observationMode}")
    val metadata=roads(config)
    if config.source=="csv" then
      require(config.window.period==0,"Regular occupancy requires ClickHouse events")
      val dir=Path.of(if location.nonEmpty then location else config.scenario)
      require(Files.isDirectory(dir),s"Scenario directory does not exist: $dir")
      val files=Using.resource(Files.list(dir)) { entries=>
        entries.iterator().asScala.filter(_.getFileName.toString.endsWith(".csv")).toVector.sortBy(_.toString)
      }
      onPhase(PhaseProgress("csv_files",Some(0),Some(files.size.toLong),"files",obj("workers"->JsNumber(workers))))
      val results=new Array[(String,Vector[Series],Vector[Vector[String]])](files.size)
      def readFile(index: Int,guard: ()=>Unit): Unit =
          guard()
          val file=files(index)
          val link=file.getFileName.toString.stripSuffix(".csv").takeWhile(_!='-')
          val events=Using.resource(Files.newBufferedReader(file)) { reader =>
            val header=csv(Option(reader.readLine()).getOrElse("").stripPrefix("\uFEFF"),config.separator)
            val names=Vector("time","vehicle","count");val ix=names.map(header.indexOf)
            val eventType=header.indexOf("event_type")
            require(config.window.observationMode!="grouped" || eventType>=0,"Grouped CSV occupancy requires event_type (enter/leave) and complete history from an empty link")
            require(ix.forall(_>=0),s"Missing ${names.mkString(",")} in $file")
            reader.lines().iterator().asScala.filter(_.nonEmpty).flatMap { line =>
              guard()
              val row=csv(line,config.separator)
              val count=row(ix(2)).toDoubleOption.filter(_.isFinite)
              require(config.window.observationMode!="grouped" || count.nonEmpty,"Invalid grouped occupancy measurement")
              count.map(n=>FlowEvent(link,row(ix(0)).toDouble,row(ix(1)),n,if eventType>=0 then row(eventType) else ""))
            }.toVector
          }
          guard()
          val result=if config.window.observationMode=="grouped" then grouped(link,events.sortBy(_.tick),config.window) else legacy(link,events,config.window,includeEmpty=true)
          results(index)=(link,result._1,result._2)
      var completed=0
      def advanced(index: Int): Unit =
        completed+=1
        onPhase(PhaseProgress("csv_files",Some(completed.toLong),Some(files.size.toLong),"files"))
        if completed==files.size || completed%math.max(1,files.size/100)==0 then progress(s"Loaded $completed/${files.size} CSV files")
      if (workers==1 || files.size<=1) && !ActorRuntime.inRun then
        files.indices.foreach { i=>check();readFile(i,check);advanced(i) }
      else StageActors.run(files.size,workers,check,advanced)(readFile)
      check()
      onPhase(PhaseProgress("assemble_dataset"))
      val all=Vector.newBuilder[Series];val vehicles=mutable.LinkedHashMap.empty[String,Vector[Vector[String]]]
      results.foreach { (link,series,members)=>
        check()
        all++=series;vehicles(link)=vehicles.getOrElse(link,Vector.empty)++members
      }
      Dataset(all.result(),metadata,vehicles.toMap,dir.toString)
    else
      require(config.table.matches("[A-Za-z0-9_.]+"),"Invalid ClickHouse table")
      val scope=if location.nonEmpty then location else config.simulation
      val filter=if scope.nonEmpty then " AND simulation_id = {simulation_id:String}" else ""
      // Cast binary output so compatible views cannot silently change the decoder's wire schema.
      val columns=if config.readFormat=="rowbinary" then "CAST(link_id AS String),CAST(tick AS Float64),CAST(vehicle_id AS String),CAST(vehicle_count_on_link AS Float64)" else "link_id,tick,vehicle_id,vehicle_count_on_link"
      val selected=columns+(if config.window.observationMode=="grouped" then (if config.readFormat=="rowbinary" then ",CAST(event_type AS String)" else ",event_type") else "")
      val format=if config.readFormat=="rowbinary" then "RowBinary" else "JSONEachRow"
      val settings=if config.readFormat=="rowbinary" then " SETTINGS cast_keep_nullable=0" else ""
      val sql=s"SELECT $selected FROM ${config.table} WHERE tick >= {start_time:UInt64} AND tick <= {end_time:UInt64}$filter ORDER BY link_id,tick$settings FORMAT $format"
      val params=Map("start_time"->(if config.window.observationMode=="grouped" then "0" else config.window.start.toString),"end_time"->config.window.end.toString)++(if scope.nonEmpty then Map("simulation_id"->scope) else Map.empty)
      flow(config,sql,params,progress,onRead,onPhase)(events=>fromEvents(events,config.window,metadata,scope,progress,check,onPhase))

  /** Raw events are buffered for one link; output series and vehicle memberships remain in memory. */
  def fromEvents(events: Iterator[FlowEvent],window: Window,metadata: Map[String,Road],source: String="",progress: String=>Unit=_=>(),check: ()=>Unit=()=>(),onPhase: PhaseProgress=>Unit=_=>()): Dataset =
    check()
    val buffered=events.buffered;val series=mutable.Map.empty[String,Vector[Series]]
    val membership=mutable.Map.empty[String,Vector[Vector[String]]];var links=0;var count=0L
    val started=System.nanoTime();var reported=started
    def report(finalReport: Boolean=false): Unit =
      val now=System.nanoTime()
      if finalReport || now-reported>=5000000000L then
        val seconds=(now-started)/1e9
        onPhase(PhaseProgress("events",Some(count),unit="events",details=obj("links_loaded"->JsNumber(links))))
        progress(s"Loaded $links links / $count events; ${"%.1f".formatLocal(java.util.Locale.ROOT,seconds)}s elapsed; ${"%.0f".formatLocal(java.util.Locale.ROOT,if seconds>0 then count/seconds else 0.0)} events/s; $heapSummary")
        reported=now
    while buffered.hasNext do
      check()
      val link=buffered.head.link;val current=Vector.newBuilder[FlowEvent]
      while buffered.hasNext && buffered.head.link==link do
        check()
        val event=buffered.next();count+=1
        if count%65536==0 then report()
        if window.period>0 || window.observationMode=="grouped" then require(event.count.isFinite && event.count>=0 && event.tick.isFinite && event.tick>=(if window.observationMode=="grouped" then 0 else window.start) && event.tick<=window.end,"Invalid occupancy measurement")
        if event.count.isFinite && event.tick.isFinite then current+=event
      require(!series.contains(link),"ClickHouse rows must be ordered by link")
      val rows=current.result()
      if window.period>0 then
        require(metadata.contains(link),s"Event link $link absent from street catalogue")
        val measurements=if window.observationMode=="grouped" then groupedEvents(link,rows) else rows
        val result=regular(link,measurements,window);series(link)=result;membership(link)=result.map(_.vehicles)
      else
        val result=if window.observationMode=="grouped" then grouped(link,rows,window) else legacy(link,rows,window,includeEmpty=false);series(link)=result._1;membership(link)=result._2
      links+=1
      if links%1000==0 then report()
    if window.period>0 then
      require(count>0,"Cannot infer an entirely empty run")
      require(metadata.nonEmpty,"Regular occupancy requires street metadata from CSV or ClickHouse")
      metadata.keysIterator.filterNot(series.contains).foreach { link =>
        check()
        val result=regular(link,Vector.empty,window);series(link)=result;membership(link)=result.map(_.vehicles)
      }
    report(finalReport=true)
    onPhase(PhaseProgress("assemble_dataset"))
    Dataset(series.toVector.sortBy(_._1).flatMap(_._2),metadata,membership.toMap,source)

  /** Reconstruct final occupancy from signed changes; ordering within a tick is irrelevant.
    * Full history from tick zero is required, with initially empty links. Validate the
    * reported transitions as a connected walk, so incomplete histories fail explicitly.
    */
  private[parity] def groupedEvents(link: String,events: Vector[FlowEvent]): Vector[FlowEvent] =
    val out=Vector.newBuilder[FlowEvent]
    var occupancy=0L;var previousTick=Double.NegativeInfinity;var index=0
    while index<events.size do
      val tick=events(index).tick
      require(tick.isFinite && tick>=0 && tick>previousTick,"Grouped events must be ordered by timestamp")
      val balance=mutable.Map.empty[Long,Int].withDefaultValue(0)
      val start=index;var delta=0L;var minimum=Long.MaxValue;var maximum=Long.MinValue
      while index<events.size && events(index).tick==tick do
        val e=events(index)
        require(e.count.isFinite && e.count>=0 && e.count<=Int.MaxValue && e.count==math.floor(e.count),"Grouped occupancy needs nonnegative integer counts")
        val change=e.eventType match
          case "enter"=>1L
          case "leave"=> -1L
          case _=>throw IllegalArgumentException("Grouped occupancy requires event_type enter/leave and complete history from an empty link")
        val after=e.count.toLong;val before=after-change
        require(before>=0,"Invalid reported occupancy transition")
        balance(before)+=1;balance(after)-=1
        minimum=minimum.min(before).min(after);maximum=maximum.max(before).max(after)
        delta+=change;index+=1
      val next=occupancy+delta
      require(next>=0 && balance.forall((state,b)=>b==(if state==occupancy then 1 else 0)-(if state==next then 1 else 0)) &&
        balance.contains(occupancy) && balance.contains(next) && maximum-minimum+1==balance.size,
        s"Inconsistent occupancy history for link $link at tick $tick; grouped mode requires complete enter/leave history from an empty link")
      occupancy=next
      var i=start
      while i<index do
        out+=events(i).copy(count=occupancy.toDouble);i+=1
      previousTick=tick
    out.result()

  private def grouped(link: String,events: Vector[FlowEvent],w: Window): (Vector[Series],Vector[Vector[String]]) =
    val rows=groupedEvents(link,events)
    val windows=rows.filter(e=>e.tick>=w.start && e.tick<w.end).groupBy(e=>((e.tick-w.start)/w.width).toLong)
    val series=Vector.newBuilder[Series];val membership=Vector.newBuilder[Vector[String]]
    var index=0L
    while w.start+index*w.width<w.end do
      val current=windows.getOrElse(index,Vector.empty)
      val vehicles=current.iterator.map(_.vehicle).filter(_.nonEmpty).toVector.distinct
      membership+=vehicles
      // Each timestamp contributes exactly one final count; duplicate rows retain membership only.
      val values=current.iterator.zipWithIndex.collect { case (e,i) if i==0 || current(i-1).tick!=e.tick=>e.count }.toArray
      if values.length>1 then series+=Series(link,w.start+index*w.width,w.start+(index+1)*w.width,values,vehicles)
      index+=1
    (series.result(),membership.result())

  private def regular(link: String,events: Vector[FlowEvent],w: Window): Vector[Series] =
    val values=new Array[Double](((w.end-w.start)/w.period).toInt)
    val windows=((w.end-w.start)/w.width).toInt
    val members=Array.fill(windows)(mutable.Set.empty[String])
    var cursor=0.0;var state=0.0;var previousTick=Double.NaN;var previousCount=Double.NaN
    def integrate(until: Double): Unit =
      while cursor<until do
        val bin=(cursor/w.period).toInt
        val end=math.min(until,(bin+1).toDouble*w.period)
        values(bin)+=state*(end-cursor)/w.period;cursor=end
    events.foreach { event =>
      require(event.tick>=cursor,"Events must be ordered by tick")
      if event.tick==previousTick then require(event.count==previousCount,"Conflicting occupancy at the same tick")
      integrate(event.tick);state=event.count;previousTick=event.tick;previousCount=event.count
      val interval=if event.tick==0 then 0 else math.ceil(event.tick/w.width).toInt-1
      if event.vehicle.nonEmpty then members(interval)+=event.vehicle
    }
    integrate(w.end.toDouble)
    val samples=(w.width/w.period).toInt
    Vector.tabulate(windows)(i=>Series(link,w.start+i*w.width,w.start+(i+1)*w.width,values.slice(i*samples,(i+1)*samples),members(i).toVector.sorted))

  private def legacy(link: String,events: Vector[FlowEvent],w: Window,includeEmpty: Boolean): (Vector[Series],Vector[Vector[String]]) =
    val series=Vector.newBuilder[Series];val members=Vector.newBuilder[Vector[String]]
    val groups=events.filter(e=>e.tick>w.start && e.tick<=w.end+w.width-1).groupBy(e=>math.ceil((e.tick-w.start)/w.width).toLong-1)
    var index=0L
    while w.start+index*w.width<w.end do
      val rows=groups.getOrElse(index,Vector.empty);val vehicles=rows.map(_.vehicle)
      if includeEmpty || rows.nonEmpty then members+=vehicles
      if rows.length>1 then series+=Series(link,w.start+index*w.width,w.start+(index+1)*w.width,rows.map(_.count).toArray,vehicles)
      index+=1
    (series.result(),members.result())

  def prepare(dataset: Dataset,size: Int,interpolation: String="tslearn",workers: Int=defaultWorkers("SIMEDAPE_PROCESS_WORKERS"),
    check: ()=>Unit=()=>(),progress: String=>Unit=_=>(),onPhase: PhaseProgress=>Unit=_=>()): Prepared =
    require(dataset.series.nonEmpty && size>0,"Dataset has no trainable series")
    require(workers>=1 && workers<=256,"SIMEDAPE_PROCESS_WORKERS must be in [1,256]")
    check()
    onPhase(PhaseProgress("resample_normalize",Some(0),Some(dataset.series.size.toLong),"series",
      obj("series_length"->JsNumber(size),"interpolation"->JsString(interpolation),"workers"->JsNumber(workers)),restart=true))
    val x=new Array[Array[Double]](dataset.series.size);val means=new Array[Double](x.length);val stds=new Array[Double](x.length)
    def process(i: Int,guard: ()=>Unit): Unit =
      guard()
      val raw=TimeSeriesResampler.resample(dataset.series(i).values,size,interpolation)
      guard()
      val mean=raw.sum/raw.length;val sigma=math.sqrt(raw.iterator.map(v=>(v-mean)*(v-mean)).sum/raw.length)
      means(i)=mean;stds(i)=if sigma==0 then 1.0 else sigma
      var j=0
      while j<raw.length do {raw(j)=(raw(j)-mean)/stds(i);j+=1}
      x(i)=raw
    val batches=(x.length-1)/64+1
    if (workers==1 || batches==1) && !ActorRuntime.inRun then
      x.indices.foreach { i=>
        process(i,check)
        if (i+1)%64==0 || i+1==x.length then onPhase(PhaseProgress("resample_normalize",Some(i+1L),Some(x.length.toLong),"series"))
      }
      progress(s"Prepared ${x.length}/${x.length} series")
    else
      var completed=0;var completedSeries=0L
      StageActors.run(batches,workers,check,index=>{
        completed+=1
        completedSeries+=math.min(64,x.length-index*64)
        onPhase(PhaseProgress("resample_normalize",Some(completedSeries),Some(x.length.toLong),"series"))
        if completed==batches || completed%math.max(1,batches/100)==0 then progress(s"Prepared $completed/$batches batches")
      }) { (batch,guard)=>
        val start=batch*64
        (start until math.min(x.length,start+64)).foreach(i=>process(i,guard))
      }
    check()
    Prepared(dataset,x,means,stds)
