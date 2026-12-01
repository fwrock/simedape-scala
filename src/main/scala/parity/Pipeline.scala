package org.interscity.htc.parity

import spray.json.*
import Json.*
import java.nio.file.{Files,Path}
import java.util.concurrent.CancellationException
import scala.collection.mutable
import scala.util.{Using,control,Try,Success,Failure}
import scala.jdk.CollectionConverters.*

final case class StageRequest(name: String,params: JsObject=Json.empty)

/** Native pipeline state. Large series stay in primitive buffers; variant outputs are streamed to disk. */
final class Pipeline(val config: RunConfig,val output: Path,val input: Option[Path]=None,
  log: String=>Unit=_=>(),check: ()=>Unit=()=>(),recovery: Option[TrainingRecovery]=None):
  Files.createDirectories(output)
  @volatile private var telemetry: Option[RunTelemetry]=None
  private def report(update: PhaseProgress): Unit = telemetry.foreach(_.phase(update))
  private def describe(fields: (String,JsValue)*): Unit = telemetry.foreach(_.details(obj(fields*)))
  private val checkpoints=new ProcessedCheckpoints(output)
  private var trainingRun=false
  private var saveProcessed=false
  private var snapshotSelection=false
  private var selectionNeedsValues=false
  private var inferenceRun=false
  private var inferenceNeedsPca=true
  private var skipBaselinePreparation=false
  private var validateReferenceRoads=false
  private var baselineSummary: Option[(Int,Int)]=None
  private def cachedProgress(phase: String)(done: Int,total: Int): Unit = report(PhaseProgress(phase,Some(done.toLong),Some(total.toLong),"series"))
  private var dataset: Option[Dataset]=None
  private var prepared: Option[Prepared]=None
  private var trained: Option[TrainedModel]=None
  private var lastCheckpoint: Option[(TrainedModel,Path,Long,java.nio.file.attribute.FileTime)]=None
  private var experiment: Option[JsObject]=None
  private val estimates=mutable.LinkedHashMap.empty[String,Path]
  private val clickhouseReads=mutable.ArrayBuffer.empty[JsValue]
  private def path(name: String): Path = Json.safe(output,if name.endsWith(".json") then name else name+".json")
  private def save(name: String,value: JsValue): Unit = Json.write(path(name),value)
  private def read(name: String): JsValue = Selection.read(path(name))
  private def loadData(location: String=""): Dataset =
    check()
    Sources.load(config,location,progress=message=>{check();log(message)},onRead=stats=>{
      describe("clickhouse_read"->stats.json)
      clickhouseReads+=stats.json;save("clickhouse_reads",JsArray(clickhouseReads.toVector))
    },check=check,onPhase=report)
  private def prepareData(data: Dataset,size: Int,interpolation: String="tslearn"): Prepared =
    Sources.prepare(data,size,interpolation,check=check,progress=log,onPhase=report)
  private def getData: Dataset = dataset.getOrElse {val data=loadData();dataset=Some(data);data}
  private def getPrepared: Prepared = prepared.getOrElse {
    val data=getData;val p=prepareData(data,trained.map(_.length).getOrElse(data.maxSize));prepared=Some(p);p
  }
  def model: TrainedModel = trained.getOrElse {
    val base=input.getOrElse(output)
    val ref=if Files.isDirectory(base) then new ProcessedCheckpoints(base).modelReference else None
    val file=if Files.isRegularFile(base) then base else if ref.nonEmpty then Path.of(ref.get.field("path").text()) else
      Using.resource(Files.list(base))(_.iterator().asScala.filter(_.toString.endsWith(".simedape")).toVector.sortBy(p=>(if p.getFileName.toString=="model.simedape" then 0 else 1,p.toString)).headOption.getOrElse(throw IllegalArgumentException(s"No portable model in $base")))
    report(PhaseProgress("model_load",details=obj("file"->JsString(file.toString)),restart=true))
    log(s"Loading model components from $file")
    val loaded=ModelIO.read(file,includeVehicles = !inferenceRun,includeReport = !inferenceRun,includePca = !inferenceRun || inferenceNeedsPca)
    describe("model_components"->obj("vehicle_memberships"->JsBoolean(!inferenceRun),"report_arrays"->JsBoolean(!inferenceRun),"pca"->JsBoolean(!inferenceRun || inferenceNeedsPca)))
    require(loaded.config.field("intervals").field("observation_mode").text("events")==config.window.observationMode,
      "Occupancy observation mode differs from the trained model; select the saved mode or train a new model")
    val missing=if inferenceRun then Pipeline.missingRoads(loaded) else Vector.empty
    val configuredMetadata=config.streetInfoSource=="clickhouse" || config.streetInfo.trim.nonEmpty
    val supplemented=if inferenceRun && (missing.nonEmpty || configuredMetadata) then
      report(PhaseProgress("road_metadata",details=obj("missing_roads"->JsNumber(missing.size)),restart=true))
      if missing.nonEmpty then log(s"Model is missing metadata for ${missing.size} roads; checking the configured street metadata source")
      val provided=Sources.roads(config)
      val corrected=loaded.roads.count((id,road)=>provided.get(id).exists(_!=road))
      log(s"Configured road catalogue: ${provided.size} entries; $corrected saved entries overridden in memory; training snapshot is unchanged")
      loaded.copy(roads=loaded.roads++provided)
    else loaded
    if inferenceRun then Pipeline.requireRoads(supplemented)
    val saved=if supplemented.roads.nonEmpty || snapshotSelection then supplemented else supplemented.copy(roads=Sources.roads(config))
    val m=recovery.filter(_.reuseModel).fold(saved) { r=>saved.copy(dtw=if r.keepDtw then r.dtwSource.orElse(saved.dtw) else None,pca=if r.keepPca then saved.pca else Map.empty) }
    recovery.flatMap(_.dtwSource).foreach { folder=>
      log(s"Loading completed DTW archives from $folder; path calculation is skipped")
      DtwArtifacts.verify(folder,m,config.precision,check)
    }
    trained=Some(m);m
  }
  private def checkpoint(): Unit =
    report(PhaseProgress("model_checkpoint",details=obj("format"->JsString("simedape")),restart=true))
    describe("storage"->Storage.preflight(output))
    log(s"Writing model checkpoint: ${output.resolve("model.simedape").toAbsolutePath}")
    val destination=output.resolve("model.simedape").toAbsolutePath.normalize()
    val saved=model
    ModelIO.write(destination,saved)
    lastCheckpoint=Some((saved,destination,Files.size(destination),Files.getLastModifiedTime(destination)))
    if trainingRun then checkpoints.recordModel(model)
    describe("model_bytes"->JsNumber(Files.size(output.resolve("model.simedape"))))
  private def clusteringJson(m: TrainedModel): JsObject = obj("number_of_clusters"->JsNumber(m.clusters.count),"clusters"->ints(m.clusters.labels.toVector),
    "centroids"->JsObject(m.clusters.centroids.indices.map(k=>k.toString->arr(m.clusters.centroids(k).toVector)).toMap),
    "mean"->JsArray(m.means.toVector.map(n=>JsArray(JsArray(num(n))))),"standard_deviation"->JsArray(m.stds.toVector.map(n=>JsArray(JsArray(num(n))))),
    "time_series_by_cluster"->JsObject((0 until m.clusters.count).map(k=>k.toString->JsNumber(m.clusters.members(k).length)).toMap))

  /** Load the partial only once; one preparation per interpolation/size group, bounded active variants. */
  def variants(keys: Vector[String],location: String,percentage: Double,prefix: String,workers: Int=ActorRuntime.workers("SIMEDAPE_ESTIMATION_WORKERS"))(result: (Variant,Path)=>Unit=(_,_)=>()): JsObject =
    require(workers>=1 && workers<=256,"workers must be in [1,256]")
    val m=model;val statuses=mutable.LinkedHashMap.empty[String,JsValue]
    var lastProgressLog=0L;var lastProgressContext=""
    def estimationProgress(update: PhaseProgress): Unit = synchronized {
      report(update)
      val context=update.name+update.details.compactPrint
      val now=System.nanoTime()
      if context!=lastProgressContext || update.completed.exists(c=>update.total.contains(c)) || now-lastProgressLog>=10000000000L then
        lastProgressLog=now;lastProgressContext=context
        val work=update.completed.map(c=>s" $c/${update.total.map(_.toString).getOrElse("?")} ${update.unit}").getOrElse("")
        log(s"${update.name}:$work; ${update.details.compactPrint}")
    }
    def groupProgress(index: Int,total: Int,details: JsObject): Unit =
      describe("estimation_progress"->JsObject(details.fields++Map("group"->JsNumber(index+1),"groups"->JsNumber(total),
        "finished_variants"->JsNumber(statuses.size),"selected_variants"->JsNumber(keys.distinct.size))))
    val entries: Vector[Variant]=keys.distinct.flatMap { key=>
      try Some(Variants.get(key))
      catch case _: IllegalArgumentException=>
        statuses(key)=obj("ok"->JsBoolean(false),"error"->JsString("variação desconhecida"))
        None
    }
    val needsPartial=entries.exists(v=>v.family!="pca_delta" || v.method!="base")
    val empty=Dataset(Vector.empty,m.roads,Map.empty,"")
    val loaded: Either[Throwable,Dataset]=try Right(if !needsPartial then empty else if location.isEmpty || Set("training","100%")(location.trim.toLowerCase) then getData else loadData(location))
      catch case control.NonFatal(e)=>{check();Left(e)}
    val partial=loaded.getOrElse(empty)
    val runnable=entries.filter { v=>
      if loaded.isLeft && !(v.family=="pca_delta" && v.method=="base") then
        statuses(v.key)=obj("ok"->JsBoolean(false),"error"->JsString(loaded.swap.toOption.get.toString));false
      else true
    }
    val groups=runnable.groupBy(v=>if v.family=="pca_delta" && v.method=="base" then (0,"linear") else Estimator.preparationKey(v,m,partial)).toVector.sortBy(_._1)
    val cacheFolder=Path.of(sys.env.get("SIMEDAPE_PATH_CACHE_DIR").map(_.trim).filter(_.nonEmpty).getOrElse(output.toString))
    val cache=new DtwPathCache(cacheFolder)
    Using.resource(cache) { _=>try ActorRuntime.scoped { _=>
      groups.zipWithIndex.foreach { case ((key,group),groupIndex)=>
        val context=obj("interpolation"->JsString(key._2),"series_length"->JsNumber(key._1),"variants"->strings(group.map(_.key)))
        groupProgress(groupIndex,groups.size,context)
        log(s"Estimation group ${groupIndex+1}/${groups.size}: ${group.map(_.key).mkString(", ")}; interpolation=${key._2}; series_length=${key._1}")
        try
          check()
          val prep=if key._1==0 then Prepared(partial,Array.empty,Array.empty,Array.empty) else prepareData(partial,key._1,key._2)
          val dtw=group.filter(_.family=="dtw")
          val work=(if dtw.nonEmpty then Vector(dtw) else Vector.empty)++group.filter(_.family!="dtw").map(Vector(_))
          // DTW methods share decompression and translation; other variants share immutable preparation buffers.
          val outcomes=new Array[Try[JsObject]](work.size)
          val pcaDone=new java.util.concurrent.atomic.AtomicLong()
          val pcaTotal=group.count(_.family!="dtw").toLong*m.size
          StageActors.run(work.size,workers,check,index=>{
            check()
            outcomes(index) match
              case Success(status)=>
                work(index).foreach { v=>
                  statuses(v.key)=status;val file=path(s"${prefix}_${v.key}");estimates(v.key)=file;result(v,file);log(s"${v.key}: completed")
                }
              case Failure(error)=>
                work(index).foreach { v=>statuses(v.key)=obj("ok"->JsBoolean(false),"error"->JsString(error.toString));log(s"${v.key}: $error") }
            groupProgress(groupIndex,groups.size,context)
          }) { (index,guard)=>
            val vs=work(index)
            val outcome=Try {
              guard();val started=System.nanoTime()
              estimationProgress(PhaseProgress("estimation_reconstruct",details=obj("variants"->strings(vs.map(_.key)),"interpolation"->JsString(key._2)),restart=true))
              val sinks=mutable.LinkedHashMap.empty[String,MetricSink]
              try
                vs.foreach(v=>sinks(v.key)=new MetricSink(path(s"${prefix}_${v.key}"),m.roads))
                val missing=if vs.head.family=="dtw" then Estimator.dtwBatch(m,prep,vs,percentage,guard,estimationProgress,reuseOutput=true,pathCache=Some(cache))((v,label,values)=>{guard();sinks(v.key).append(label,values)})
                else
                  var previous=0L
                  Estimator.estimate(m,prep,vs.head,percentage,guard,(done,_)=>synchronized {
                    val total=pcaDone.addAndGet(done-previous);previous=done
                    estimationProgress(PhaseProgress("estimation_reconstruct",Some(total),Some(pcaTotal),"series",context))
                  })((label,values)=>{guard();sinks(vs.head.key).append(label,values)})
                vs.foreach { v=>
                  guard()
                  estimationProgress(PhaseProgress("estimation_write",details=obj("variant"->JsString(v.key)),restart=true))
                  sinks(v.key).finish(missing,v.family=="dtw",progress=(done,total)=>{
                    guard();estimationProgress(PhaseProgress("estimation_write",Some(done),Some(total),"columns",obj("variant"->JsString(v.key))))
                  })
                }
              finally
                estimationProgress(PhaseProgress("estimation_cleanup",details=obj("variants"->strings(vs.map(_.key))),restart=true))
                sinks.values.foreach(_.close())
              obj("ok"->JsBoolean(true),"seconds"->num(math.rint((System.nanoTime()-started)/1e7)/100))
            }
            outcome match
              case Failure(error: CancellationException)=>throw error
              case _=>outcomes(index)=outcome
          }
          describe("dtw_cache"->cache.stats)
          log(s"DTW cache: ${cache.stats.compactPrint}")
          estimationProgress(PhaseProgress("estimation_group",Some(group.size.toLong),Some(group.size.toLong),"variants",context,restart=true))
        catch
          case error: CancellationException=>throw error
          case control.NonFatal(e)=>
            check()
            group.foreach { v=>statuses(v.key)=obj("ok"->JsBoolean(false),"error"->JsString(e.toString));log(s"${v.key}: $e") }
      }
    } finally estimationProgress(PhaseProgress("estimation_cleanup",details=obj("resource"->JsString("DTW cache")),restart=true))
    }
    describe("dtw_cache"->cache.stats)
    val status=JsObject(statuses.toMap);save("variants_status",status)
    require(statuses.isEmpty || statuses.values.exists(_.field("ok").bool()),"No estimation variant completed; see variants_status.json")
    status

  def execute(request: StageRequest): Unit =
    val p=request.params
    def text(key: String,default: String): String = p.field(key,JsString(default)).text()
    def names(key: String,default: Vector[String]): Vector[String] = p.field(key,strings(default)).names
    def dest(default: String): String = text("output_file",default)
    request.name match
      case "data_load" if skipBaselinePreparation=>
        model;log("Inference uses the saved model and explicit partial; baseline source ingestion is skipped")
      case "process_dataset" if skipBaselinePreparation=>
        log("Inference does not require baseline normalization; preprocessing is skipped")
      case "data_load" if snapshotSelection && !selectionNeedsValues=>
        val m=model
        log(s"Using ${m.labels.size} saved model memberships; source ingestion is skipped for selection")
      case "process_dataset" if snapshotSelection && !selectionNeedsValues=>
        log("Selection uses saved model identities and memberships; normalization is skipped")
      case "data_load"=>
        dataset=Some(if recovery.exists(_.reuseDataset) then
          log("Restoring saved loaded-data checkpoint; source ingestion is skipped")
          checkpoints.loadDataset(checkpoints.dataset(config).getOrElse(throw IllegalArgumentException("Loaded-data checkpoint is no longer available")),check,cachedProgress("restore_dataset"))
        else if snapshotSelection || inferenceRun then
          val savedConfig=if snapshotSelection then RunConfig(model.config) else config
          val cached=input.filter(Files.isDirectory(_)).map(new ProcessedCheckpoints(_))
          cached.flatMap(c=>c.dataset(savedConfig).map { ref=>
            log("Restoring the snapshot's compatible dataset checkpoint; source ingestion is skipped")
            c.loadDataset(ref,check,cachedProgress("restore_dataset"))
          }).getOrElse(loadData())
        else loadData())
        prepared=None
        if snapshotSelection then
          require(getData.series.map(_.label)==model.labels,
            "Selection baseline differs from the trained model; use its saved data checkpoint or restore the original baseline")
        if saveProcessed && !recovery.exists(_.reuseDataset) then
          log("Saving loaded-data checkpoint for recovery")
          checkpoints.saveDataset(getData,config,check,cachedProgress("save_dataset"))
        recovery.filter(r=>r.reuseModel && !r.reuseDataset).foreach { r=>
          val expected=r.modelReference.map(_.field("dataset_sha256")).getOrElse(JsNull)
          if expected!=JsNull then
            log("Verifying reloaded baseline against the saved clustering checkpoint")
            val actual=checkpoints.dataset(config).map(_.field("sha256").text()).getOrElse(checkpoints.datasetDigest(getData,check,cachedProgress("verify_dataset")))
            require(actual==expected.text(),"Baseline data changed since the model checkpoint; restart from clustering")
        }
        describe("n_series"->JsNumber(getData.series.size),"max_size"->JsNumber(getData.maxSize),"road_count"->JsNumber(getData.roads.size),
          "raw_value_bytes"->JsNumber(getData.series.iterator.map(_.values.length.toLong*8).sum))
        log(s"Loaded ${getData.series.size} series; max_size=${getData.maxSize}")
      case "process_dataset"=>
        if recovery.exists(_.reuseModel) || snapshotSelection then model
        prepared=Some(if recovery.exists(_.reusePrepared) then
          log("Restoring saved normalized-data checkpoint; preprocessing is skipped")
          checkpoints.loadPrepared(checkpoints.prepared(config).getOrElse(throw IllegalArgumentException("Normalized-data checkpoint is no longer available")),getData,check,cachedProgress("restore_prepared"))
        else if snapshotSelection || inferenceRun then
          val savedConfig=if snapshotSelection then RunConfig(model.config) else config
          val cached=input.filter(Files.isDirectory(_)).map(new ProcessedCheckpoints(_))
          cached.flatMap(c=>c.prepared(savedConfig).map { ref=>
            log("Restoring the snapshot's compatible normalized checkpoint; preprocessing is skipped")
            c.loadPrepared(ref,getData,check,cachedProgress("restore_prepared"))
          }).getOrElse(prepareData(getData,if snapshotSelection then model.length else trained.map(_.length).getOrElse(getData.maxSize)))
        else prepareData(getData,trained.map(_.length).getOrElse(getData.maxSize)))
        if recovery.exists(_.reuseModel) || snapshotSelection then
          require(getPrepared.dataset.series.map(_.label)==model.labels && getPrepared.normalized.forall(_.length==model.length),"Baseline series differ from the model checkpoint; restart from clustering")
          require(getPrepared.means.sameElements(model.means) && getPrepared.stds.sameElements(model.stds),"Baseline normalization differs from the model checkpoint; restart from clustering")
        if saveProcessed && !recovery.exists(_.reusePrepared) then
          log("Saving normalized-data checkpoint for recovery")
          checkpoints.savePrepared(getPrepared,config,check,cachedProgress("save_prepared"))
        describe("n_series"->JsNumber(getPrepared.normalized.length),"series_length"->JsNumber(getPrepared.normalized(0).length),
          "normalized_value_bytes"->JsNumber(getPrepared.normalized.length.toLong*getPrepared.normalized(0).length*8))
        log(s"Prepared ${getPrepared.normalized.length} series; samples_per_series=${getPrepared.normalized(0).length}")
      case "clustering"=>
        describe("n_series"->JsNumber(getPrepared.normalized.length),"series_length"->JsNumber(getPrepared.normalized(0).length),
          "clustering_length"->JsNumber(if config.clusteringSize>0 then math.min(config.clusteringSize,getPrepared.normalized(0).length) else getPrepared.normalized(0).length),
          "requested_clusters"->JsNumber(config.clusters),"max_iterations"->JsNumber(config.iterations),"workers"->JsNumber(1))
        trained=Some(Training.cluster(getPrepared,config,log,check,onPhase=report))
        describe("occupied_clusters"->JsNumber(model.clusters.count))
        checkpoint()
        if config.json.field("compact_model").bool(true) then
          log("Compact model checkpoint saved; duplicate clustering arrays and labels are not exported as JSON")
        else
          report(PhaseProgress("legacy_json_export"))
          save(config.clustering.field("output_file",JsString("clustering")).text(),clusteringJson(model));save("time_series_labels",strings(model.labels))
          save("street_series_vehicles",JsArray(model.vehicles.map(strings)))
          for k<-0 until model.clusters.count do
            Using.resource(Files.newBufferedWriter(path(s"dataset_cluster_$k"))) { writer=>
              writer.write('[')
              model.clusters.members(k).zipWithIndex.foreach { (i,index)=>
                if index>0 then writer.write(',')
                writer.write('[')
                getPrepared.normalized(i).zipWithIndex.foreach { (value,j)=>if j>0 then writer.write(',');writer.write("["+num(value).compactPrint+"]") }
                writer.write(']')
              };writer.write(']')
            }
      case "simulation_points"=>
        val m=model;val points=m.clusters.simulationPoints.toVector
        report(PhaseProgress("export_representatives",Some(0),Some(points.size.toLong),"clusters"))
        describe("representatives"->JsNumber(points.size))
        save("simulation_points_indexs",ints(points));save("simulation_points_labels",strings(points.map(m.labels)))
        if !config.json.field("compact_model").bool(true) then
          save("time_series_labels_indexs",ints(m.labels.indices))
          save("simulation_points_vehicles",m.simulationPointVehicles)
          save("clustering_vehicles",JsObject((0 until m.clusters.count).map(k=>k.toString->strings(m.clusters.members(k).flatMap(m.vehicles).distinct.sorted.toVector)).toMap))
        report(PhaseProgress("export_representatives",Some(points.size.toLong),Some(points.size.toLong),"clusters"))
      case "warping_paths"=>
        if p.field("load_from_disk").bool() then require(model.dtw.nonEmpty,"No trained DTW paths")
        else
          val settings=JsObject(config.json.field("warping_paths",empty).asJsObject.fields++p.fields)
          val requested=settings.field("n_jobs").int(0)
          val workers=if requested==0 then ActorRuntime.defaultBudget else requested
          trained=Some(Training.warping(model,getPrepared,output.resolve("warping_paths"),workers,config.precision,log,check,onPhase=report,
            algorithm=settings.field("algorithm").text("exact"),radius=settings.field("radius").int(1),batchSize=settings.field("batch_size").int(16)));checkpoint()
          if !config.json.field("compact_model").bool(true) then
            for k<-0 until model.clusters.count do
              Using.resource(ModelIO.paths(model.dtw.get,k)) { paths=>
                Using.resource(Files.newBufferedWriter(output.resolve("warping_paths").resolve(s"cluster_$k.json"))) { writer=>
                  writer.write('{')
                  for i<-0 until paths.size do
                    if i>0 then writer.write(',')
                    writer.write(JsString(i.toString).compactPrint+":")
                    writer.write(JsArray(paths.path(i).toVector.map(s=>JsArray(JsNumber(s.i),JsNumber(s.j),num(s.cost),JsNumber(if s.descending then 1 else 0)))).compactPrint)
                  writer.write('}')
                }
              }
      case "dtw_diagnostics"=>
        require(model.dtw.nonEmpty,"No saved DTW archives")
        trained=Some(Training.diagnostics(model,log,check,report))
        checkpoint()
      case "pca_train"=>
        if p.field("load_from_disk").bool() then
          val file=input.filter(Files.isDirectory(_)).getOrElse(output).resolve(text("models_file","pca_models")+".simedape")
          if Files.isRegularFile(file) then trained=Some(ModelIO.read(file))
          require(model.pca.nonEmpty,"No trained PCA models")
          if p.field("centering")!=JsNull || config.json.field("pca_training").field("centering")!=JsNull then
            require(PcaSelection.stage(config,p).centering==PcaSelection.read(model.config.field("pca_training")).centering,
              "Saved PCA centering differs from the requested origin; refit PCA instead of loading it from disk")
        else
          val selection=PcaSelection.stage(config,p)
          val components=selection.components
          val original=model;val signature=DtwArtifacts.signature(original)
          val folder=output.resolve(".checkpoints/pca")
          val source=recovery.map(_.source.resolve(".checkpoints/pca")).getOrElse(folder)
          val forced=recovery.exists(r=>Set("data_load","process_dataset","clustering","warping_paths","pca_train")(r.from))
          val recovered=if forced then Map.empty[Int,PCACluster] else PcaArtifacts.load(source,original,components,signature,check,Some(selection))
          trained=Some(Training.pca(original,getPrepared,components,log,check=check,onPhase=report,recovered=recovered,onCluster=(k,fitted)=>{
            log(s"Saving PCA cluster ${k+1}/${original.clusters.count} checkpoint")
            PcaArtifacts.save(folder,original,components,k,fitted,signature,check,Some(selection))
          },varianceTarget=selection.target,centering=selection.centering));checkpoint()
          ModelIO.snapshot(output.resolve("model.simedape"),Json.safe(output,text("models_file","pca_models")+".simedape"))
      case "model_export"=>
        report(PhaseProgress("write_model",details=obj("format"->JsString("simedape"))))
        val destination=Json.safe(output,dest("model.simedape"))
        val current=model
        val reusable=lastCheckpoint.exists { (saved,file,size,modified)=>
          (saved eq current) && destination.toAbsolutePath.normalize()==file && p.field("include_vehicles").bool(true) &&
            Files.isRegularFile(file) && Files.size(file)==size && Files.getLastModifiedTime(file)==modified
        }
        if reusable then log("Reusing the current complete model checkpoint; identical portable arrays are not recompressed")
        else ModelIO.write(destination,current,p.field("include_vehicles").bool(true))
        describe("reused_model_checkpoint"->JsBoolean(reusable))
        if trainingRun && destination==output.resolve("model.simedape") then checkpoints.recordModel(model)
        describe("model_bytes"->JsNumber(Files.size(destination)))
        report(PhaseProgress("cleanup_parts"))
        if !p.field("keep_parts").bool() then
          model.dtw.filter(Files.isDirectory(_)).filter(_.toAbsolutePath.normalize()==output.resolve("warping_paths").toAbsolutePath.normalize()).foreach { folder=>
            Using.resource(Files.list(folder))(_.iterator().asScala.filter(_.getFileName.toString.matches("cluster_[0-9]+\\.wpz")).foreach(Files.delete(_)))
            trained=Some(model.copy(dtw=Some(destination)))
          }
      case "scenario_metrics"=>
        Pipeline.requireDatasetRoads(getData,config)
        val base=getPrepared;val reference=text("reference_dir","")
        val data=if reference.isEmpty then base else prepareData(loadData(reference),base.normalized(0).length)
        val labels=if reference.isEmpty then data.dataset.series.map(_.label) else getData.series.map(_.label).filter(data.dataset.index.contains)
        require(labels.nonEmpty,"Reference has no series in common with the training scenario")
        Using.resource(new MetricSink(path(dest("new_simulation")),getData.roads)) { sink=>
          labels.foreach { label=>check();sink.append(label,data.raw(data.dataset.index(label))) }
          val modes=config.json.field("transport_modes",strings(Vector("car"))).names
          val scalars=if modes.size<=1 then Json.empty else
            val counts=labels.map(l=>data.raw(data.dataset.index(l)).sum/data.normalized(0).length)
            val total=counts.sum
            JsObject(modes.zipWithIndex.flatMap { (mode,i)=>
              val count=if i==0 then total else 0.0
              Vector(s"avg_travel_time_$mode"->num(if i==0 && counts.nonEmpty then total/counts.size else 0),s"throughput_$mode"->num(count),s"modal_split_$mode"->num(if total>0 then math.rint(count/total*1e6)/1e6 else 0))
            }.toMap)
          sink.finish(Missing(),false,includeSeries=false,scalars=scalars)
        }
      case "estimation"=>variants(names("methods",Vector("avg")),text("second_scenario_dir",""),p.field("percentage_sample").number(100),text("output_prefix","result"))()
      case "estimation_variants"=>
        val selected=names("variants",Vector("avg","base","sample","wavg"))
        variants(if selected==Vector("all") then Variants.catalog.map(_.key) else selected,text("second_scenario_dir",""),p.field("percentage_sample").number(100),text("output_prefix","result"),p.field("workers").int(ActorRuntime.workers("SIMEDAPE_ESTIMATION_WORKERS")))()
      case "pca_estimation"=>
        if model.pca.isEmpty then
          val file=input.filter(Files.isDirectory(_)).getOrElse(output).resolve(text("models_file","pca_models")+".simedape")
          val loaded=ModelIO.read(file)
          require(loaded.config.field("intervals").field("observation_mode").text("events")==config.window.observationMode,
            "Occupancy observation mode differs from the trained model; select the saved mode or train a new model")
          require(loaded.labels==model.labels,"PCA models and clustering do not align")
          trained=Some(model.copy(pca=loaded.pca))
        val mode=if p.field("use_sp")!=JsNull then (if p.field("use_sp").bool() then "sp" else "ind") else text("mode","sp")
        require(Set("sp","ind","stretched")(mode),"Invalid PCA mode")
        val location=text("second_scenario_dir","")
        val m=model
        val data=if location.isEmpty then getData else loadData(location)
        val prepared=prepareData(data,m.length)
        StageActors.one(check) { guard=>
          Using.resource(new MetricSink(path(dest("result_pca")),m.roads)) { sink=>
            val missing=Estimator.standalonePCA(m,prepared,mode,guard)((label,values)=>{guard();sink.append(label,values)})
            guard();sink.finish(missing,false)
          }
        }
      case "compare"=>
        var lastLog=0L;var lastOperation=""
        def compareProgress(update: PhaseProgress): Unit =
          check();report(update)
          val now=System.nanoTime()
          if update.name!=lastOperation || update.completed.exists(update.total.contains) || now-lastLog>=10000000000L then
            lastLog=now;lastOperation=update.name
            val work=update.completed.map(c=>s" $c/${update.total.map(_.toString).getOrElse("?")} ${update.unit}").getOrElse("")
            log(s"${update.name}:$work; ${update.details.compactPrint}")
        val realFile=text("real_file","new_simulation");val prefix=text("output_prefix","compare")
        compareProgress(PhaseProgress("compare_reference",details=obj("file"->JsString(realFile)),restart=true))
        val real=read(realFile)
        val files=names("estimated_files",Vector("result_avg")).filter(f=>Files.isRegularFile(path(f)))
        compareProgress(PhaseProgress("compare_context",details=obj("variants"->JsNumber(files.size)),restart=true))
        val context=trained.map(_.context).getOrElse(empty)
        val results=files.zipWithIndex.map { (file,index)=>
          val key=file.stripPrefix("result_")
          val details=obj("variant"->JsString(key),"file"->JsString(file),"variant_index"->JsNumber(index+1),"variants"->JsNumber(files.size))
          def update(event: PhaseProgress): Unit = compareProgress(event.copy(details=JsObject(details.fields++event.details.fields)))
          describe("comparison_progress"->obj("finished_variants"->JsNumber(index),"selected_variants"->JsNumber(files.size),"variant"->JsString(key)))
          update(PhaseProgress("compare_read",details=obj("file_bytes"->JsNumber(Files.size(path(file)))),restart=true))
          val estimated=read(file)
          val comparison=Metrics.compare(real,estimated,key,context,onPhase=update,check=check)
          update(PhaseProgress("compare_write",restart=true))
          save(s"${prefix}_$key",comparison)
          describe("comparison_progress"->obj("finished_variants"->JsNumber(index+1),"selected_variants"->JsNumber(files.size),"variant"->JsString(key)))
          update(PhaseProgress("compare_variants",Some(index+1L),Some(files.size.toLong),"variants",restart=true))
          key->JsObject(comparison.fields-"specific")
        }.toMap
        if results.nonEmpty then
          compareProgress(PhaseProgress("compare_summary",restart=true))
          save(s"${prefix}_summary",JsObject(results))
          if p.field("generate_plots").bool(true) then
            Reports.savePlots(output,prefix,title=config.name,onPhase=compareProgress)
      case "sweep"=>
        val prefix=text("output_prefix","sweep");val real=read(text("real_file","new_simulation"))
        val requested=names("variants",Vector.empty)
        val keys=if requested.nonEmpty then (if requested==Vector("all") then Variants.catalog.map(_.key) else requested) else
          Variants.catalog.filter(v=>(v.family=="dtw" && names("methods",Vector("avg","base","sample","wavg")).contains(v.method)) || (v.family!="dtw" && p.field("include_pca").bool())).map(_.key)
        val summaries=p.field("scenarios").values.zipWithIndex.map { (scenario,index)=>
          val label=scenario.field("label",JsString(s"scenario_${index+1}")).text();val key=label.replace("%","p").replace(" ","_")
          val methods=mutable.LinkedHashMap.empty[String,JsValue]
          variants(keys,scenario.field("dir").text(),scenario.field("percentage").number(100),s"${prefix}_$key") { (v,file)=>
            methods(v.key)=Metrics.compare(real,Selection.read(file),s"${v.key}@$label")
          }
          save(s"${prefix}_compare_$key",JsObject(methods.toMap.map((k,v)=>k->JsObject(v.asJsObject.fields-"label"))))
          if p.field("generate_plots").bool(true) && methods.nonEmpty then
            val comparisonPrefix=s"${prefix}_compare_$key"
            methods.foreach((method,value)=>save(s"${comparisonPrefix}_$method",value))
            save(s"${comparisonPrefix}_summary",JsObject(methods.toMap.map((k,v)=>k->JsObject(v.asJsObject.fields-"specific"))))
          val stats=methods.toMap.map { (k,v)=>
            val per=v.field("per_series_error").asJsObject.fields
            k->obj("coverage_pct"->v.field("coverage_pct"),"mape"->JsObject(per.map((metric,s)=>metric->s.field("mape"))),
              "wape"->JsObject(per.keys.map(m=>m->v.field("robust").field(m).field("wape")).toMap),"error_pct"->v.field("aggregate").field("error_pct"))
          }
          obj("label"->JsString(label),"percentage"->scenario.field("percentage",JsNumber(100)),"methods"->JsObject(stats))
        }
        save(s"${prefix}_summary",obj("scenarios"->JsArray(summaries)))
        if p.field("generate_plots").bool(true) then summaries.foreach { scenario=>
          val key=scenario.field("label").text().replace("%","p").replace(" ","_")
          if scenario.field("methods").asJsObject.fields.nonEmpty then Reports.savePlots(output,s"${prefix}_compare_$key",sweep=prefix,title=config.name)
        }
      case "selection"=>
        val m=if input.nonEmpty || trained.nonEmpty then Some(model) else None
        val data=if m.isEmpty then Some(getData) else None
        val strategy=text("strategy","random");val unitFile=text("unit_map_file","")
        val mapping=if unitFile.isEmpty then None else Some(Selection.unitMap(Path.of(unitFile)))
        val vehicles=m.map(_.vehicles).getOrElse(data.get.series.map(_.vehicles))
        val labels=m.map(_.labels).getOrElse(data.get.series.map(_.label))
        describe("n_series"->JsNumber(labels.size),"membership_source"->JsString(if m.nonEmpty then "trained_model" else "dataset"))
        log(s"Selecting from ${labels.size} series with ${if m.nonEmpty then "saved model" else "loaded dataset"} memberships")
        val u=Selection.universe(vehicles,labels,m.map(_.clusters.labels.toVector).getOrElse(Vector.fill(labels.size)(-1)),mapping,text("unit_kind",if mapping.nonEmpty then "person" else "vehicle"))
        val sp=if Selection.spStrategies(strategy) then m.getOrElse(throw IllegalArgumentException("Simulation points required")).clusters.simulationPoints.toVector else Vector.empty
        if strategy=="centroid_nearest" then
          require(getData.series.map(_.label)==model.labels,"Selection baseline differs from the trained model; restore its saved data checkpoint")
          require(getPrepared.means.sameElements(model.means) && getPrepared.stds.sameElements(model.stds),"Selection baseline normalization differs from the trained model")
        val distances=if strategy!="centroid_nearest" then Vector.empty else getPrepared.normalized.indices.map(i=>getPrepared.normalized(i).zip(m.get.clusters.centroids(m.get.clusters.labels(i))).map((a,b)=>math.abs(a-b)).sum).toVector
        val topology=if !strategy.startsWith("topology_") then Map.empty[String,Set[String]] else Selection.topology(Path.of(text("topology_file","")))
        val decisions=if text("decisions_file","").isEmpty then Map.empty[String,Vector[JsValue]] else Selection.decisions(Path.of(text("decisions_file","")))
        save(dest("selection"),Selection.manifest(u,config.name,p,sp,distances,topology,decisions))
      case "selective_instantiation"=>save(dest("selective_instances"),Selection.selective(model,config.name,p.field("include_buffer_ratio").number(.1)))
      case "multivariable_experiment"=>
        experiment=Some(experiments.ExperimentRunner.run(p.field("experiment_config").asJsObject,Path.of(text("base_dir",".")).toAbsolutePath,output,log,check))
      case other=>throw IllegalArgumentException(s"Unknown stage: $other")

  def run(stages: Vector[StageRequest],progress: JsObject=>Unit=_=>()): JsObject = ActorRuntime.scoped { runtime=>
    Pipeline.validate(stages)
    snapshotSelection=input.nonEmpty && stages.exists(_.name=="selection") && stages.forall(s=>Set("data_load","process_dataset","selection")(s.name))
    selectionNeedsValues=stages.exists(s=>s.name=="selection" && s.params.field("strategy").text("random")=="centroid_nearest")
    trainingRun=recovery.nonEmpty || Pipeline.isTrainingRun(stages,config.json.field("checkpoint_data").bool())
    inferenceRun=recovery.isEmpty && input.nonEmpty && Pipeline.isInferenceRun(stages)
    inferenceNeedsPca=Pipeline.needsPca(stages)
    val trainingPartial=Pipeline.usesTrainingPartial(stages)
    skipBaselinePreparation=inferenceRun && !trainingPartial && !stages.exists(_.name=="scenario_metrics")
    saveProcessed=trainingRun && config.json.field("checkpoint_data").bool(false)
    validateReferenceRoads=stages.exists(_.name=="scenario_metrics")
    def emit(event: JsObject): Unit = try progress(event) catch case control.NonFatal(_)=>()
    emit(obj("event"->JsString("pipeline_start"),"stages"->strings(stages.map(_.name))))
    val start=System.nanoTime()
    val monitor=new RunTelemetry(output,event=>emit(event))
    telemetry=Some(monitor)
    try RunActors.run(runtime,stages.size,check) { index=>
      val stage=stages(index)
      check();val started=System.nanoTime()
      emit(obj("event"->JsString("stage_start"),"index"->JsNumber(index+1),"name"->JsString(stage.name)))
      monitor.start(index+1,stage.name)
      try
        if index==0 && validateReferenceRoads && config.streetInfoSource=="csv" then
          require(config.streetInfo.trim.nonEmpty,"street_info_file is empty. Set the full scenario road CSV in HTC UI before estimating (for example /scenarios/tl_1pct_meso/streets-simedape-repaired.csv). Exporting a CSV does not update saved run configuration.")
        if index==0 || Set("clustering","pca_train","warping_paths","model_export")(stage.name) then
          report(PhaseProgress("storage_preflight"))
          val storage=Storage.preflight(output)
          describe("storage"->storage)
          log(s"Storage preflight: ${storage.compactPrint}")
        if index==0 && trainingRun then
          val methods=recovery.map(_.methods).getOrElse(Vector(Option.when(stages.exists(_.name=="warping_paths"))("dtw"),Option.when(stages.exists(_.name=="pca_train"))("pca")).flatten)
          val targets=if methods.nonEmpty then methods else Vector("dtw")
          val receiptConfig=stages.find(_.name=="pca_train").fold(config) { stage=>
            RunConfig(JsObject(config.json.fields+("pca_training"->PcaSelection.stage(config,stage.params).json)))
          }
          checkpoints.begin(receiptConfig,targets,recovery.map(r=>new ProcessedCheckpoints(r.source)),recovery.exists(_.reuseDataset),recovery.exists(_.reusePrepared),recovery.filter(_.reuseModel).flatMap(_.modelReference))
          recovery.foreach(r=>log(s"Recovery from ${r.sourceId}: reusing ${r.reused.mkString(", ")}; running ${stages.map(_.name).mkString(" → ")}"))
        execute(stage);check()
        if validateReferenceRoads && stage.name=="data_load" then Pipeline.requireDatasetRoads(getData,config)
        if inferenceRun && !trainingPartial && Set("data_load","process_dataset","scenario_metrics")(stage.name) &&
          !stages.drop(index+1).exists(s=>Set("data_load","process_dataset","scenario_metrics")(s.name)) then
          val bytes=dataset.toVector.flatMap(_.series).iterator.map(_.values.length.toLong*8).sum+
            prepared.toVector.iterator.flatMap(_.normalized.iterator).map(_.length.toLong*8).sum
          baselineSummary=dataset.map(d=>(d.series.size,d.maxSize))
          dataset=None;prepared=None
          describe("released_baseline_value_bytes"->JsNumber(bytes))
          log(s"Released baseline buffers before inference ($bytes primitive value bytes); the explicit partial is loaded separately")
        monitor.end("completed")
        emit(obj("event"->JsString("stage_end"),"index"->JsNumber(index+1),"name"->JsString(stage.name),"elapsed"->num((System.nanoTime()-started)/1e9)))
      catch case control.NonFatal(e)=>
        monitor.end(if e.isInstanceOf[CancellationException] then "cancelled" else "failed")
        emit(obj("event"->JsString("stage_failed"),"status"->JsString(if e.isInstanceOf[CancellationException] then "cancelled" else "failed"),"index"->JsNumber(index+1),"name"->JsString(stage.name),"elapsed"->num((System.nanoTime()-started)/1e9),"error"->JsString(e.toString)));throw e
    }
    finally
      monitor.close();telemetry=None
    emit(obj("event"->JsString("pipeline_end"),"elapsed"->num((System.nanoTime()-start)/1e9)))
    val summary=mutable.Map[String,JsValue]("scenario_name"->JsString(config.name),"output_dir"->JsString(output.toString),
      "execution"->obj("worker_budget"->JsNumber(runtime.budget),"coordinator"->JsString("pekko")))
    dataset.map(d=>(d.series.size,d.maxSize)).orElse(baselineSummary).foreach { (count,size)=>
      summary("n_series")=JsNumber(count);summary("max_size")=JsNumber(size)
    }
    if estimates.nonEmpty then summary("estimation_files")=JsObject(estimates.toMap.map((k,p)=>k->JsString(p.getFileName.toString)))
    experiment.foreach(value=>summary("experimental_results")=value)
    JsObject(summary.toMap)
  }

object Pipeline:
  private[parity] def requireDatasetRoads(data: Dataset,config: RunConfig): Unit =
    val required=data.series.iterator.map(_.link).toSet
    val missing=required.iterator.filterNot(data.roads.contains).toVector.sorted
    val source=if config.streetInfoSource=="csv" then s"CSV street_info_file='${config.streetInfo}'" else s"ClickHouse ${config.streetInfoTable}, simulation=${config.streetInfoSimulation}"
    require(missing.isEmpty,s"Missing road metadata for ${missing.size} of ${required.size} dataset roads; loaded ${data.roads.size} metadata entries from $source (examples: ${missing.take(10).mkString(", ")}). Reference metrics cannot silently omit these roads. Export a catalogue from the original HTC scenario's Link actors using scripts/export-simedape-streets.py; use HTC actor IDs, not original MATSim IDs.")
  private[parity] def missingRoads(model: TrainedModel): Vector[String] =
    model.missingRoadMetadata
  private[parity] def requireRoads(model: TrainedModel): Unit =
    val missing=missingRoads(model)
    require(missing.isEmpty,s"Missing road metadata for ${missing.size} model roads (examples: ${missing.take(10).mkString(", ")}). Configure street_info_file or ClickHouse street metadata for the complete training scenario before estimating; road length/capacity/freespeed cannot be invented.")
  private val trainingStages=Set("clustering","warping_paths","pca_train")
  private val dataStages=Set("data_load","process_dataset")
  private val estimationStages=Set("estimation","estimation_variants","pca_estimation","sweep")
  def isTrainingRun(stages: Vector[StageRequest],checkpointData: Boolean): Boolean =
    stages.exists(s=>trainingStages(s.name)) || (checkpointData && stages.nonEmpty && stages.forall(s=>dataStages(s.name)))
  private[parity] def isInferenceRun(stages: Vector[StageRequest]): Boolean =
    stages.exists(s=>estimationStages(s.name)) && stages.forall(s=>(dataStages++estimationStages+"scenario_metrics"+"compare")(s.name))
  private[parity] def usesTrainingPartial(stages: Vector[StageRequest]): Boolean =
    def training(value: JsValue): Boolean = Set("","training","100%")(value.text().trim.toLowerCase(java.util.Locale.ROOT))
    stages.exists { stage=>
      if stage.name=="sweep" then stage.params.field("scenarios").values.exists(row=>training(row.field("dir")))
      else estimationStages(stage.name) && training(stage.params.field("second_scenario_dir"))
    }
  private[parity] def needsPca(stages: Vector[StageRequest]): Boolean = stages.exists { stage=>
    val keys=stage.params.field("variants").names
    stage.name=="pca_estimation" || (Set("estimation_variants","sweep")(stage.name) &&
      (keys.contains("all") || Variants.catalog.exists(v=>v.family!="dtw" && keys.contains(v.key)) ||
        (stage.name=="sweep" && keys.isEmpty && stage.params.field("include_pca").bool())))
  }
  val stages: Vector[JsValue] = Using.resource(getClass.getResourceAsStream("/parity/stages.json"))(s=>new String(s.readAllBytes(),java.nio.charset.StandardCharsets.UTF_8).parseJson.values)
  val implemented: Set[String] = stages.map(_.field("name").text()).toSet
  def validate(requests: Vector[StageRequest]): Unit =
    require(requests.nonEmpty,"stages must be a nonempty list")
    requests.foreach { r=>
      require(implemented(r.name),s"Stage not yet implemented natively: ${r.name}")
      val allowed=stages.find(_.field("name").text()==r.name).get.field("parameters").names.toSet
      require(r.params.fields.keySet.subsetOf(allowed),s"Unknown parameters for ${r.name}: ${(r.params.fields.keySet--allowed).mkString(", ")}")
    }
