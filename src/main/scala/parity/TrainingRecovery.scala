package org.interscity.htc.parity

import spray.json.*
import Json.*
import java.nio.file.{Files,Path}
import java.util.zip.ZipFile
import scala.util.Using

private[parity] final case class TrainingRecovery(sourceId: String,source: Path,config: RunConfig,stages: Vector[StageRequest],
  methods: Vector[String],reuseDataset: Boolean,reusePrepared: Boolean,reuseModel: Boolean,keepDtw: Boolean,keepPca: Boolean,
  reused: Vector[String],warnings: Vector[String],summary: JsObject,from: String,modelReference: Option[JsObject],dtwSource: Option[Path]=None):
  def json: JsObject = obj("source_run_id"->JsString(sourceId),"source_dir"->JsString(source.toString),"from_stage"->JsString(from),
    "methods"->strings(methods),"reused_steps"->strings(reused),"stages"->strings(stages.map(_.name)),
    "restored_steps"->strings(Vector(Option.when(reuseDataset)("data_load"),Option.when(reusePrepared)("process_dataset")).flatten.filter(name=>stages.exists(_.name==name))),
    "computed_steps"->strings(stages.map(_.name).filterNot(s=>reuseDataset && s=="data_load" || reusePrepared && s=="process_dataset")),
    "warnings"->strings(warnings),"model_summary"->summary,"config"->ProcessedCheckpoints.safeConfig(config.json),
    "stage_params"->JsObject(stages.map(s=>s.name->s.params).toMap),"checkpoint_data"->JsBoolean(config.json.field("checkpoint_data").bool()),"saved_dtw_directory"->dtwSource.map(p=>JsString(p.toString)).getOrElse(JsNull))

private[parity] object TrainingRecovery:
  private val order=Vector("data_load","process_dataset","clustering","warping_paths","pca_train","model_export")
  def plan(job: JsObject,options: JsObject=Json.empty): TrainingRecovery =
    require(!Set("queued","running")(job.field("status").text()),"Wait for the source run to finish before loading its checkpoints")
    val meta=job.field("meta")
    val originalStages=meta.field("stages").names
    require(meta.field("training").bool() || originalStages.exists(Set("clustering","warping_paths","pca_train")),"This is not a training run")
    val allowed=Set("from_stage","methods","warping_paths","pca_components","pca_training","clustering","model_precision","checkpoint_data")
    require(options.fields.keySet.subsetOf(allowed),"Unknown training recovery option")
    val source=Path.of(meta.field("output_dir").text()).toAbsolutePath.normalize()
    val store=new ProcessedCheckpoints(source)
    val model=if store.validModel then
      Using.resource(new ZipFile(Path.of(store.modelReference.get.field("path").text()).toFile)) { zip=>
        Using.resource(zip.getInputStream(Option(zip.getEntry("manifest.json")).getOrElse(throw IllegalArgumentException("Checkpoint model has no manifest"))))(s=>new String(s.readAllBytes(),java.nio.charset.StandardCharsets.UTF_8).parseJson)
      }
    else JsNull
    val saved=store.state.field("config",model.field("meta"))
    require(saved.isInstanceOf[JsObject] && saved.asJsObject.fields.nonEmpty,"This run has no saved training configuration or checkpoint; start a new training run")
    val savedConfig=saved.asJsObject
    val from=options.field("from_stage").text("auto")
    require(from=="auto" || order.contains(from),"Unknown restart stage")
    val forced=if from=="auto" then Int.MaxValue else order.indexOf(from)
    val originalParams=meta.field("stage_params",Json.empty)
    val savedMethods=store.state.field("methods").names
    val defaults=if savedMethods.nonEmpty then savedMethods else Vector(Option.when(originalStages.contains("warping_paths"))("dtw"),Option.when(originalStages.contains("pca_train"))("pca")).flatten
    val methods=options.field("methods",strings(defaults)).names.distinct
    require(methods.nonEmpty && methods.forall(Set("dtw","pca")),"Choose DTW and/or PCA")
    val originalClustering=savedConfig.field("clustering",Json.empty).asJsObject
    val clustering=JsObject(originalClustering.fields++options.field("clustering",Json.empty).asJsObject.fields)
    require(options.field("clustering",Json.empty).asJsObject.fields.keySet.subsetOf(Set("n_clusters","max_iter","random_state","clustering_size")),"Unknown clustering recovery parameter")
    val originalWarp=JsObject(savedConfig.field("warping_paths",Json.empty).asJsObject.fields++originalParams.field("warping_paths",Json.empty).asJsObject.fields)
    val warp=JsObject((originalWarp.fields-"load_from_disk")++options.field("warping_paths",Json.empty).asJsObject.fields)
    require(warp.fields.keySet.subsetOf(Set("algorithm","radius","n_jobs","batch_size","load_from_disk")),"Unknown DTW recovery parameter")
    require(!warp.field("load_from_disk").bool(),"Recovery loads completed model paths automatically; do not set load_from_disk")
    require(Set("exact","fastdtw")(warp.field("algorithm").text("exact")),"Unknown DTW algorithm")
    require(warp.field("radius").int(1)>=0 && warp.field("radius").int(1)<=128,"FastDTW radius must be in [0,128]")
    require(warp.field("n_jobs").int(0)>=0 && warp.field("n_jobs").int(0)<=256,"DTW workers must be in [0,256]")
    require(warp.field("batch_size").int(16)>=1 && warp.field("batch_size").int(16)<=4096,"DTW batch size must be in [1,4096]")
    require(!(options.field("pca_training")!=JsNull && options.field("pca_components")!=JsNull),"Choose pca_training or legacy pca_components, not both")
    val legacyCount=originalParams.field("pca_train").field("n_components",model.field("summary").field("pca").field("n_components",JsNumber(5)))
    val inheritedPca=store.modelReference.map { ref=>
      ref.field("pca_selection",obj("n_components"->ref.field("pca_components",legacyCount)))
    }.getOrElse(originalParams.field("pca_train"))
    val defaultPca=savedConfig.field("pca_training",originalParams.field("pca_train",model.field("meta").field("pca_training",inheritedPca)))
    val selection=if options.field("pca_training")!=JsNull then PcaSelection.read(options.field("pca_training"))
      else if options.field("pca_components")!=JsNull then PcaSelection.read(obj("n_components"->options.field("pca_components")))
      else PcaSelection.read(defaultPca)
    val precision=options.field("model_precision",savedConfig.field("model_precision",JsString("float64")))
    val cfg=RunConfig(Configuration.normalize(JsObject(savedConfig.fields++Map("input_dir"->JsString(source.toString),"clustering"->clustering,"warping_paths"->warp,
      "model_precision"->precision,"pca_training"->selection.json,"checkpoint_data"->options.field("checkpoint_data",savedConfig.field("checkpoint_data",JsBoolean(true)))))))
    val summary=model.field("summary",Json.empty).asJsObject
    val clusterChanged=clustering!=originalClustering
    val modelData=store.modelReference.map(_.field("dataset_sha256")).getOrElse(JsNull)
    val dataChanged=modelData!=JsNull && store.dataset(cfg).exists(_.field("sha256")!=modelData)
    val needCluster=model==JsNull || forced<=2 || clusterChanged || dataChanged
    val storedWarp=model.field("meta").field("warping_paths",Json.empty)
    val algorithm=warp.field("algorithm").text("exact")
    val warpChanged=algorithm!=storedWarp.field("algorithm").text("exact") || (algorithm=="fastdtw" && warp.field("radius").int(1)!=storedWarp.field("radius").int(1)) || precision!=model.field("meta").field("model_precision",JsString("float64"))
    val previousSelection=PcaSelection.read(model.field("meta").field("pca_training",inheritedPca))
    val artifacts=if methods.contains("dtw") && summary.field("dtw")==JsNull && !needCluster && !warpChanged && forced>3 then DtwArtifacts.discover(source,summary.field("cluster_sizes").values.map(_.int()),cfg.precision,warp) else None
    val hasDtw=summary.field("dtw")!=JsNull || artifacts.nonEmpty
    val hasPca=summary.field("pca")!=JsNull
    val needDtw=methods.contains("dtw") && (needCluster || !hasDtw || forced<=3 || warpChanged)
    val needPca=methods.contains("pca") && (needCluster || !hasPca || forced<=4 || selection.json!=previousSelection.json)
    val needData=needCluster || needDtw || needPca
    val data=forced>0 && store.dataset(cfg).nonEmpty
    val prepared=data && forced>1 && store.prepared(cfg).nonEmpty
    val stages=(if needData then Vector(StageRequest("data_load"),StageRequest("process_dataset")) else Vector.empty)++
      (if needCluster then Vector(StageRequest("clustering"),StageRequest("simulation_points")) else Vector.empty)++
      (if needDtw then Vector(StageRequest("warping_paths",warp)) else Vector.empty)++
      (if artifacts.nonEmpty && !needDtw then Vector(StageRequest("dtw_diagnostics")) else Vector.empty)++
      (if needPca then Vector(StageRequest("pca_train",selection.json)) else Vector.empty)++Vector(StageRequest("model_export"))
    val reused=Vector(Option.when(data)("data_load"),Option.when(prepared)("process_dataset"),Option.when(!needCluster)("clustering"),Option.when(!needCluster)("simulation_points"),
      Option.when(methods.contains("dtw") && !needDtw)("warping_paths"),Option.when(methods.contains("pca") && !needPca)("pca_train")).flatten
    val warnings=Vector(Option.when(artifacts.nonEmpty)("Completed standalone DTW archives will be reused; only diagnostics and pending training steps run. Keep the source snapshot until export completes."),Option.when(needData && !data)("No reusable loaded-data checkpoint; the original baseline will be read again."),
      Option.when(needData && !prepared)("No reusable normalized-data checkpoint; preprocessing will run again."),
      Option.when(needData && !needCluster && !data)("The baseline must be unchanged when reusing a model without saved input data."),
      Option.when(!needCluster && (model.field("meta").field("clustering_fit").field("complete_fit")==JsBoolean(false) || summary.field("n_clusters").int()<cfg.clusters))("The saved model retained fewer occupied clusters or has an incomplete fit; recovery preserves that clustering.")) .flatten
    TrainingRecovery(job.field("run_id").text(),source,cfg,stages,methods,data,prepared,!needCluster,hasDtw && !needDtw && methods.contains("dtw"),hasPca && !needPca && methods.contains("pca"),reused,warnings,summary,from,store.modelReference.map(r=>JsObject(r.fields++Map("pca_components"->JsNumber(previousSelection.components),"pca_selection"->previousSelection.json))),artifacts)
