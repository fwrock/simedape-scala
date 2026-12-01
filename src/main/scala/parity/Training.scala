package org.interscity.htc.parity

import org.tslearn.clustering.KShape
import org.tslearn.utils.{MatrixUtils,TimeSeriesMatrix,NumpyRandomState,EmptyClusterException}
import org.tslearn.preprocessing.TimeSeriesResampler
import org.tslearn.decomposition.PCAModel
import org.apache.commons.math3.linear.RealMatrix
import java.nio.file.Path
import org.interscity.htc.warping.DTWComputer
import spray.json.*
import Json.*

object Training:
  def cluster(data: Prepared,cfg: RunConfig,progress: String=>Unit=_=>(),check: ()=>Unit=()=>(),onPhase: PhaseProgress=>Unit=_=>()): TrainedModel =
    require(data.normalized.length>=cfg.clusters,"More clusters than series")
    progress(s"K-Shape input: ${data.normalized.length} series; ${data.normalized(0).length} samples; ${cfg.clusters} requested clusters; at most ${cfg.iterations} iterations per initialization")
    withClusteringProgress(progress,check)((report,guard)=>clusterSerial(data,cfg,report,guard,onPhase))

  /** Drain worker milestones while waiting, keeping persistence and user callbacks on the driver. */
  private[parity] def withClusteringProgress[A](progress: String=>Unit,check: ()=>Unit)
    (compute: (String=>Unit,()=>Unit)=>A): A =
    val messages=new java.util.concurrent.ConcurrentLinkedQueue[String]()
    val started=System.nanoTime()
    var lastLogged=started;var phase="waiting for clustering worker"
    def drain(): Unit =
      var message=messages.poll()
      while message!=null do
        phase=message;progress(s"K-Shape: $message");lastLogged=System.nanoTime()
        message=messages.poll()
    def observe(): Unit =
      check();drain()
      val now=System.nanoTime()
      if now-lastLogged>=10000000000L then
        val elapsed="%.1f".formatLocal(java.util.Locale.ROOT,(now-started)/1e9)
        val r=Runtime.getRuntime
        val heap="%.2f / %.2f GiB".formatLocal(java.util.Locale.ROOT,(r.totalMemory()-r.freeMemory())/1073741824.0,r.maxMemory()/1073741824.0)
        progress(s"K-Shape still running: $phase; $elapsed seconds elapsed; heap $heap")
        lastLogged=now
    var result: Option[A]=None
    try
      StageActors.run(1,1,observe,_=>drain()) { (_,guard)=>
        result=Some(compute(message=>{messages.add(message);()},guard))
      }
    finally drain()
    result.get

  private def clusterSerial(data: Prepared,cfg: RunConfig,progress: String=>Unit,check: ()=>Unit,onPhase: PhaseProgress=>Unit): TrainedModel =
    require(data.normalized.length>=cfg.clusters,"More clusters than series")
    val size=data.normalized(0).length
    onPhase(PhaseProgress("clustering_resample",Some(0),Some(data.normalized.length.toLong),"series"))
    progress("Preparing clustering series")
    val reduced=if cfg.clusteringSize>0 && cfg.clusteringSize<size then
      data.normalized.zipWithIndex.map { (row,i)=>
        check()
        val reduced=TimeSeriesResampler.resample(row,cfg.clusteringSize,"tslearn")
        if (i+1)%4096==0 || i+1==data.normalized.length then onPhase(PhaseProgress("clustering_resample",Some(i+1L),Some(data.normalized.length.toLong),"series"))
        reduced
      } else data.normalized
    progress(s"Clustering resolution: $size → ${reduced(0).length} samples")
    onPhase(PhaseProgress("clustering_resample",Some(data.normalized.length.toLong),Some(data.normalized.length.toLong),"series"))
    onPhase(PhaseProgress("prepare_matrices",details=obj("series_length"->JsNumber(size),"clustering_length"->JsNumber(reduced(0).length))))
    val matrices=reduced.map(row=>TimeSeriesMatrix.wrapColumn(row): RealMatrix)
    val random=new NumpyRandomState(cfg.seed)
    var attempt=0;var best: Option[KShape]=None;var last: Option[KShape]=None
    while attempt<10 && best.isEmpty do
      check()
      attempt+=1
      val indices=random.permutation(matrices.length).take(cfg.clusters)
      val initial=indices.map(i=>matrices(i).copy())
      progress(s"Fit attempt $attempt/10 started")
      val candidate=new KShape(cfg.clusters,cfg.iterations,1e-6,1,false,cfg.seed,initial)
      candidate.setProgressListener((message: String)=>{check();progress(message)})
      candidate.setMetricsListener((event: KShape.FitProgress)=>{
        check()
        onPhase(PhaseProgress(s"kshape.${event.phase()}",Some(event.completed()),Some(event.total()),event.unit(),
          obj("iteration"->JsNumber(event.iteration()),"max_iterations"->JsNumber(event.maxIterations()),"fit_attempt"->JsNumber(attempt),
            "cluster"->JsNumber(event.cluster()),"members"->JsNumber(event.members()),"inertia"->num(event.inertia())),restart=event.starting()))
      })
      last=Some(candidate)
      try best=Some(candidate.fit(matrices))
      catch case _: EmptyClusterException => progress(s"Retrying K-Shape initialization $attempt/10")
    check()
    val fitted=best.orElse(last).getOrElse(throw IllegalArgumentException("K-Shape did not initialize"))
    require(fitted.getLabels!=null && fitted.getClusterCenters!=null,"K-Shape produced no usable assignments")
    val active=fitted.getLabels.distinct.sorted
    require(active.nonEmpty,"K-Shape returned no occupied clusters")
    if active.length<cfg.clusters then progress(s"Retaining ${active.length}/${cfg.clusters} occupied clusters, matching Python")
    val relabel=active.zipWithIndex.toMap
    val labels=fitted.getLabels.map(relabel)
    val centroids=active.map(k=>TimeSeriesResampler.resample(MatrixUtils.matrixToArray(fitted.getClusterCenters()(k)),size,"tslearn"))
    onPhase(PhaseProgress("representatives",Some(0),Some(active.length.toLong),"clusters"))
    progress(s"Selecting representatives for ${active.length} occupied clusters")
    val points=centroids.indices.map { k =>
      val members=labels.indices.filter(labels(_)==k)
      require(members.nonEmpty,s"Empty cluster $k")
      val point=members.minBy { i=>
        check()
        data.normalized(i).indices.iterator.map(j=>math.abs(data.normalized(i)(j)-centroids(k)(j))).sum
      }
      onPhase(PhaseProgress("representatives",Some(k+1L),Some(active.length.toLong),"clusters"))
      progress(s"Representative ${k+1}/${active.length} selected from ${members.size} series")
      point
    }.toArray
    val ch=cfg.json.field("clickhouse",empty).asJsObject
    val safeConfig=JsObject(cfg.json.fields+("clickhouse"->JsObject(ch.fields-"password")))
    val fitStatus=obj("requested_clusters"->JsNumber(cfg.clusters),"occupied_clusters"->JsNumber(active.length),"attempts"->JsNumber(attempt),
      "complete_fit"->JsBoolean(best.nonEmpty),"inertia"->(if best.nonEmpty then num(fitted.getInertia) else JsNull))
    if best.isEmpty then progress(s"K-Shape did not complete a fit with ${cfg.clusters} occupied clusters after $attempt attempts; retaining ${active.length} occupied clusters from the last initialization. Fit inertia is unavailable.")
    val model=TrainedModel(JsObject(safeConfig.fields+("clustering_fit"->fitStatus)),data.dataset.series.map(_.label),Clusters(labels,centroids,points),data.means,data.stds,data.dataset.roads,data.dataset.series.map(_.vehicles))
    progress("Building clustering diagnostics")
    val result=model.copy(report=Some(ClusterReport.build(model,data,onPhase=onPhase,check=check)),streetVehicles=data.dataset.streetVehicles)
    val inertia=if best.nonEmpty && fitted.getInertia.isFinite then fitted.getInertia.toString else "unavailable (incomplete fit)"
    progress(s"Clustering completed: ${active.length} occupied clusters; inertia=$inertia")
    result

  def pca(model: TrainedModel,data: Prepared,components: Int,progress: String=>Unit=_=>(),
    workers: Int=ActorRuntime.workers("SIMEDAPE_MODEL_WORKERS"),check: ()=>Unit=()=>(),onPhase: PhaseProgress=>Unit=_=>(),
    recovered: Map[Int,PCACluster]=Map.empty,onCluster: (Int,PCACluster)=>Unit=(_,_)=>(),varianceTarget: Option[Double]=None,centering: String="cluster_mean"): TrainedModel =
    require(components>0,"n_components must be positive")
    val selection=PcaSelection(if varianceTarget.nonEmpty then "variance" else "components",components,varianceTarget.getOrElse(.95),centering)
    val weightReservations=new java.util.concurrent.atomic.AtomicLong()
    val weightBudget=Runtime.getRuntime.maxMemory()/4
    val fitted=new Array[PCACluster](model.clusters.count)
    val messages=new java.util.concurrent.ConcurrentLinkedQueue[String]()
    val doneRows=new java.util.concurrent.atomic.AtomicLong()
    val totalRows=3L*model.size
    var completed=0;var lastLogged=System.nanoTime();var lastPhase=0L
    def observe(): Unit =
      check()
      var message=messages.poll()
      while message!=null do {progress(message);message=messages.poll()}
      val now=System.nanoTime()
      if now-lastPhase>=1000000000L then
        onPhase(PhaseProgress("fit_and_project",Some(doneRows.get()),Some(totalRows),"row passes",obj("workers"->JsNumber(workers),"clusters_saved"->JsNumber(completed),"requested_components"->(if varianceTarget.isEmpty then JsNumber(components) else JsNull),"variance_threshold"->varianceTarget.map(num).getOrElse(JsNull))))
        lastPhase=now
      if now-lastLogged>=10000000000L then
        progress(s"PCA still running: ${doneRows.get()}/$totalRows row passes; $completed/${model.clusters.count} clusters saved")
        lastLogged=now
    observe()
    StageActors.run(model.clusters.count,workers,observe,k=>{
      onCluster(k,fitted(k));completed+=1
      progress(s"PCA cluster ${k+1}/${model.clusters.count}: ${fitted(k).model.components().length} components; saved; retained spectrum ${fitted(k).model.varianceRatio().sum*100}%")
      observe()
    }) { (k,guard)=>
      val members=model.clusters.members(k)
      recovered.get(k) match
        case Some(saved)=>
          val bytes=members.length.toLong*(saved.model.components().length*8L+32L)
          require(weightReservations.addAndGet(bytes)<=weightBudget,"Restored PCA weights exceed projection memory budget")
          fitted(k)=saved;doneRows.addAndGet(3L*members.length)
          messages.add(s"PCA cluster ${k+1}: restored saved fit and weights; fitting skipped")
        case None=>
          val n=members.length;var previous=0L
          val streamed=n.toLong*model.length>16L*1024*1024
          messages.add(s"PCA cluster ${k+1}: $n series × ${model.length} samples; solver=${if streamed then "batched covariance" else "SVD"}")
          val readRow: java.util.function.IntFunction[Array[Double]]=i=>{guard();data.raw(members(i))}
          val update: java.util.function.LongConsumer=done=>{guard();doneRows.addAndGet(done-previous);previous=done;()}
          val origin=if centering=="simulation_point" then data.raw(model.clusters.simulationPoints(k)) else null
          messages.add(s"PCA cluster ${k+1}: centering=$centering; spectrum=${if origin==null then "centred variance" else "residual energy around training simulation point"}")
          val pca=if streamed then
            varianceTarget match
              case Some(target)=>PCAModel.fitBatchedAboutVariance(n,model.length,target,1024,readRow,update,origin)
              case None=>PCAModel.fitBatchedAbout(n,model.length,components,1024,readRow,update,origin)
          else
            val raw=members.map(i=>{guard();data.raw(i)})
            guard();val result=varianceTarget.fold(PCAModel.fitAbout(raw,components,origin))(target=>PCAModel.fitAboutVariance(raw,target,origin))
            doneRows.addAndGet(2L*n);result
          val bytes=Math.multiplyExact(n.toLong,pca.components().length*8L+32L)
          require(weightReservations.addAndGet(bytes)<=weightBudget,
            s"Selected PCA weights exceed the shared projection budget ($weightBudget bytes); lower the component count/variance target or increase JVM heap")
          guard();messages.add(s"PCA cluster ${k+1}: fit completed; selected ${pca.components().length} components; projecting $n series")
          val weights=members.map { i=>guard();val value=pca.project(data.raw(i));doneRows.incrementAndGet();value }
          val sp=members.indexOf(model.clusters.simulationPoints(k))
          require(sp>=0,"Simulation point is outside its cluster")
          fitted(k)=PCACluster(pca,members,weights,weights(sp).clone())
    }
    observe()
    onPhase(PhaseProgress("fit_and_project",Some(totalRows),Some(totalRows),"row passes",obj("clusters_saved"->JsNumber(completed))))
    onPhase(PhaseProgress("pca_diagnostics"))
    val updated=model.copy(pca=fitted.indices.map(k=>k->fitted(k)).toMap,config=JsObject(model.config.fields+("pca_training"->selection.json)))
    updated.copy(report=updated.report.map(r=>ClusterReport.enrich(r,updated,includeDtw=false,check=check)))

  def warping(model: TrainedModel,data: Prepared,folder: Path,workers: Int=ActorRuntime.defaultBudget,precision: String="float64",progress: String=>Unit=_=>(),check: ()=>Unit=()=>(),onPhase: PhaseProgress=>Unit=_=>(),
    algorithm: String="exact",radius: Int=1,batchSize: Int=16): TrainedModel =
    require(workers>0 && workers<=256,"n_jobs must be in [1,256]")
    require(Set("exact","fastdtw")(algorithm),"DTW algorithm must be exact or fastdtw")
    require(radius>=0 && radius<=128,"FastDTW radius must be in [0,128]")
    require(batchSize>=1 && batchSize<=4096,"DTW batch_size must be in [1,4096]")
    require(Set("float32","float64")(precision),"Invalid precision")
    require(data.dataset.series.map(_.label)==model.labels,"Training series identities/order differ from the model checkpoint; use the unchanged baseline and configuration")
    require(data.normalized.forall(_.length==model.length),"Training series length differs from the model checkpoint")
    val members=Array.tabulate(model.clusters.count)(model.clusters.members)
    val batches=members.indices.flatMap { k=>
      if members(k).isEmpty then Vector((k,0,0))
      else (0 until members(k).length by batchSize).map(start=>(k,start,math.min(start+batchSize,members(k).length)))
    }.toVector
    val parts=new Array[ModelIO.PathSpool](batches.size)
    val grouped=batches.indices.groupBy(i=>batches(i)._1)
    val clusterBatches=members.indices.map(k=>grouped(k).toVector).toVector
    val remaining=clusterBatches.map(xs=>new java.util.concurrent.atomic.AtomicInteger(xs.size))
    val completed=new java.util.concurrent.atomic.AtomicLong()
    val stored=new java.util.concurrent.atomic.AtomicInteger()
    // Reserve one live matrix/path per worker, not per batch: paths stream to disk.
    val n=model.length.toLong
    val width=if math.floor(n*.1)==0 then n+1 else math.min(n+1,2*math.floor(n*.1).toLong+1)
    val cells=if algorithm=="exact" then (n+1)*width else math.min((n+1)*(n+1),2*n*(4*radius+8L))
    val memoryBytes=Math.addExact(Math.multiplyExact(cells,32L),Math.addExact(Math.multiplyExact(n,512L),1048576L))
    val started=System.nanoTime()
    var lastLogged=started;var reported=0L;var reportedStored=0
    def observe(): Unit =
      check()
      val done=completed.get();val saved=stored.get()
      if done!=reported || saved!=reportedStored then
        onPhase(PhaseProgress("compute_and_store_paths",Some(done),Some(model.size.toLong),"paths",obj("stored_clusters"->JsNumber(saved))))
        reported=done;reportedStored=saved
      val now=System.nanoTime()
      if now-lastLogged>=10000000000L then
        val elapsed="%.1f".formatLocal(java.util.Locale.ROOT,(now-started)/1e9)
        progress(s"DTW still running: $done/${model.size} paths computed; $saved/${model.clusters.count} clusters stored; $elapsed seconds elapsed")
        lastLogged=now
    onPhase(PhaseProgress("compute_and_store_paths",Some(0),Some(model.size.toLong),"paths",obj("workers"->JsNumber(workers),"series_length"->JsNumber(n),
      "algorithm"->JsString(algorithm),"radius"->JsNumber(radius),"batch_size"->JsNumber(batchSize),"batches"->JsNumber(batches.size),"estimated_task_bytes"->JsNumber(memoryBytes))))
    progress(s"DTW started: ${model.size} paths in ${model.clusters.count} clusters; algorithm=$algorithm; requested workers=$workers; batch size=$batchSize; estimated task memory=$memoryBytes bytes")
    java.nio.file.Files.createDirectories(folder)
    val scratch=java.nio.file.Files.createTempDirectory(folder,".paths-batches-")
    try
      StageActors.run(batches.size,workers,observe,_=>observe(),memoryBytes=memoryBytes) { (index,guard)=>
        val (k,start,end)=batches(index)
        val results=(start until end).iterator.map { position=>
          guard()
          val series=data.normalized(members(k)(position))
          val path=if algorithm=="exact" then DTWComputer.warpingPath(model.clusters.centroids(k),series)._1
            else org.interscity.htc.warping.FastDTWComputer.warpingPath(model.clusters.centroids(k),series,radius,guard)._1
          guard();completed.incrementAndGet();path
        }
        parts(index)=ModelIO.spoolPaths(scratch.resolve(index.toString),end-start,results,precision)
        // Atomic decrement publishes all earlier batch slots before the last worker reads them.
        if remaining(k).decrementAndGet()==0 then
          guard()
          val ordered=clusterBatches(k).map(parts(_))
          ModelIO.packPathSpools(folder,k,ordered,precision,guard)
          ordered.foreach(part=>ModelIO.deletePathSpools(part.folder))
          stored.incrementAndGet()
      }
      observe()
      progress(s"DTW finished: ${stored.get()}/${model.clusters.count} clusters stored; ${completed.get()}/${model.size} paths computed")
    finally ModelIO.deletePathSpools(scratch)
    val settings=obj("algorithm"->JsString(algorithm),"radius"->JsNumber(radius),"batch_size"->JsNumber(batchSize),"n_jobs"->JsNumber(workers))
    DtwArtifacts.record(folder,model,settings,precision,check)
    val updated=model.copy(dtw=Some(folder),config=JsObject(model.config.fields++Map("warping_paths"->settings,"model_precision"->JsString(precision))))
    diagnostics(updated,progress,check,onPhase)

  def diagnostics(model: TrainedModel,progress: String=>Unit=_=>(),check: ()=>Unit=()=>(),onPhase: PhaseProgress=>Unit=_=>()): TrainedModel =
    onPhase(PhaseProgress("dtw_diagnostics",Some(0),Some(model.size.toLong),"paths"))
    val counts=(0 until model.clusters.count).map(model.clusters.members(_).length.toLong)
    var lastLogged=System.nanoTime();var lastPhase=0L
    val updated=model.report.map { r=>
      ClusterReport.enrich(r,model,check=check,onProgress=(k,done,total)=>{
        val now=System.nanoTime();val complete=counts.take(k).sum+done
        if now-lastPhase>=1000000000L || done==total then
          onPhase(PhaseProgress("dtw_diagnostics",Some(complete),Some(model.size.toLong),"paths",obj("cluster"->JsNumber(k))))
          lastPhase=now
        if now-lastLogged>=10000000000L || done==total then
          progress(s"DTW diagnostics: $complete/${model.size} final costs read; cluster ${k+1}/${model.clusters.count}")
          lastLogged=now
      })
    }
    check();progress("DTW diagnostics completed; advancing to model checkpoint")
    model.copy(report=updated)
