package org.interscity.htc.parity

import java.nio.file.{Files,Path}
import scala.util.Try
import spray.json.*
import Json.*

/** Each completed cluster is durable independently of the final combined export. */
private[parity] object PcaArtifacts:
  def save(folder: Path,model: TrainedModel,components: Int,k: Int,pca: PCACluster,signature: String,check: ()=>Unit,selection: Option[PcaSelection]=None): Unit =
    val file=folder.resolve(s"cluster_$k.simedape")
    val minimal=model.copy(dtw=None,report=None,pca=Map(k->pca),roads=Map.empty,streetVehicles=Map.empty,
      vehicles=Vector.fill(model.size)(Vector.empty),storedSimulationVehicles=Some(Json.empty),
      config=JsObject(model.config.fields+("pca_training"->selection.getOrElse(PcaSelection(components=components)).json)))
    check();ModelIO.write(file,minimal,includeVehicles=false);check()
    Json.write(folder.resolve(s"cluster_$k.json"),obj("version"->JsNumber(1),"model_signature"->JsString(signature),"requested_components"->JsNumber(components),"selection"->selection.getOrElse(PcaSelection(components=components)).json,
      "bytes"->JsNumber(Files.size(file)),"modified"->JsNumber(Files.getLastModifiedTime(file).toMillis)))
  def load(folder: Path,model: TrainedModel,components: Int,signature: String,check: ()=>Unit,selection: Option[PcaSelection]=None): Map[Int,PCACluster] =
    (0 until model.clusters.count).flatMap { k=>
      check()
      val file=folder.resolve(s"cluster_$k.simedape");val receipt=folder.resolve(s"cluster_$k.json")
      Option.when(Files.isRegularFile(file) && Files.isRegularFile(receipt))(()).flatMap { _=>
        Try {
          val saved=Json.read(receipt)
          require(saved.field("version").int()==1 && saved.field("model_signature").text()==signature && PcaSelection.read(saved.field("selection",obj("n_components"->saved.field("requested_components")))).json==selection.getOrElse(PcaSelection(components=components)).json,"Incompatible PCA cluster checkpoint")
          require(saved.field("bytes").number().toLong==Files.size(file) && saved.field("modified").number().toLong==Files.getLastModifiedTime(file).toMillis,"Changed PCA cluster checkpoint")
          val pca=ModelIO.read(file).pca(k)
          require(pca.members.toVector==model.clusters.members(k).toVector && pca.model.mean().length==model.length,"PCA cluster identities differ")
          k->pca
        }.toOption
      }
    }.toMap
