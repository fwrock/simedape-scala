package org.interscity.htc.parity
import spray.json.*
import Json.*

private[parity] final case class PcaSelection(mode: String="components",components: Int=5,variance: Double=0.95,centering: String="cluster_mean"):
  require(Set("components","variance")(mode),"PCA selection_mode must be components or variance")
  require(components>0,"PCA n_components must be a positive integer")
  require(variance.isFinite && variance>0 && variance<=1,"PCA variance_threshold must be in (0,1]")
  require(Set("cluster_mean","simulation_point")(centering),"PCA centering must be cluster_mean or simulation_point")
  def target: Option[Double] = Option.when(mode=="variance")(variance)
  private def selectionJson: JsObject = if mode=="variance" then obj("selection_mode"->JsString(mode),"variance_threshold"->num(variance)) else obj("n_components"->JsNumber(components))

  def json: JsObject = if centering=="cluster_mean" then selectionJson else JsObject(selectionJson.fields+("centering"->JsString(centering)))

private[parity] object PcaSelection:
  def read(value: JsValue): PcaSelection =
    require(value==JsNull || value.isInstanceOf[JsObject],"PCA training settings must be an object")
    def number(name: String,default: Double): Double = value.field(name) match
      case JsNull=>default
      case JsNumber(n)=>n.toDouble
      case _=>throw IllegalArgumentException(s"PCA $name must be numeric")
    val mode=value.field("selection_mode") match
      case JsNull=>if value.field("variance_threshold")!=JsNull then "variance" else "components"
      case JsString(name)=>name
      case _=>throw IllegalArgumentException("PCA selection_mode must be a string")
    val count=number("n_components",5)
    require(count.isFinite && count>=1 && count<=Int.MaxValue && count==math.floor(count),"PCA n_components must be a positive integer")
    val centering=value.field("centering") match
      case JsNull=>"cluster_mean"
      case JsString(name)=>name
      case _=>throw IllegalArgumentException("PCA centering must be a string")
    PcaSelection(mode,count.toInt,number("variance_threshold",.95),centering)
  def stage(config: RunConfig,params: JsValue): PcaSelection =
    val own=Vector("n_components","selection_mode","variance_threshold","centering").exists(key=>params.field(key)!=JsNull)
    val defaults=config.json.field("pca_training")
    val rankSpecified=Vector("n_components","selection_mode","variance_threshold").exists(key=>params.field(key)!=JsNull)
    val selected=if own && !rankSpecified && defaults.isInstanceOf[JsObject] then JsObject(defaults.asJsObject.fields++params.asJsObject.fields)
      else if own then params else defaults
    val effective=if own && params.field("centering")==JsNull && defaults.field("centering")!=JsNull then
      JsObject(selected.asJsObject.fields+("centering"->defaults.field("centering"))) else selected
    read(effective)
