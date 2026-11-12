package org.interscity.htc.parity
import spray.json.*
import Json.*

private[parity] final case class PcaSelection(mode: String="components",components: Int=5,variance: Double=0.95):
  require(Set("components","variance")(mode),"PCA selection_mode must be components or variance")
  require(components>0,"PCA n_components must be a positive integer")
  require(variance.isFinite && variance>0 && variance<=1,"PCA variance_threshold must be in (0,1]")
  def target: Option[Double] = Option.when(mode=="variance")(variance)
  def json: JsObject = if mode=="variance" then obj("selection_mode"->JsString(mode),"variance_threshold"->num(variance)) else obj("n_components"->JsNumber(components))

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
    PcaSelection(mode,count.toInt,number("variance_threshold",.95))
  def stage(config: RunConfig,params: JsValue): PcaSelection =
    val own=Vector("n_components","selection_mode","variance_threshold").exists(key=>params.field(key)!=JsNull)
    read(if own then params else config.json.field("pca_training"))
