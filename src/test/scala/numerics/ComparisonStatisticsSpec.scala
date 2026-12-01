package org.interscity.htc.parity

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import spray.json.*
import Json.*

class ComparisonStatisticsSpec extends AnyFlatSpec with Matchers:
  "Comparison distributions" should "preserve quantiles for empty, singleton and repeated values" in {
    Vector(Vector.empty[Double],Vector(5d),Vector(7d,1d,3d,3d,9d)).foreach { values =>
      val actual=Metrics.distribution(values)
      actual.field("median") shouldBe num(Metrics.quantile(values,.5))
      if values.nonEmpty then
        actual.field("p25") shouldBe num(Metrics.quantile(values,.25))
        actual.field("p75") shouldBe num(Metrics.quantile(values,.75))
    }
  }
  "Comparison breakdowns" should "match full robust statistics for matched labels and every category" in {
    val labels=Vector("a-0-60","b-0-60","a-60-120","c-0-60","d-0-60")
    val rv=Vector(0d,2d,4d,Double.NaN,-1d)
    val ev=Vector(1d,3d,8d,2d,0d)
    val estimatedOrder=Vector(4,2,0,3,1)
    val real=obj("labels"->strings(labels),"average_speed"->arr(rv))
    val estimated=obj("labels"->strings(estimatedOrder.map(labels)),"average_speed"->arr(estimatedOrder.map(ev)))
    val clusters=obj("a-0-60"->JsNumber(0),"a-60-120"->JsNumber(0),"b-0-60"->JsNumber(1),"c-0-60"->JsNumber(1))
    val context=obj("cluster_of"->clusters,"length_of"->obj("a"->JsNumber(100),"b"->JsNumber(200)),"length_cuts"->arr(Vector(150d)))
    val actual=Metrics.compare(real,estimated,"avg",context).field("specific").field("breakdowns").field("average_speed")
    val expected=Map(
      "by_cluster"->Map("0"->Vector(2,0),"1"->Vector(3,1)),
      "by_interval"->Map("0-60"->Vector(4,0,3,1),"60-120"->Vector(2)),
      "by_length"->Map("0–150 m"->Vector(2,0),">150 m"->Vector(1)))
    expected.foreach { (category,groups) =>
      groups.foreach { (group,indices) =>
        val stats=Metrics.robust(indices.map(rv),indices.map(ev))
        actual.field(category).field(group) shouldBe JsObject(stats.fields.filter((k,_)=>Set("n","wape","bias_pct","median_ape")(k)))
      }
    }
  }
