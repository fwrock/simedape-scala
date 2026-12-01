package org.interscity.htc.parity

import spray.json.*
import Json.*

object Metrics:
  val keys=Vector("average_speed","percentage_of_track","average_vehicles","km_traveled","density_veh_km","speed_index","delay_index","peak_occupancy","congested_time_pct")
  def mean(values: Iterable[Double]): Double = if values.isEmpty then Double.NaN else values.sum/values.size
  def geometric(values: Iterable[Double],positiveOnly: Boolean=false): Double =
    val xs=if positiveOnly then values.filter(_>0).toVector else values.toVector
    if xs.isEmpty || xs.exists(x=>x.isNaN || x<0) then Double.NaN
    else if xs.contains(0.0) then 0.0
    else math.exp(xs.iterator.map(math.log).sum/xs.size)
  def quantile(values: Seq[Double],q: Double): Double =
    if values.isEmpty then Double.NaN
    else quantileSorted(values.sorted,q)
  private def quantileSorted(sorted: Seq[Double],q: Double): Double =
    if sorted.isEmpty then Double.NaN
    else
      val pos=q*(sorted.length-1);val left=pos.toInt
      sorted(left)+(sorted(math.min(left+1,sorted.length-1))-sorted(left))*(pos-left)
  def calculate(values: Array[Double],road: Road): Map[String,Double] =
    require(values.nonEmpty,"Cannot calculate metrics for an empty series")
    val capacity=road.length/7.5
    var vehicles=0.0;var occupancy=0.0;var speedLogs=0.0;var speedIndex=0.0;var delay=0.0;var distance=0.0
    var peak=Double.NegativeInfinity;var congested=0;var zeroSpeed=false;var invalidSpeed=false
    var i=0
    while i<values.length do
      val value=values(i)
      val speed=if value>=capacity then 1.0 else road.freeSpeed*(1-value/capacity)
      val occupied=value/capacity*100
      val index=math.max(.02,if road.freeSpeed==0 then 1.0 else speed/road.freeSpeed)
      vehicles+=value;occupancy+=occupied
      invalidSpeed ||= speed.isNaN || speed<0
      zeroSpeed ||= speed==0
      speedLogs+=math.log(speed)
      speedIndex+=math.min(index,1.0);delay+=1.0/index
      peak=math.max(peak,occupied)
      if occupied>=80 then congested+=1
      if i>0 && value>values(i-1) then distance+=(value-values(i-1))*road.length
      i+=1
    val average=vehicles/values.length
    Map("average_speed"->(if invalidSpeed then Double.NaN else if zeroSpeed then 0.0 else math.exp(speedLogs/values.length)),
      "percentage_of_track"->(occupancy/values.length),"average_vehicles"->average,"km_traveled"->((road.length+distance)/1000),
      "density_veh_km"->(average/(road.length/1000)),"speed_index"->(speedIndex/values.length),"delay_index"->(delay/values.length-1),
      "peak_occupancy"->peak,"congested_time_pct"->(100.0*congested/values.length))
  def result(rows: Vector[(String,Array[Double])],roads: Map[String,Road],missingSP: Int=0,missingSeries: Int=0): JsObject =
    val calculated=rows.map { (label,values) =>
      val link=label.replaceFirst("-[0-9]+-[0-9]+$", "")
      calculate(values,roads.getOrElse(link,throw IllegalArgumentException(s"No road metadata for $link")))
    }
    JsObject(keys.map(k=>k->arr(calculated.map(_(k)))).toMap++Map("labels"->strings(rows.map(_._1)),"missing_simulation_points"->JsNumber(missingSP),"missing_time_series"->JsNumber(missingSeries)))
  def distribution(values: Vector[Double]): JsObject =
    val average=mean(values)
    val sorted=values.sorted
    val base=obj("min"->num(values.minOption.getOrElse(Double.NaN)),"max"->num(values.maxOption.getOrElse(Double.NaN)),
      "mean"->num(average),"median"->num(quantileSorted(sorted,.5)),"std"->num(math.sqrt(mean(values.map(v=>math.pow(v-average,2))))),"mape"->num(mean(values.map(math.abs))))
    if values.isEmpty then base else JsObject(base.fields++Map("p25"->num(quantileSorted(sorted,.25)),"p75"->num(quantileSorted(sorted,.75))))
  private def correlation(a: Vector[Double],b: Vector[Double]): Double =
    val ma=mean(a);val mb=mean(b)
    val numerator=a.zip(b).map((x,y)=>(x-ma)*(y-mb)).sum
    val denominator=math.sqrt(a.map(x=>math.pow(x-ma,2)).sum*b.map(y=>math.pow(y-mb,2)).sum)
    if denominator==0 then Double.NaN else numerator/denominator
  private def ordinal(values: Vector[Double]): Vector[Double] =
    val result=new Array[Double](values.size)
    values.indices.sortBy(i=>(values(i),i)).zipWithIndex.foreach((i,rank)=>result(i)=rank.toDouble)
    result.toVector
  def robust(real: Vector[Double],estimated: Vector[Double]): JsObject =
    val pairs=real.zip(estimated).filter((r,e)=>r.isFinite && e.isFinite)
    if pairs.isEmpty then JsObject(Vector("n","wape","smape","median_ape","bias_pct","rmse","mae","pearson","spearman").map(_->JsNull).toMap)
    else
      val (r,e)=pairs.unzip;val diffs=pairs.map((r,e)=>e-r);val denominator=r.map(math.abs).sum
      obj("n"->JsNumber(r.size),"wape"->num(if denominator>0 then 100*diffs.map(math.abs).sum/denominator else Double.NaN),
        "smape"->num(100*mean(pairs.map((r,e)=>if math.abs(r)+math.abs(e)==0 then 0.0 else 2*math.abs(e-r)/(math.abs(r)+math.abs(e))))),
        "median_ape"->num(quantile(pairs.filter(_._1>0).map((r,e)=>100*math.abs(e-r)/r),.5)),
        "bias_pct"->num(if r.sum!=0 then 100*diffs.sum/r.sum else Double.NaN),"rmse"->num(math.sqrt(mean(diffs.map(x=>x*x)))),
        "mae"->num(mean(diffs.map(math.abs))),"pearson"->num(if r.size>=3 then correlation(r,e) else Double.NaN),
        "spearman"->num(if r.size>=3 && r.distinct.size>1 && e.distinct.size>1 then correlation(ordinal(r),ordinal(e)) else Double.NaN))

  def compare(real: JsValue,estimated: JsValue,label: String,context: JsValue=empty,onPhase: PhaseProgress=>Unit=_=>(),check: ()=>Unit=()=>()): JsObject =
    val active=keys.filter(k=>real.field(k).isInstanceOf[JsArray] && estimated.field(k).isInstanceOf[JsArray])
    val rl=real.field("labels").names;val el=estimated.field("labels").names
    val byLabel=active.forall(k=>rl.nonEmpty && el.nonEmpty && rl.size==real.field(k).values.size && el.size==estimated.field(k).values.size)
    def operation[A](name: String)(f: String=>A): Map[String,A] =
      def emit(done: Int,metric: String,restart: Boolean=false): Unit =
        check();onPhase(PhaseProgress(name,Some(done.toLong),Some(active.size.toLong),"metrics",
          obj("variant"->JsString(label),"metric"->JsString(metric)),restart=restart))
      emit(0,active.headOption.getOrElse(""),restart=true)
      active.zipWithIndex.map { (key,index)=>
        emit(index,key)
        val value=f(key);emit(index+1,key);key->value
      }.toMap
    val labelIndex=if byLabel then rl.zipWithIndex.toMap else Map.empty[String,Int]
    val pairs=operation("compare_pairing") { key =>
      val rv=real.field(key).values.map(_.number(Double.NaN));val ev=estimated.field(key).values.map(_.number(Double.NaN))
      val rows=if byLabel then
        el.zip(ev).flatMap((l,e)=>labelIndex.get(l).map(i=>(rv(i),e)))
      else rv.zip(ev)
      rows
    }
    val aggregates=operation("compare_aggregate") { k=>
      val realValue=num(geometric((if byLabel then pairs(k).map(_._1) else real.field(k).values.map(_.number(Double.NaN))),positiveOnly=true))
      val estimatedValue=num(geometric((if byLabel then pairs(k).map(_._2) else estimated.field(k).values.map(_.number(Double.NaN))),positiveOnly=true))
      val error=num(if realValue==JsNull || realValue.number()==0 then Double.NaN else 100*(estimatedValue.number(Double.NaN)-realValue.number())/realValue.number())
      (realValue,estimatedValue,error)
    }
    val realAgg=aggregates.map((k,v)=>k->v._1)
    val estAgg=aggregates.map((k,v)=>k->v._2)
    val errors=aggregates.map((k,v)=>k->v._3)
    val distributions=operation("compare_distribution")(k=>distribution(pairs(k).filter(_._1>0).map((r,e)=>100*(e-r)/r)))
    val robustResults=operation("compare_robust")(k=>robust(pairs(k).map(_._1),pairs(k).map(_._2)))
    val nReal=real.field("average_speed").values.size;val nEst=estimated.field("average_speed").values.size
    val base=obj("label"->JsString(label),"n_real"->JsNumber(nReal),"n_estimated"->JsNumber(nEst),
      "coverage_pct"->num(if nReal==0 then 0 else math.rint(10000.0*nEst/nReal)/100),"pairing"->JsString(if byLabel then "label" else "position"),
      "n_paired"->JsNumber(pairs.getOrElse("average_speed",Vector.empty).size),
      "aggregate"->obj("real"->JsObject(realAgg),"estimated"->JsObject(estAgg),"error_pct"->JsObject(errors)),
      "per_series_error"->JsObject(distributions),"robust"->JsObject(robustResults))
    if !byLabel then base
    else
      val labels=el.filter(labelIndex.contains)
      val worst=operation("compare_worst") { k =>
        val rows=labels.zip(pairs(k)).filter(_._2._1!=0).map((l,p)=>(100*math.abs(p._2-p._1)/math.abs(p._1),l,p._1,p._2)).sortBy(-_._1).take(15)
        JsArray(rows.map((error,l,r,e)=>obj("label"->JsString(l),"real"->num(r),"estimated"->num(e),"error_pct"->num(error))))
      }
      val scatter=operation("compare_scatter")(k=>JsArray(pairs(k).zipWithIndex.filter((_,i)=>i%math.max(1,pairs(k).size/400)==0).map((p,_)=>arr(Seq(p._1,p._2)))))
      val groups=breakdownGroups(labels,context)
      val breakdowns=operation("compare_breakdowns")(k=>breakdown(pairs(k),groups))
      JsObject(base.fields+ ("specific"->obj("worst"->JsObject(worst),"scatter"->JsObject(scatter),"breakdowns"->JsObject(breakdowns))))

  private type BreakdownGroups = Map[String,Map[String,Vector[Int]]]

  private def breakdownGroups(labels: Vector[String],context: JsValue): BreakdownGroups =
    if context==empty then Map.empty
    else
      val cluster=context.field("cluster_of",empty);val lengths=context.field("length_of",empty);val cuts=context.field("length_cuts").values.map(_.number())
      val linkPattern="-[0-9]+-[0-9]+$".r
      def lengthKey(label: String): Option[String] =
        val link=linkPattern.replaceFirstIn(label, "")
        val value=lengths.field(link)
        def fmt(d: Double): String = BigDecimal(d).bigDecimal.stripTrailingZeros.toPlainString
        if value==JsNull || cuts.isEmpty then None
        else
          val index=cuts.count(value.number()>_)
          val low=if index==0 then "0" else fmt(cuts(index-1))
          Some(if index<cuts.size then s"$low–${fmt(cuts(index))} m" else s">${fmt(cuts.last)} m")
      val categories=Map[String,String=>Option[String]](
        "by_cluster"->(label=>Option(cluster.field(label)).filter(_!=JsNull).map(_.text())),
        "by_interval"->(label=>Some(label.split("-").drop(1).mkString("-")).filter(_.nonEmpty)),
        "by_length"->lengthKey)
      categories.flatMap { (name,key) =>
        val groups=labels.indices.flatMap(i=>key(labels(i)).map(_->i)).toVector.groupMap(_._1)(_._2)
        if groups.isEmpty then None else Some(name->groups)
      }

  private def breakdown(pairs: Vector[(Double,Double)],groups: BreakdownGroups): JsObject =
    JsObject(groups.map { (name,buckets) =>
      name->JsObject(buckets.map { (group,indices) =>
        // Breakdowns only publish these four statistics; rank correlations would sort each bucket twice.
        val rows=indices.map(pairs).filter((r,e)=>r.isFinite && e.isFinite)
        val stats=if rows.isEmpty then JsObject(Vector("n","wape","bias_pct","median_ape").map(_->JsNull).toMap)
        else
          val real=rows.map(_._1);val diffs=rows.map((r,e)=>e-r);val denominator=real.map(math.abs).sum
          obj("n"->JsNumber(rows.size),
            "wape"->num(if denominator>0 then 100*diffs.map(math.abs).sum/denominator else Double.NaN),
            "bias_pct"->num(if real.sum!=0 then 100*diffs.sum/real.sum else Double.NaN),
            "median_ape"->num(quantile(rows.filter(_._1>0).map((r,e)=>100*math.abs(e-r)/r),.5)))
        group->stats
      })
    })
