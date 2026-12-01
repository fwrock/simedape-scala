package org.interscity.htc.parity

import java.nio.file.{Files,Path}
import org.tslearn.decomposition.PCAModel
import spray.json.*
import Json.*

/** Opt-in fixed-seed storage benchmark; does not run training or touch services. */
object ModelStorageBenchmark:
  def main(args: Array[String]): Unit =
    val destination=Path.of(args.headOption.getOrElse("target/model-storage-benchmark.json"))
    val root=Files.createTempDirectory("model-storage-benchmark-")
    val n=50000;val rank=32;val length=64
    val random=new java.util.Random(413)
    val labels=Vector.tabulate(n)(i=>s"${i+1}-0-60")
    val weights=Array.fill(n,rank)(random.nextDouble())
    val pca=PCAModel(Array.fill(length)(0.0),Array.fill(rank,length)(random.nextDouble()),Array.fill(rank)(1.0),Array.fill(rank)(1.0/rank),n)
    val model=TrainedModel(Json.empty,labels,Clusters(Array.fill(n)(0),Array.fill(1,length)(0.0),Array(0)),Array.fill(n)(0.0),Array.fill(n)(1.0),Map.empty,
      Vector.tabulate(n)(i=>Vector(s"vehicle-$i")),Map(0->PCACluster(pca,(0 until n).toArray,weights,weights(0))),
      report=Some(ClusterReport(Json.empty,Map("synthetic"->ReportArray(Vector(n,4),Array.fill(n*4)(random.nextDouble()),"float64")))))
    try
      val file=root.resolve("model.simedape")
      val samples=(0 to 3).map { i=>
        val start=System.nanoTime();ModelIO.write(file,model);val written=System.nanoTime()
        val restored=ModelIO.read(file);val read=System.nanoTime()
        require(restored.pca(0).trainWeights.last.sameElements(weights.last))
        obj("iteration"->JsNumber(i),"write_seconds"->num((written-start)/1e9),"read_seconds"->num((read-written)/1e9),"file_bytes"->JsNumber(Files.size(file)))
      }
      val bean=java.lang.management.ManagementFactory.getThreadMXBean match
        case value: com.sun.management.ThreadMXBean if value.isThreadAllocatedMemorySupported=>
          value.setThreadAllocatedMemoryEnabled(true);Some(value)
        case _=>None
      val profiles=Vector(("full",true,true,true),("pca_inference",false,false,true),("dtw_inference",false,false,false))
      val reads=(for iteration<-0 to 3;(name,vehicles,report,pca)<-profiles yield
        val allocated=bean.map(_.getThreadAllocatedBytes(Thread.currentThread().getId))
        val start=System.nanoTime()
        val restored=ModelIO.read(file,includeVehicles=vehicles,includeReport=report,includePca=pca)
        val seconds=(System.nanoTime()-start)/1e9
        val bytes=bean.zip(allocated).headOption.map((b,previous)=>b.getThreadAllocatedBytes(Thread.currentThread().getId)-previous)
        val weights=restored.pca.valuesIterator.flatMap(_.trainWeights.iterator).map(_.length.toLong*8).sum
        val reports=restored.report.toVector.flatMap(_.arrays.values).map(_.values.length.toLong*8).sum
        require(restored.size==n)
        obj("iteration"->JsNumber(iteration),"profile"->JsString(name),"seconds"->num(seconds),
          "thread_allocated_bytes"->bytes.map(v=>JsNumber(v)).getOrElse(JsNull),"retained_pca_weight_bytes"->JsNumber(weights),"retained_report_value_bytes"->JsNumber(reports)))
      val result=obj("kind"->JsString("synthetic-storage"),"series"->JsNumber(n),"rank"->JsNumber(rank),"length"->JsNumber(length),"seed"->JsNumber(413),
        "samples"->JsArray(samples.toVector),"read_profiles"->JsArray(reads.toVector),"notes"->JsString("Iteration 0 is warm-up; same JVM and local filesystem. Read allocation counters are for the calling JVM thread, not retained heap, native memory or process peak RSS. Not an urban workload."))
      Json.write(destination,result);println(result.prettyPrint)
    finally ModelIO.deletePathSpools(root)
