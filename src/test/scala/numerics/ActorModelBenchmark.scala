package org.interscity.htc.parity

import java.lang.management.ManagementFactory
import java.nio.file.{Files,Path}
import java.util.concurrent.{Executors,TimeUnit}
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters.*
import scala.util.Using
import spray.json.*
import Json.*

/** Opt-in PCA/variant smoke using the persistent runtime, with no simulator execution. */
object ActorModelBenchmark:
  def main(args: Array[String]): Unit = ActorRuntime.scoped { runtime=>
    val root=Files.createTempDirectory("actor-model-benchmark-")
    val memory=ManagementFactory.getMemoryMXBean
    val rows=Vector.tabulate(1536)(i=>Series(i.toString,0,60,Array.tabulate(96)(j=>math.sin(i*0.03+j*0.4)+math.cos(j*0.13+i%8)+i*0.001),Vector.empty))
    val data=Sources.prepare(Dataset(rows,Map.empty,Map.empty,"actor-model-benchmark"),96)
    val clusters=Clusters(Array.tabulate(rows.size)(_%8),Array.tabulate(8)(data.normalized(_)),Array.tabulate(8)(identity))
    val model=TrainedModel(Json.empty,rows.map(_.label),clusters,data.means,data.stds,Map.empty,rows.map(_.vehicles))
    val source=root.resolve("reference.simedape")
    Using.resource(getClass.getResourceAsStream("/parity/python-model.simedape"))(stream=>Files.copy(stream,source))
    val fixture=Using.resource(getClass.getResourceAsStream("/parity/estimation-reference.json"))(s=>new String(s.readAllBytes(),java.nio.charset.StandardCharsets.UTF_8).parseJson)
    fixture.field("partial_labels").names.zip(fixture.field("partial").values).foreach { (label,values)=>
      val link=label.replaceFirst("-[0-9]+-[0-9]+$", "")
      Files.writeString(root.resolve(s"$link.csv"),"time;vehicle;count\n"+values.values.zipWithIndex.map((v,j)=>s"${j+1};v$j;${v.number()}").mkString("\n"))
    }
    val cfg=RunConfig(obj("scenario_dir"->JsString(root.toString),"intervals"->obj("end_time"->JsNumber(3600),"interval_size"->JsNumber(3600))))
    var serial=0
    def work(phase: String,workers: Int): Unit =
      if phase=="pca_train" then require(Training.pca(model,data,5,workers=workers).pca.size==8)
      else
        serial+=1
        val status=new Pipeline(cfg,root.resolve(s"variants-$serial"),Some(source)).variants(Variants.catalog.map(_.key),"",25,"result",workers)()
        require(status.fields.values.forall(_.field("ok").bool()),"A variant failed")
    def measure(phase: String,workers: Int,iteration: Int): JsObject =
      val peak=new AtomicLong(memory.getHeapMemoryUsage.getUsed)
      val sampler=Executors.newSingleThreadScheduledExecutor()
      sampler.scheduleAtFixedRate(new Runnable {
        def run(): Unit = {peak.accumulateAndGet(memory.getHeapMemoryUsage.getUsed,(a,b)=>math.max(a,b));()}
      },0,5,TimeUnit.MILLISECONDS)
      val start=System.nanoTime()
      try work(phase,workers)
      finally {sampler.shutdownNow();sampler.awaitTermination(5,TimeUnit.SECONDS)}
      obj("phase"->JsString(phase),"workers"->JsNumber(workers),"iteration"->JsNumber(iteration),"seconds"->num((System.nanoTime()-start)/1e9),"sampled_jvm_heap_peak_bytes"->JsNumber(peak.get()))
    try
      for phase<-Vector("pca_train","estimation_variants");workers<-Vector(1,4) do work(phase,workers)
      val results=(for iteration<-1 to 3;phase<-Vector("pca_train","estimation_variants");workers<- (if iteration%2==1 then Vector(1,4) else Vector(4,1)) yield measure(phase,workers,iteration)).toVector
      val result=obj("kind"->JsString("synthetic-model-actor-smoke"),"worker_budget"->JsNumber(runtime.budget),"pca_series"->JsNumber(rows.size),"pca_length"->JsNumber(96),"pca_clusters"->JsNumber(8),"variants"->JsNumber(100),"results"->JsArray(results),
        "notes"->JsString("Three warmed repetitions, alternating worker order, shared runtime already active; estimation uses the small Python parity fixture. Includes file output. Shared sbt JVM heap samples are not isolated RSS or native memory."))
      val destination=Path.of(args.headOption.getOrElse("output/actor-model-benchmark.json"))
      Files.createDirectories(destination.toAbsolutePath.getParent);Json.write(destination,result);println(result.prettyPrint)
    finally Using.resource(Files.walk(root))(_.iterator().asScala.toVector.reverse.foreach(Files.delete(_)))
  }
