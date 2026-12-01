package org.interscity.htc.parity

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.nio.file.{Files,Path}
import java.io.ByteArrayInputStream
import java.util.concurrent.{Executors,Callable,CountDownLatch,TimeUnit,CancellationException}
import java.util.concurrent.atomic.AtomicInteger
import scala.util.Using
import scala.jdk.CollectionConverters.*

private[parity] object LegacyMetricReference:
  def calculate(values: Array[Double],road: Road): Map[String,Double] =
    val capacity=road.length/7.5
    val speeds=values.map(n=>if n>=capacity then 1.0 else road.freeSpeed*(1-n/capacity))
    val occupancy=values.map(_/capacity*100)
    val indices=speeds.map(v=>math.max(.02,if road.freeSpeed==0 then 1.0 else v/road.freeSpeed))
    val km=(road.length+values.sliding(2).filter(p=>p.length==2 && p(1)>p(0)).map(p=>(p(1)-p(0))*road.length).sum)/1000
    Map("average_speed"->Metrics.geometric(speeds.toVector),"percentage_of_track"->Metrics.mean(occupancy.toVector),
      "average_vehicles"->Metrics.mean(values.toVector),"km_traveled"->km,"density_veh_km"->(Metrics.mean(values.toVector)/(road.length/1000)),
      "speed_index"->Metrics.mean(indices.map(math.min(_,1.0)).toVector),"delay_index"->(Metrics.mean(indices.map(1.0/_).toVector)-1),
      "peak_occupancy"->occupancy.max,"congested_time_pct"->(100.0*occupancy.count(_>=80)/occupancy.length))

class DtwIoSpec extends AnyFlatSpec with Matchers:
  private val source=Path.of(getClass.getResource("/parity/python-model.simedape").toURI)
  private def temporary(test: Path=>Unit): Unit =
    val root=Files.createTempDirectory("dtw-io-")
    try test(root) finally ModelIO.deletePathSpools(root)

  "Primitive metric calculation" should "match the former implementation including nonfinite and constant inputs" in {
    val random=new java.util.Random(519)
    val inputs=Vector(Array(0.0),Array(-0.0,0.0),Array(1.0,1.0),Array(Double.NaN,2.0),Array(1.0,Double.NaN),
      Array(Double.PositiveInfinity,1.0),Array(Double.NegativeInfinity,1.0))++Vector.fill(100)(Array.fill(1000)(random.nextDouble()*200-10))
    for input<-inputs;speed<-Vector(0.0,1.0,12.5) do
      val road=Road("x",100,1000,speed)
      val expected=LegacyMetricReference.calculate(input,road);val actual=Metrics.calculate(input,road)
      Metrics.keys.foreach { key=>
        withClue(s"$key, speed=$speed, input=${input.take(3).toVector}: ") {
          if expected(key).isNaN then actual(key).isNaN shouldBe true
          else java.lang.Double.doubleToLongBits(actual(key)) shouldBe java.lang.Double.doubleToLongBits(expected(key))
        }
      }
  }

  "DTW cache" should "reuse decoded disk fields across groups and clean up after its readers release" in temporary { root=>
    val cache=new DtwPathCache(root,diskLimit=16*1024*1024,memoryLimit=0)
    var decoded=0L;var hits=0
    val first=Using.resource(ModelIO.paths(source,0,maxInMemoryBytes=0,pathCache=Some(cache),
      progress=(_,done,total,_)=>if done==total then decoded+=done))(_.path(0))
    val decodedFirst=decoded
    val second=ModelIO.paths(source,0,maxInMemoryBytes=0,pathCache=Some(cache),
      progress=(_,done,total,_)=>if done==total then decoded+=done,cacheHit=(_,_)=>hits+=1)
    second.path(0) shouldBe first
    decoded shouldBe decodedFirst
    hits shouldBe ModelIO.pathKeys.size
    cache.close()
    // An already open lease remains readable, even after cache shutdown was requested.
    second.path(0) shouldBe first
    second.close();cache.close()
    Using.resource(Files.list(root))(_.count()) shouldBe 0L
  }

  it should "bypass entries above its cap without growing retained storage" in temporary { root=>
    val cache=new DtwPathCache(root,diskLimit=0,memoryLimit=0)
    try
      (1 to 2).foreach { _=>Using.resource(ModelIO.paths(source,0,maxInMemoryBytes=0,pathCache=Some(cache)))(_.path(0)) }
      cache.stats.fields("disk_bytes") shouldBe spray.json.JsNumber(0)
      cache.stats.fields("memory_bytes") shouldBe spray.json.JsNumber(0)
    finally cache.close()
    Using.resource(Files.list(root))(_.count()) shouldBe 0L
  }

  it should "not publish a partially decoded or cancelled entry and release its reservation" in temporary { root=>
    val before=DtwPathCache.diskBudget.reserved
    val cache=new DtwPathCache(root,diskLimit=8*1024*1024,memoryLimit=0)
    val bytes=2*1024*1024;val payload=Npy.header("|u1",Seq(bytes))++new Array[Byte](bytes)
    var copied=0L
    try
      intercept[CancellationException] {
        cache.read("cancelled",()=>new ByteArrayInputStream(payload),0,
          ()=>if copied>0 then throw new CancellationException("test"),(done,_,_)=>copied=done,_=>fail("Unexpected cache hit"))
      }
      DtwPathCache.diskBudget.reserved shouldBe before
    finally cache.close()
    Using.resource(Files.list(root))(_.count()) shouldBe 0L
  }

  "DTW translation" should "share a traversal and overwrite reusable buffers without changing results" in {
    Using.resource(ModelIO.paths(source,0)) { paths=>
      val model=ModelIO.read(source);val a=model.clusters.centroids(0);val b=a.map(_+2)
      val out=Array.fill(a.length)(99.0);val other=out.clone()
      for i<-0 until paths.size do
        val expected=paths.translate(i,a);val expectedOther=paths.translate(i,b)
        paths.translatePairInto(i,a,out,b,other)
        out.toVector shouldBe expected.toVector
        other.toVector shouldBe expectedOther.toVector
    }
  }

  "Virtual-thread I/O" should "bound blocking operations independently and leave actor admission bounded" in {
    val executor=Executors.newVirtualThreadPerTaskExecutor()
    val started=new CountDownLatch(BlockingIo.parallelism);val release=new CountDownLatch(1)
    val active=new AtomicInteger;val peak=new AtomicInteger
    try
      val tasks=Vector.fill(BlockingIo.parallelism+2)(executor.submit(new Callable[Boolean]:
        def call(): Boolean=BlockingIo() {
          val n=active.incrementAndGet();peak.accumulateAndGet(n,(a,b)=>math.max(a,b));started.countDown()
          try {require(release.await(10,TimeUnit.SECONDS));Thread.currentThread().isVirtual}
          finally active.decrementAndGet()
        }
      ))
      started.await(5,TimeUnit.SECONDS) shouldBe true
      peak.get() shouldBe BlockingIo.parallelism
      ActorRuntime.scoped { _=>StageActors.one()(_=>Thread.currentThread().isVirtual) shouldBe true }
      release.countDown();tasks.foreach(_.get(10,TimeUnit.SECONDS) shouldBe true)
      peak.get() shouldBe BlockingIo.parallelism
    finally {release.countDown();executor.shutdownNow()}
  }

  "Cache identity" should "invalidate cached fields when the archive at the same path is replaced" in temporary { root=>
    import org.interscity.htc.data.Models.WarpingStep
    val folder=root.resolve("source")
    val file=ModelIO.writePaths(folder,0,1,Iterator(List(WarpingStep(0,0,1.0,false))),"float64")
    val modified=Files.getLastModifiedTime(file)
    val cache=new DtwPathCache(root.resolve("cache"),diskLimit=1024*1024,memoryLimit=0)
    try
      Using.resource(ModelIO.paths(folder,0,maxInMemoryBytes=0,pathCache=Some(cache)))(_.path(0).head.cost) shouldBe 1.0
      ModelIO.writePaths(folder,0,1,Iterator(List(WarpingStep(0,0,3.0,false))),"float64")
      Files.setLastModifiedTime(file,modified)
      Using.resource(ModelIO.paths(folder,0,maxInMemoryBytes=0,pathCache=Some(cache)))(_.path(0).head.cost) shouldBe 3.0
    finally cache.close()
  }

  it should "reload a truncated cached file instead of reconstructing from damaged data" in temporary { root=>
    val cache=new DtwPathCache(root,diskLimit=16*1024*1024,memoryLimit=0)
    try
      val expected=Using.resource(ModelIO.paths(source,0,maxInMemoryBytes=0,pathCache=Some(cache)))(_.path(0))
      val file=Using.resource(Files.walk(root))(_.iterator().asScala.find(Files.isRegularFile(_)).get)
      Files.write(file,Array.emptyByteArray)
      Using.resource(ModelIO.paths(source,0,maxInMemoryBytes=0,pathCache=Some(cache)))(_.path(0)) shouldBe expected
    finally cache.close()
  }

  it should "keep bypassed working files readable until outstanding readers close" in temporary { root=>
    val cache=new DtwPathCache(root,diskLimit=0,memoryLimit=0)
    val paths=ModelIO.paths(source,0,maxInMemoryBytes=0,pathCache=Some(cache))
    val expected=paths.path(0)
    cache.close()
    paths.path(0) shouldBe expected
    paths.close();cache.close()
    Using.resource(Files.list(root))(_.count()) shouldBe 0L
  }
