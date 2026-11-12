package org.interscity.htc.parity
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.nio.file.Files
import java.util.concurrent.CancellationException

class PcaCheckpointSpec extends AnyFlatSpec with Matchers:
  "PCA checkpoints" should "retain completed clusters after interruption and restore their fits and weights" in ActorRuntime.scoped { _=>
    val root=Files.createTempDirectory("pca-checkpoint-")
    try
      val rows=Vector.tabulate(12)(i=>Series(i.toString,0,20,Array.tabulate(10)(j=>math.sin(i*.3+j*.4)+i*.2),Vector("v")))
      val data=Sources.prepare(Dataset(rows,Map.empty,Map.empty,"fixture"),10)
      val clusters=Clusters(Array.tabulate(rows.size)(_%2),Array(data.normalized(0),data.normalized(1)),Array(0,1))
      val model=TrainedModel(Json.empty,rows.map(_.label),clusters,data.means,data.stds,Map.empty,rows.map(_.vehicles))
      val signature=DtwArtifacts.signature(model)
      intercept[CancellationException] {
        Training.pca(model,data,2,workers=1,onCluster=(k,pca)=>{
          PcaArtifacts.save(root,model,2,k,pca,signature,()=>())
          throw new CancellationException("interrupted after durable cluster")
        })
      }
      val cached=PcaArtifacts.load(root,model,2,signature,()=>())
      cached.keySet shouldBe Set(0)
      PcaArtifacts.load(root,model,3,signature,()=>()) shouldBe Map.empty
      PcaArtifacts.load(root,model,2,"different clustering",()=>()) shouldBe Map.empty
      val logs=scala.collection.mutable.ArrayBuffer.empty[String]
      val result=Training.pca(model,data,2,workers=2,recovered=cached,progress=m=>{logs+=m;()})
      result.pca.size shouldBe 2
      result.pca(0).trainWeights.map(_.toVector).toVector shouldBe cached(0).trainWeights.map(_.toVector).toVector
      logs.exists(_.contains("restored saved fit")) shouldBe true
      result.pca(1).model.varianceRatio().sum should be > 0d
    finally ModelIO.deletePathSpools(root)
  }
