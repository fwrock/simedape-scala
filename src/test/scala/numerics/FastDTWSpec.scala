package org.interscity.htc.parity

import org.interscity.htc.warping.FastDTWComputer
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class FastDTWSpec extends AnyFlatSpec with Matchers:
  "FastDTW" should "match an independent full DTW oracle when the refinement covers the whole matrix" in {
    val a=Array(0.0,1.0,3.0,2.0,0.0,4.0)
    val b=Array(1.0,2.0,1.0,0.0,3.0)
    val costs=Array.fill(a.length+1,b.length+1)(Double.PositiveInfinity)
    costs(0)(0)=0
    for i<-a.indices;j<-b.indices do
      costs(i+1)(j+1)=math.pow(a(i)-b(j),2)+Seq(costs(i)(j),costs(i)(j+1),costs(i+1)(j)).min
    val (path,distance)=FastDTWComputer.warpingPath(a,b,128)
    distance shouldBe math.sqrt(costs.last.last) +- 1e-12
    path.foreach(s=>s.cost shouldBe math.sqrt(costs(s.i+1)(s.j+1)) +- 1e-12)
  }

  it should "produce connected endpoint-to-endpoint paths and cumulative squared costs after recursive refinement" in {
    for radius<-Vector(0,1,3);length<-Vector(1,3,33,65) do
      val a=Array.tabulate(length)(i=>math.sin(i*.3))
      val b=Array.tabulate(length*2+1)(i=>math.sin(i*.15)+.1)
      val (path,distance)=FastDTWComputer.warpingPath(a,b,radius)
      (path.head.i,path.head.j) shouldBe (0,0)
      (path.last.i,path.last.j) shouldBe (a.length-1,b.length-1)
      var cumulative=0.0
      path.foreach { step=>
        cumulative+=math.pow(a(step.i)-b(step.j),2)
        step.cost shouldBe math.sqrt(cumulative) +- 1e-10
        step.descending shouldBe (a(step.i)>b(step.j))
      }
      path.sliding(2).filter(_.size==2).foreach { pair=>
        Set((0,1),(1,0),(1,1)) should contain ((pair(1).i-pair(0).i,pair(1).j-pair(0).j))
      }
      distance shouldBe path.last.cost
    val same=Array.tabulate(257)(i=>math.sin(i*.2))
    FastDTWComputer.warpingPath(same,same)._2 shouldBe 0.0
  }

  it should "validate its radius and propagate cancellation during refinement" in {
    intercept[IllegalArgumentException](FastDTWComputer.warpingPath(Array(1.0),Array(1.0),-1))
    intercept[IllegalArgumentException](FastDTWComputer.warpingPath(Array.emptyDoubleArray,Array(1.0)))
    intercept[java.util.concurrent.CancellationException] {
      FastDTWComputer.warpingPath(Array.fill(100)(0.0),Array.fill(100)(1.0),check=()=>throw new java.util.concurrent.CancellationException())
    }
  }
