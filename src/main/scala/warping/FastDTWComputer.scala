package org.interscity.htc.warping

import org.interscity.htc.data.Models.*
import scala.collection.mutable.ListBuffer

/** Multiresolution FastDTW with a projected corridor and configurable refinement radius.
 * Uses squared Euclidean costs, rooted cumulative costs and signed steps for the
 * existing translation format. Endpoints are fixed; this is not exact DTW with psi=2.
 */
object FastDTWComputer:
  def warpingPath(a: Array[Double],b: Array[Double],radius: Int=1,check: ()=>Unit=()=>()): (WarpingPath,Double) =
    require(a.nonEmpty && b.nonEmpty && radius>=0 && radius<=128,"FastDTW requires nonempty inputs and radius in [0,128]")
    def reduce(x: Array[Double]): Array[Double] =
      Array.tabulate((x.length+1)/2)(i=>if 2*i+1<x.length then (x(2*i)+x(2*i+1))/2 else x(2*i))
    def compute(x: Array[Double],y: Array[Double]): (WarpingPath,Double) =
      check()
      val first=Array.fill(x.length)(0)
      val last=Array.fill(x.length)(y.length-1)
      if math.min(x.length,y.length)>radius+2 then
        val coarse=compute(reduce(x),reduce(y))._1
        java.util.Arrays.fill(first,y.length)
        java.util.Arrays.fill(last,-1)
        coarse.foreach { step=>
          check()
          // Expand coarse cells, then project both children into full resolution.
          val lo=math.max(0,2*(step.i-radius));val hi=math.min(x.length-1,2*(step.i+radius)+1)
          val left=math.max(0,2*(step.j-radius));val right=math.min(y.length-1,2*(step.j+radius)+1)
          for i<-lo to hi do
            first(i)=math.min(first(i),left);last(i)=math.max(last(i),right)
        }
      val rows=new Array[Array[Double]](x.length)
      def get(i: Int,j: Int): Double =
        if i<0 || j<0 then if i == -1 && j == -1 then 0.0 else Double.PositiveInfinity
        else if j<first(i) || j>last(i) then Double.PositiveInfinity
        else rows(i)(j-first(i))
      for i<-x.indices do
        check()
        rows(i)=Array.fill(math.max(0,last(i)-first(i)+1))(Double.PositiveInfinity)
        for j<-first(i) to last(i) do
          val delta=x(i)-y(j)
          rows(i)(j-first(i))=delta*delta+math.min(get(i-1,j-1),math.min(get(i-1,j),get(i,j-1)))
      val distance=math.sqrt(get(x.length-1,y.length-1))
      require(distance.isFinite,"FastDTW found no finite path")
      var i=x.length-1;var j=y.length-1
      val reversed=ListBuffer.empty[WarpingStep]
      while i>=0 && j>=0 do
        check()
        reversed+=WarpingStep(i,j,math.sqrt(get(i,j)),x(i)>y(j))
        val diag=get(i-1,j-1);val up=get(i-1,j);val left=get(i,j-1)
        val best=math.min(diag,math.min(up,left))
        if best==diag then {i-=1;j-=1} else if best==up then i-=1 else j-=1
      (reversed.toList.reverse,distance)
    compute(a,b)
