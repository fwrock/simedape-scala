package org.interscity.htc.parity

import java.io.{EOFException,InputStream}
import java.nio.ByteBuffer
import java.nio.charset.{CodingErrorAction,StandardCharsets}
import spray.json.*
import Json.*

final case class ClickHouseReadStats(queryId: String,format: String,rows: Long,bytes: Long,
  headersSeconds: Option[Double],totalSeconds: Double,sampledHeapPeakBytes: Long,completed: Boolean):
  def json: JsObject = obj("query_id"->JsString(queryId),"format"->JsString(format),
    "rows"->JsNumber(rows),"response_bytes"->JsNumber(bytes),
    "headers_seconds"->headersSeconds.map(num).getOrElse(JsNull),"total_seconds"->num(totalSeconds),
    "rows_per_second"->num(if totalSeconds>0 then rows/totalSeconds else 0),
    "sampled_heap_peak_bytes"->JsNumber(sampledHeapPeakBytes),"completed"->JsBoolean(completed))

/** Fixed wire schema: String, Float64, String, Float64, selected explicitly by the query. */
private[parity] object ClickHouseFlowReader:
  private val MaxStringBytes=16*1024*1024

  def binary(input: InputStream,withEventType: Boolean=false): Iterator[FlowEvent] = new Iterator[FlowEvent]:
    private var first = -2
    private val utf8=StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT)
    private def byte(): Int =
      val value=input.read()
      if value<0 then throw EOFException("Truncated ClickHouse RowBinary row")
      value
    private def string(initial: Int): String =
      var part=initial;var length=0L;var shift=0
      while (part & 0x80)!=0 do
        require(shift<21,"Invalid ClickHouse RowBinary string length")
        length|=(part & 0x7f).toLong << shift
        shift+=7;part=byte()
      length|=part.toLong << shift
      require(length<=MaxStringBytes,"ClickHouse RowBinary string exceeds 16 MiB")
      val bytes=input.readNBytes(length.toInt)
      if bytes.length!=length then throw EOFException("Truncated ClickHouse RowBinary string")
      utf8.reset().decode(ByteBuffer.wrap(bytes)).toString
    private def double(): Double =
      var bits=0L;var shift=0
      while shift<64 do {bits|=byte().toLong << shift;shift+=8}
      java.lang.Double.longBitsToDouble(bits)
    def hasNext: Boolean =
      if first == -2 then first=input.read()
      first >= 0
    def next(): FlowEvent =
      if !hasNext then throw new java.util.NoSuchElementException("End of ClickHouse RowBinary stream")
      val link=string(first);first = -2
      val tick=double();val vehicle=string(byte());val count=double()
      FlowEvent(link,tick,vehicle,count,if withEventType then string(byte()) else "")
