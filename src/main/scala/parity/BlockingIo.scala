package org.interscity.htc.parity

import java.io.{BufferedWriter,FilterOutputStream,OutputStreamWriter}
import java.nio.file.{Files,Path}
import java.nio.charset.StandardCharsets
import java.util.concurrent.{Callable,Executors,Semaphore,TimeUnit,ExecutionException}

/** Virtual threads release carrier threads during blocking I/O; permits bound actual I/O concurrency. */
private[parity] object BlockingIo:
  val parallelism: Int = sys.env.get("SIMEDAPE_IO_WORKERS").fold(2)(_.toInt)
  require(parallelism>=1 && parallelism<=64,"SIMEDAPE_IO_WORKERS must be in [1,64]")
  private val permits=new Semaphore(parallelism,true)
  private val nested=new ThreadLocal[Boolean]:
    override def initialValue(): Boolean=false
  private val executor=Executors.newVirtualThreadPerTaskExecutor()
  def apply[A](check: ()=>Unit=()=>())(body: =>A): A =
    if nested.get() then body
    else if Thread.currentThread().isVirtual then
      while !permits.tryAcquire(50,TimeUnit.MILLISECONDS) do check()
      nested.set(true)
      try {check();body} finally {nested.remove();permits.release()}
    else
      val future=executor.submit(new Callable[A]:
        def call(): A=apply(check)(body)
      )
      try future.get()
      catch
        case error: ExecutionException=>throw error.getCause
        case error: InterruptedException=>future.cancel(true);Thread.currentThread().interrupt();throw error
  def writer(path: Path): BufferedWriter =
    val stream=apply() { Files.newOutputStream(path) }
    val bounded=new FilterOutputStream(stream):
      override def write(bytes: Array[Byte],offset: Int,length: Int): Unit=apply() { out.write(bytes,offset,length) }
      override def write(value: Int): Unit=apply() { out.write(value) }
      override def flush(): Unit=apply() {out.flush()}
      override def close(): Unit=apply() {out.close()}
    new BufferedWriter(new OutputStreamWriter(bounded,StandardCharsets.UTF_8),65536)
