package example

import cats.effect.{IO, Resource}
import cats.syntax.all.*
import com.sun.net.httpserver.HttpServer
import munit.CatsEffectSuite
import software.amazon.awssdk.http.SdkHttpMethod
import software.amazon.awssdk.http.async.{
  AsyncExecuteRequest,
  SdkAsyncHttpClient,
  SdkAsyncHttpResponseHandler,
  SdkHttpContentPublisher,
  SimpleSubscriber
}
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient
import software.amazon.awssdk.http.{SdkHttpFullRequest, SdkHttpResponse}

import java.net.{InetAddress, InetSocketAddress, URI}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.util.Optional
import java.util.concurrent.atomic.AtomicReference
import org.reactivestreams.{Subscriber, Subscription}

class NettyCompatibilityTest extends CatsEffectSuite {

  private def localServer: Resource[IO, HttpServer] =
    Resource.make(IO.blocking {
      val server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress, 0), 0)
      server.createContext("/", exchange => {
        val response = "ok".getBytes(StandardCharsets.UTF_8)
        exchange.sendResponseHeaders(200, response.length.toLong)
        val output = exchange.getResponseBody
        try output.write(response)
        finally output.close()
      })
      server.start()
      server
    })(server => IO.blocking(server.stop(0)))

  private val nettyClient: Resource[IO, SdkAsyncHttpClient] =
    Resource.make(IO.blocking(NettyNioAsyncHttpClient.builder().build()))(client =>
      IO.blocking(client.close()))

  private val emptyBody = new SdkHttpContentPublisher {
    override def contentLength(): Optional[java.lang.Long] = Optional.of(0L)
    override def subscribe(subscriber: Subscriber[? >: ByteBuffer]): Unit =
      subscriber.onSubscribe(new Subscription {
        override def request(elements: Long): Unit =
          if (elements > 0) subscriber.onComplete()
        override def cancel(): Unit = ()
      })
  }

  test("AWS Netty HTTP client is compatible with the example dependency graph") {
    (localServer, nettyClient).tupled.use { case (server, client) =>
      val uri = URI.create(s"http://127.0.0.1:${server.getAddress.getPort}/")
      val request = SdkHttpFullRequest
        .builder()
        .uri(uri)
        .method(SdkHttpMethod.GET)
        .build()
      val response = new AtomicReference[SdkHttpResponse]()
      val body = new StringBuilder
      val handler = new SdkAsyncHttpResponseHandler {
        override def onHeaders(value: SdkHttpResponse): Unit = response.set(value)
        override def onStream(
            publisher: org.reactivestreams.Publisher[ByteBuffer]): Unit =
          publisher.subscribe(new SimpleSubscriber(buffer =>
            body.append(StandardCharsets.UTF_8.decode(buffer))))
        override def onError(error: Throwable): Unit = ()
      }
      val execute = AsyncExecuteRequest
        .builder()
        .request(request)
        .requestContentPublisher(emptyBody)
        .responseHandler(handler)
        .build()

      IO.fromCompletableFuture(IO(client.execute(execute))).map { _ =>
        assertEquals(response.get().statusCode(), 200)
        assertEquals(body.result(), "ok")
      }
    }
  }
}
