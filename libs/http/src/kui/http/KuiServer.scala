package kui.http

import java.net.BindException
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration.{DurationInt, FiniteDuration}

import cats.effect.kernel.{Async, Resource}
import cats.effect.std.Dispatcher
import cats.syntax.all.*
import io.netty.buffer.Unpooled
import io.netty.channel.{ChannelDuplexHandler, ChannelFutureListener, ChannelHandlerContext, ChannelPromise}
import io.netty.handler.codec.http.{
  DefaultFullHttpResponse,
  FullHttpRequest,
  HttpContent,
  HttpDecoderConfig,
  HttpHeaderNames,
  HttpHeaderValues,
  HttpRequest,
  HttpResponse,
  HttpResponseStatus,
  HttpServerCodec,
  HttpServerExpectContinueHandler,
  HttpUtil,
  HttpVersion,
  LastHttpContent
}
import io.netty.util.ReferenceCountUtil
import org.typelevel.log4cats.StructuredLogger
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.Interceptor
import sttp.tapir.server.netty.NettyConfig
import sttp.tapir.server.netty.cats.{NettyCatsServer, NettyCatsServerOptions}

import kui.config.ServerConfig

/** The HTTP server every KUI process runs.
  *
  * It is one function rather than something each `app` assembles for itself, because "how this process serves
  * HTTP" is a decision the product makes once: the same error body, the same base path handling, the same
  * interceptor order, the same behaviour when the port is taken. An operator who has learned one KUI service
  * has learned all of them, and that only stays true if there is one place where it is decided.
  *
  * The server is `tapir-netty-server-cats` (ADR-003). The long-lived streaming that KUI depends on was
  * measured on exactly this stack before it was committed to: a connection held open past ten minutes carried
  * 612 events with no drift, each flushed individually, and the producing fiber was cancelled 8 ms after the
  * client went away.
  */
object KuiServer {

  /** How long a stopping server waits for in-flight requests. See `resource`'s `gracefulShutdown`. */
  val DefaultGracefulShutdown: FiniteDuration = 10.seconds

  /** An 8 KiB cursor needs additional space for the route, prefix, query options and HTTP framing. Keep this
    * envelope aligned with deployment/frontend/entrypoint.sh and any outer proxy.
    */
  val MaxRequestLineBytes: Int = 16 * 1024

  /** Default ceiling for an inbound HTTP request body before Tapir buffers or decodes it.
    *
    * Applied in the Netty pipeline directly after `HttpServerCodec` so unauthenticated callers cannot force
    * unbounded heap buffering on routes that decode JSON bodies before principal verification (for example
    * `SecuredRoutes.withBody` or public login routes).
    */
  val DefaultMaxRequestBodyBytes: Long = 16L * 1024L * 1024L

  /** How long a request may take before Netty stops waiting for the handler and closes the connection.
    *
    * Set here rather than inherited from Tapir's default, because it is one half of a pair and the pair has
    * to be read together. Netty's answer to a handler that overruns is a bare `503`: no body, no `KUI-...`
    * code, no correlation id and no `X-Kui-Correlation-Id` header — the one failure shape KUI never otherwise
    * produces, and one a browser can only report as its own inability to read the answer.
    *
    * So nothing KUI serves may be allowed to reach it. The other half of the pair is the gateway's
    * per-service call timeout (`UpstreamServiceConfig.DefaultTimeout`, ten seconds, applied in both
    * deployment shapes by `SttpServiceClient`), which is what actually bounds a request that is waiting on a
    * Kafka broker that has gone away. Raise a service's timeout above this number and the server starts
    * answering first.
    *
    * Thirty rather than Tapir's own twenty, so that the ten-second call bound has room to be exceeded and
    * still lose the race. Two browser requests for the same unreachable cluster queue behind one Kafka
    * client: the second waits for the first to give up and then times out itself, and one measured against
    * the quickstart with its broker stopped took 20.008 seconds end to end. At Tapir's default that is a coin
    * toss between KUI's answer and Netty's.
    *
    * It does not bound a Server-Sent Events stream: the response begins immediately and the timeout is on
    * beginning it, not on finishing it.
    */
  val DefaultResponseTimeout: FiniteDuration = 30.seconds

  /** Where the server actually ended up listening.
    *
    * The port is worth returning rather than assuming: a test binds port `0` and asks the operating system to
    * choose, and this is how it learns which one it got.
    */
  final case class ServerBinding(host: String, port: Int, basePath: String)

  object ServerBinding {
    given CanEqual[ServerBinding, ServerBinding] = CanEqual.derived
  }

  /** Starts the server, and stops it when the resource closes.
    *
    * The endpoints are prefixed with the configured base path here, so no contract and no service has to know
    * it exists.
    *
    * @param endpoints
    *   the routes to serve, in the order they should be matched
    * @param interceptors
    *   the cross-cutting concerns, outermost first — correlation, tracing, metrics, then the error handling
    *   from [[ErrorInterceptor]]. They are supplied rather than assembled here so a composition root can add
    *   its own (authentication, in the gateway) without this module knowing about them.
    * @param gracefulShutdown
    *   how long a stopping server waits for the requests already in flight to finish. Ten seconds in
    *   production, so a rolling deployment does not cut anyone off mid-response; suites set it to a few
    *   milliseconds, because a suite that starts and stops thirty servers would otherwise spend five minutes
    *   waiting for connections that are already closed.
    */
  def resource[F[_]: Async](
      config: ServerConfig,
      endpoints: List[ServerEndpoint[Fs2Streams[F], F]],
      interceptors: List[Interceptor[F]],
      logger: StructuredLogger[F],
      gracefulShutdown: FiniteDuration = DefaultGracefulShutdown
  ): Resource[F, ServerBinding] =
    resource(config, endpoints, interceptors, logger, gracefulShutdown, DefaultMaxRequestBodyBytes)

  /** Starts the server with an explicit inbound request body byte limit, and stops it when the resource
    * closes.
    */
  def resource[F[_]: Async](
      config: ServerConfig,
      endpoints: List[ServerEndpoint[Fs2Streams[F], F]],
      interceptors: List[Interceptor[F]],
      logger: StructuredLogger[F],
      gracefulShutdown: FiniteDuration,
      maxRequestBodyBytes: Long
  ): Resource[F, ServerBinding] = {
    require(maxRequestBodyBytes >= 0L, "maxRequestBodyBytes must not be negative")
    val basePath = BasePath.normalize(config.basePath)

    for {
      dispatcher <- Dispatcher.parallel[F]
      routes = BasePath.prefixAll(basePath, endpoints)
      options = NettyCatsServerOptions.default[F](dispatcher).copy(interceptors = interceptors)
      server = NettyCatsServer[F](
        options,
        NettyConfig.default
          .withGracefulShutdownTimeout(gracefulShutdown)
          .copy(requestTimeout = Some(DefaultResponseTimeout), serverHeader = None)
          .initPipeline { config => (pipeline, handler) =>
            // Retain Tapir's TLS, streaming and compression handlers; customize the decoder limit and
            // enforce the inbound request body byte ceiling before HttpStreamsServerHandler buffers bodies.
            NettyConfig.defaultInitPipeline(config)(pipeline, handler)
            val codecName = pipeline.context(classOf[HttpServerCodec]).name()
            val _ = pipeline.replace(
              classOf[HttpServerCodec],
              codecName,
              new HttpServerCodec(new HttpDecoderConfig().setMaxInitialLineLength(MaxRequestLineBytes))
            )
            val _ = pipeline.addAfter(
              codecName,
              "requestBodyLimitHandler",
              new RequestBodyLimitHandler(maxRequestBodyBytes)
            )
            val _ = pipeline.addAfter(
              "requestBodyLimitHandler",
              "expectContinueHandler",
              new HttpServerExpectContinueHandler()
            )
            ()
          }
      )
        .host(config.host.value)
        .port(config.port.value)
        .addEndpoints(routes)
      binding <- Resource.make(start(server, config, logger))(b => Async[F].defer(b.stop()))
      _ <- Resource.eval(
        logger.info(
          Map("host" -> binding.hostName, "port" -> binding.port.toString, "basePath" -> basePath)
        )(s"listening on http://${binding.hostName}:${binding.port}${basePath}")
      )
    } yield ServerBinding(binding.hostName, binding.port, basePath)
  }

  /** Enforces a hard inbound request body byte limit directly after `HttpServerCodec`, rejecting both
    * oversized `Content-Length` headers and chunked streams with `413 Payload Too Large` before downstream
    * handlers buffer the request body while preserving HTTP/1.1 exchange boundaries across `1xx` interim
    * responses, early final responses, and keep-alive pipelining.
    */
  final private class RequestBodyLimitHandler(maxRequestBodyBytes: Long) extends ChannelDuplexHandler {
    private val state = new AtomicReference[ChannelState](ChannelState.Initial)

    override def channelRead(ctx: ChannelHandlerContext, msg: AnyRef): Unit =
      state.get().rejection match {
        case RejectionState.None =>
          msg match {
            case request: HttpRequest =>
              val declaredLength = HttpUtil.getContentLength(request, -1L)
              val inlineBytes = request match {
                case full: FullHttpRequest => full.content().readableBytes().toLong
                case _ => 0L
              }
              if declaredLength > maxRequestBodyBytes || inlineBytes > maxRequestBodyBytes then
                rejectOnRequest(ctx, request.protocolVersion(), msg)
              else {
                val current = state.get()
                state.set(
                  current.copy(
                    bytesRead = inlineBytes,
                    protocolVersion = request.protocolVersion(),
                    requestsForwarded = current.requestsForwarded + 1L
                  )
                )
                val _ = ctx.fireChannelRead(msg)
              }

            case content: HttpContent =>
              val current = state.get()
              val chunkBytes = content.content().readableBytes().toLong
              if chunkBytes > maxRequestBodyBytes - current.bytesRead then rejectOnContent(ctx, msg)
              else {
                state.set(current.copy(bytesRead = current.bytesRead + chunkBytes))
                val _ = ctx.fireChannelRead(msg)
              }

            case _ =>
              val _ = ctx.fireChannelRead(msg)
          }

        case _ =>
          val _ = ReferenceCountUtil.release(msg)
      }

    override def write(ctx: ChannelHandlerContext, msg: AnyRef, promise: ChannelPromise): Unit = {
      val current = state.get()
      current.rejection match {
        case RejectionState.Done =>
          val _ = ReferenceCountUtil.release(msg)
          val _ = promise.trySuccess()

        case _ =>
          val updated = msg match {
            case response: HttpResponse =>
              if response.status().code() >= 200 then
                response match {
                  case _: LastHttpContent =>
                    current.copy(
                      finalResponseStarted = false,
                      responsesCompleted = current.responsesCompleted + 1L
                    )
                  case _ =>
                    current.copy(finalResponseStarted = true)
                }
              else current

            case _: LastHttpContent =>
              if current.finalResponseStarted then
                current.copy(
                  finalResponseStarted = false,
                  responsesCompleted = current.responsesCompleted + 1L
                )
              else current

            case _ => current
          }

          updated.rejection match {
            case RejectionState.Pending413(afterCompletedCount, version)
                if updated.responsesCompleted >= afterCompletedCount && !updated.finalResponseStarted =>
              state.set(updated.copy(rejection = RejectionState.Done))
              val _ = ctx.write(msg, promise)
              write413AndClose(ctx, version)

            case RejectionState.PendingClose(afterCompletedCount)
                if updated.responsesCompleted >= afterCompletedCount && !updated.finalResponseStarted =>
              state.set(updated.copy(rejection = RejectionState.Done))
              val _ = ctx.write(msg, promise)
              val _ = ctx.writeAndFlush(Unpooled.EMPTY_BUFFER).addListener(ChannelFutureListener.CLOSE)

            case _ =>
              state.set(updated)
              val _ = ctx.write(msg, promise)
          }
      }
    }

    private def rejectOnRequest(ctx: ChannelHandlerContext, version: HttpVersion, msg: AnyRef): Unit = {
      val _ = ReferenceCountUtil.release(msg)
      val current = state.get()
      if current.responsesCompleted >= current.requestsForwarded && !current.finalResponseStarted then {
        state.set(current.copy(rejection = RejectionState.Done))
        write413AndClose(ctx, version)
      } else {
        state.set(
          current.copy(rejection = RejectionState.Pending413(current.requestsForwarded, version))
        )
      }
    }

    private def rejectOnContent(ctx: ChannelHandlerContext, msg: AnyRef): Unit = {
      val _ = ReferenceCountUtil.release(msg)
      val current = state.get()
      val currentSeq = current.requestsForwarded
      val priorCount = math.max(0L, currentSeq - 1L)
      if current.responsesCompleted >= currentSeq then {
        state.set(current.copy(rejection = RejectionState.Done))
        val _ = ctx.writeAndFlush(Unpooled.EMPTY_BUFFER).addListener(ChannelFutureListener.CLOSE)
      } else if current.responsesCompleted == priorCount && current.finalResponseStarted then {
        state.set(current.copy(rejection = RejectionState.PendingClose(currentSeq)))
      } else if current.responsesCompleted == priorCount then {
        state.set(current.copy(rejection = RejectionState.Done))
        write413AndClose(ctx, current.protocolVersion)
      } else {
        state.set(
          current.copy(rejection = RejectionState.Pending413(priorCount, current.protocolVersion))
        )
      }
    }

    private def write413AndClose(ctx: ChannelHandlerContext, version: HttpVersion): Unit = {
      val response = new DefaultFullHttpResponse(
        version,
        HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE,
        Unpooled.EMPTY_BUFFER
      )
      val _ = response.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, 0)
      val _ = response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE)
      val _ = ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE)
    }
  }

  private enum RejectionState {
    case None
    case Pending413(afterCompletedCount: Long, version: HttpVersion)
    case PendingClose(afterCompletedCount: Long)
    case Done
  }

  final private case class ChannelState(
      bytesRead: Long,
      protocolVersion: HttpVersion,
      requestsForwarded: Long,
      responsesCompleted: Long,
      finalResponseStarted: Boolean,
      rejection: RejectionState
  )

  private object ChannelState {
    val Initial: ChannelState = ChannelState(
      bytesRead = 0L,
      protocolVersion = HttpVersion.HTTP_1_1,
      requestsForwarded = 0L,
      responsesCompleted = 0L,
      finalResponseStarted = false,
      rejection = RejectionState.None
    )
  }

  /** Starts, and turns "the port is in use" into a message that says which port.
    *
    * The process then exits non-zero. It never retries on another port: a server that quietly moved to 8081
    * is a server whose health check passes, whose logs look normal, and which nothing can reach — far worse
    * to diagnose than a process that refused to start and said why.
    */
  private def start[F[_]: Async](
      server: NettyCatsServer[F],
      config: ServerConfig,
      logger: StructuredLogger[F]
  ): F[sttp.tapir.server.netty.cats.NettyCatsServerBinding[F]] =
    server.start().handleErrorWith {
      case bind: BindException =>
        val message =
          s"cannot bind ${config.host.value}:${config.port.value} — the port is already in use. " +
            "KUI does not fall back to another port; free this one or configure kui.server.port."
        logger.error(bind)(message) *> Async[F].raiseError(new BindException(message))
      case other => Async[F].raiseError(other)
    }
}
