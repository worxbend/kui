package kui.http

import java.io.IOException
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
import io.netty.handler.timeout.{IdleState, IdleStateEvent, IdleStateHandler}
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

  /** Tighter body ceiling for unauthenticated credential routes (`/auth/login`, `/auth/password`, SEC-16). */
  val AuthMaxRequestBodyBytes: Long = 32L * 1024L

  /** Reader-idle timeout closing stalled or slowloris connections that send no bytes while not inside an
    * active outbound streaming response (SEC-16).
    */
  val DefaultReaderIdleTimeout: FiniteDuration = 60.seconds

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
            val _ = pipeline.addBefore(
              codecName,
              "readerIdleStateHandler",
              new IdleStateHandler(DefaultReaderIdleTimeout.toSeconds.toInt, 0, 0)
            )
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
        Async[F]
          .defer(
            logger.info(
              Map("host" -> binding.hostName, "port" -> binding.port.toString, "basePath" -> basePath)
            )(s"listening on http://${binding.hostName}:${binding.port}${basePath}")
          )
          .handleError(_ => ())
      )
    } yield ServerBinding(binding.hostName, binding.port, basePath)
  }

  private[http] def effectiveMaxRequestBodyBytes(rawUri: String, defaultMax: Long): Long = {
    val path = rawUri.takeWhile(c => c != '?' && c != '#').reverse.dropWhile(_ == '/').reverse
    if path.endsWith("/api/v1/auth/login") || path.endsWith("/api/v1/auth/password") then
      math.min(defaultMax, AuthMaxRequestBodyBytes)
    else defaultMax
  }

  /** Enforces a hard inbound request body byte limit directly after `HttpServerCodec`, rejecting both
    * oversized `Content-Length` headers and chunked streams with `413 Payload Too Large` before downstream
    * handlers buffer the request body while preserving HTTP/1.1 exchange boundaries across `1xx` interim
    * responses, early final responses, and keep-alive pipelining.
    */
  final private class RequestBodyLimitHandler(maxRequestBodyBytes: Long) extends ChannelDuplexHandler {
    private val state = new AtomicReference[ChannelState](ChannelState.Initial)

    override def userEventTriggered(ctx: ChannelHandlerContext, evt: AnyRef): Unit =
      evt match {
        case idle: IdleStateEvent if idle.state() == IdleState.READER_IDLE =>
          // Security (SEC-16): close idle / slowloris connections while preserving active outbound SSE streams.
          if !state.get().finalResponseStarted then {
            val _ = ctx.close()
          }
        case _ =>
          val _ = ctx.fireUserEventTriggered(evt)
      }

    override def channelRead(ctx: ChannelHandlerContext, msg: AnyRef): Unit = {
      val current = state.get()
      val transition = msg match {
        case request: HttpRequest =>
          val declaredLength = HttpUtil.getContentLength(request, -1L)
          val inlineBytes = request match {
            case full: FullHttpRequest => full.content().readableBytes().toLong
            case _ => 0L
          }
          val requestLimit = effectiveMaxRequestBodyBytes(request.uri(), maxRequestBodyBytes)
          current.onRequest(request.protocolVersion(), declaredLength, inlineBytes, requestLimit)

        case content: HttpContent =>
          current.onContent(
            content.content().readableBytes().toLong,
            current.activeLimit(maxRequestBodyBytes)
          )

        case _ =>
          current.onOtherRead
      }
      applyRead(ctx, msg, current, transition)
    }

    override def write(ctx: ChannelHandlerContext, msg: AnyRef, promise: ChannelPromise): Unit = {
      val current = state.get()
      val outbound = msg match {
        case response: HttpResponse =>
          OutboundMessage.ResponseHead(response.status().code(), response.isInstanceOf[LastHttpContent])
        case _: LastHttpContent => OutboundMessage.LastContent
        case _ => OutboundMessage.Other
      }
      applyWrite(ctx, msg, promise, current, current.onWrite(outbound))
    }

    private def applyRead(
        ctx: ChannelHandlerContext,
        msg: AnyRef,
        current: ChannelState,
        transition: (ChannelState, ReadAction)
    ): Unit =
      transition match {
        case (nextState, action) =>
          if nextState ne current then state.set(nextState)
          action match {
            case ReadAction.Forward =>
              val _ = ctx.fireChannelRead(msg)
            case ReadAction.Drop =>
              val _ = ReferenceCountUtil.release(msg)
            case ReadAction.Reject413(version) =>
              val _ = ReferenceCountUtil.release(msg)
              write413AndClose(ctx, version)
            case ReadAction.Close =>
              val _ = ReferenceCountUtil.release(msg)
              closeAfterFlush(ctx)
          }
      }

    private def applyWrite(
        ctx: ChannelHandlerContext,
        msg: AnyRef,
        promise: ChannelPromise,
        current: ChannelState,
        transition: (ChannelState, WriteAction)
    ): Unit =
      transition match {
        case (nextState, action) =>
          if nextState ne current then state.set(nextState)
          action match {
            case WriteAction.Forward =>
              val _ = ctx.write(msg, promise)
            case WriteAction.DropAndSucceed =>
              val _ = ReferenceCountUtil.release(msg)
              val _ = promise.trySuccess()
            case WriteAction.ForwardThenReject413(version) =>
              val _ = ctx.write(msg, promise)
              write413AndClose(ctx, version)
            case WriteAction.ForwardThenClose =>
              val _ = ctx.write(msg, promise)
              closeAfterFlush(ctx)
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

    private def closeAfterFlush(ctx: ChannelHandlerContext): Unit = {
      val _ = ctx.writeAndFlush(Unpooled.EMPTY_BUFFER).addListener(ChannelFutureListener.CLOSE)
    }
  }

  private[http] enum RejectionState {
    case None
    case Pending413(afterCompletedCount: Long, version: HttpVersion)
    case PendingClose(afterCompletedCount: Long)
    case Done
  }

  private[http] enum ReadAction {
    case Forward
    case Drop
    case Reject413(version: HttpVersion)
    case Close
  }

  private[http] enum WriteAction {
    case Forward
    case DropAndSucceed
    case ForwardThenReject413(version: HttpVersion)
    case ForwardThenClose
  }

  private[http] enum OutboundMessage {
    case ResponseHead(statusCode: Int, isLastContent: Boolean)
    case LastContent
    case Other
  }

  final private[http] case class ChannelState(
      bytesRead: Long,
      protocolVersion: HttpVersion,
      requestsForwarded: Long,
      responsesCompleted: Long,
      finalResponseStarted: Boolean,
      rejection: RejectionState,
      requestBodyLimit: Option[Long] = None
  ) {

    def activeLimit(defaultMax: Long): Long = requestBodyLimit.getOrElse(defaultMax)

    def isDrained(afterCompletedCount: Long): Boolean =
      responsesCompleted >= afterCompletedCount && !finalResponseStarted

    def onRequest(
        version: HttpVersion,
        declaredLength: Long,
        inlineBytes: Long,
        maxRequestBodyBytes: Long
    ): (ChannelState, ReadAction) =
      if rejection != RejectionState.None then (this, ReadAction.Drop)
      else if declaredLength > maxRequestBodyBytes || inlineBytes > maxRequestBodyBytes then
        if isDrained(requestsForwarded) then
          (copy(rejection = RejectionState.Done), ReadAction.Reject413(version))
        else (copy(rejection = RejectionState.Pending413(requestsForwarded, version)), ReadAction.Drop)
      else
        (
          copy(
            bytesRead = inlineBytes,
            protocolVersion = version,
            requestsForwarded = requestsForwarded + 1L,
            requestBodyLimit = Some(maxRequestBodyBytes)
          ),
          ReadAction.Forward
        )

    def onContent(chunkBytes: Long, maxRequestBodyBytes: Long): (ChannelState, ReadAction) =
      if rejection != RejectionState.None then (this, ReadAction.Drop)
      else if chunkBytes > maxRequestBodyBytes - bytesRead then {
        val currentSeq = requestsForwarded
        val priorCount = math.max(0L, currentSeq - 1L)
        if responsesCompleted >= currentSeq then (copy(rejection = RejectionState.Done), ReadAction.Close)
        else if responsesCompleted == priorCount && finalResponseStarted then
          (copy(rejection = RejectionState.PendingClose(currentSeq)), ReadAction.Drop)
        else if responsesCompleted == priorCount then
          (copy(rejection = RejectionState.Done), ReadAction.Reject413(protocolVersion))
        else (copy(rejection = RejectionState.Pending413(priorCount, protocolVersion)), ReadAction.Drop)
      } else (copy(bytesRead = bytesRead + chunkBytes), ReadAction.Forward)

    def onOtherRead: (ChannelState, ReadAction) =
      if rejection == RejectionState.None then (this, ReadAction.Forward)
      else (this, ReadAction.Drop)

    def onWrite(outbound: OutboundMessage): (ChannelState, WriteAction) =
      if rejection == RejectionState.Done then (this, WriteAction.DropAndSucceed)
      else {
        val updated = outbound match {
          case OutboundMessage.ResponseHead(statusCode, isLastContent) if statusCode >= 200 =>
            if isLastContent then completeResponse
            else copy(finalResponseStarted = true)
          case OutboundMessage.LastContent if finalResponseStarted =>
            completeResponse
          case _ => this
        }

        updated.rejection match {
          case RejectionState.Pending413(afterCompletedCount, version)
              if updated.isDrained(afterCompletedCount) =>
            (updated.copy(rejection = RejectionState.Done), WriteAction.ForwardThenReject413(version))
          case RejectionState.PendingClose(afterCompletedCount) if updated.isDrained(afterCompletedCount) =>
            (updated.copy(rejection = RejectionState.Done), WriteAction.ForwardThenClose)
          case _ =>
            (updated, WriteAction.Forward)
        }
      }

    private def completeResponse: ChannelState =
      copy(finalResponseStarted = false, responsesCompleted = responsesCompleted + 1L)
  }

  private[http] object ChannelState {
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
      case bind if isPortInUse(bind) =>
        val message =
          s"cannot bind ${config.host.value}:${config.port.value} — the port is already in use. " +
            "KUI does not fall back to another port; free this one or configure kui.server.port."
        Async[F].defer(logger.error(bind)(message)).handleError(_ => ()) *>
          Async[F].raiseError(new BindException(message))
      case other => Async[F].raiseError(other)
    }

  private def isPortInUse(error: Throwable): Boolean =
    error match {
      case _: BindException => true
      case io: IOException =>
        io.getClass.getName == "io.netty.channel.unix.Errors$NativeIoException" &&
        Option(io.getMessage).exists(msg => msg.contains("bind(") && msg.contains("Address already in use"))
      case _ => false
    }
}
