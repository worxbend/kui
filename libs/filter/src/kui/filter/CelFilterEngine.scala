package kui.filter

import java.nio.charset.StandardCharsets
import java.security.MessageDigest

import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

import cats.Functor
import cats.effect.syntax.all.*
import cats.effect.{Async, Resource, Sync}
import cats.syntax.all.*
import dev.cel.common.CelAbstractSyntaxTree
import dev.cel.common.navigation.CelNavigableAst
import dev.cel.runtime.CelRuntime

import kui.cache.{BoundedCache, CacheMetrics, TypedBoundedCache}
import kui.kernel.ClusterId
import kui.kernel.error.{ApplicationError, ErrorCode, FieldError, KuiError}

/** The identity of a filter: `sha256(source)`, first 16 hexadecimal characters.
  *
  * **No process salt.** Kafbat salts this per process, which means the id a browser is handed by one replica
  * is meaningless to every other one, and a filter registered before a rolling restart stops existing. A
  * content hash means every replica independently agrees on the id of the same source, registering the same
  * filter twice is free, and a load balancer is allowed to do its job.
  *
  * Sixteen hex characters is 64 bits. A collision needs about four billion distinct filters in one cache of
  * ten thousand entries, and the consequence of one would be a user's filter evaluating as somebody else's —
  * which is why the source is re-sent alongside the id (`filterSource`, ADR-017) and a cache entry is only
  * trusted when it exists; a miss recompiles rather than failing.
  */
opaque type FilterId = String

object FilterId {

  private val Length: Int = 16

  def of(source: String): FilterId = {
    val digest = MessageDigest.getInstance("SHA-256").digest(source.getBytes(StandardCharsets.UTF_8))
    digest.take(Length / 2).map(byte => f"${byte & 0xff}%02x").mkString
  }

  /** Reads an id back from a request. `None` for anything that is not sixteen lowercase hex characters —
    * which is a request KUI never minted, so recompiling from the source is the only honest answer.
    */
  def fromString(raw: String): Option[FilterId] =
    Option
      .when(raw.length == Length && raw.forall(c => (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')))(raw)

  extension (id: FilterId) def value: String = id

  given CanEqual[FilterId, FilterId] = CanEqual.derived
  given Ordering[FilterId] = Ordering.String
}

/** The limits a filter is held to. Configuration, not constants: an operator whose users write longer
  * predicates than KUI's author imagined should be able to say so.
  */
final case class FilterLimits(
    maxSourceBytes: Int,
    maxAstNodes: Int,
    evaluationDeadline: FiniteDuration,
    cacheSize: Long,
    cacheTtl: FiniteDuration,
    /** After this many consecutive timeouts the browse ends with `done{reason:"filter"}` rather than spending
      * its whole deadline on a program that cannot finish. Consecutive, not total: a filter that times out on
      * one record in a thousand is slow, and a filter that times out on every record is broken.
      */
    consecutiveTimeoutLimit: Int,
    /** The node/depth budget `CelEnvironment.asDynamic` walks a record's decoded key or value under, so that
      * a producer-controlled JSON payload cannot spend unbounded CPU converting `record.key`/`record.value`
      * regardless of whether `evaluationDeadline`'s `Thread.interrupt()` is honored (see `CelEnvironment`'s
      * `## The limits`).
      */
    maxJsonValueNodes: Int,
    /** Refuses producer-controlled decoded JSON before Circe parses it. The node limit above only applies
      * after parsing and therefore cannot bound the parser's initial allocation by itself.
      */
    maxJsonValueChars: Int
)

object FilterLimits {

  /** The defaults of the M3 plan's limits table, and of `kui.message.filter.*`. */
  val default: FilterLimits = FilterLimits(
    maxSourceBytes = 8 * 1024,
    maxAstNodes = 1000,
    evaluationDeadline = scala.concurrent.duration.DurationInt(10).millis,
    cacheSize = 10000L,
    cacheTtl = scala.concurrent.duration.DurationInt(1).hour,
    consecutiveTimeoutLimit = 100,
    maxJsonValueNodes = CelEnvironment.DefaultMaxJsonNodes,
    maxJsonValueChars = CelEnvironment.DefaultMaxJsonChars
  )

  given CanEqual[FilterLimits, FilterLimits] = CanEqual.derived
}

/** The outcome of evaluating a compiled filter against one sample record.
  *
  * Kept distinct from [[KuiError]] so callers never have to guess whether a failure came from compilation or
  * validation guardrails (`Left(KuiError)`) versus per-record runtime evaluation (`Right(Failed(error))`).
  */
enum FilterTestOutcome derives CanEqual {
  case Matched
  case DidNotMatch
  case Failed(error: FilterError)
}

/** Compile a filter, cache it, evaluate it. */
trait MessageFilterPort[F[_]] {

  /** Compiles and caches. The id is a pure function of the source, so registering the same filter twice is
    * free and idempotent.
    */
  def register(source: String): F[Either[KuiError, FilterId]]

  /** The predicate for an id.
    *
    * `source` is accepted alongside the id (ADR-017) so that a replica which has never seen this id — a new
    * pod, or simply the other one behind the load balancer — compiles it on demand instead of telling the
    * user their filter has expired.
    */
  def predicate(id: FilterId, source: Option[String]): F[Either[KuiError, MessagePredicate[F]]]

  /** The test endpoint's pure function: compile this source and run it against one synthetic record, without
    * touching Kafka. It is how the filter editor tells a user their expression is wrong before they start a
    * browse that returns nothing.
    */
  def test(source: String, sample: FilterableRecord): F[Either[KuiError, Boolean]]

  /** Compiles `source` and evaluates it against `sample`, keeping compile and validation failures (`Left`)
    * distinct from per-record runtime evaluation failures (`Right(FilterTestOutcome.Failed)`).
    *
    * Defaults to delegating through [[test]] for source and binary compatibility with custom implementations;
    * [[CelFilterEngine]] overrides this directly without collapsing runtime [[FilterError]] values into
    * [[KuiError]].
    */
  def evaluate(source: String, sample: FilterableRecord)(using
      Functor[F]
  ): F[Either[KuiError, FilterTestOutcome]] =
    test(source, sample).map {
      case Right(true) => Right(FilterTestOutcome.Matched)
      case Right(false) => Right(FilterTestOutcome.DidNotMatch)
      case Left(error) if error.code == ErrorCode.Validation && error.details.isEmpty =>
        Right(FilterTestOutcome.Failed(FilterError.Runtime(error.message)))
      case Left(error) => Left(error)
    }
}

/** CEL, behind `MessageFilterPort`.
  *
  * `dev.cel` types appear in this file and in `CelEnvironment` and nowhere else in KUI (rule A12). That is
  * what makes DEVPLAN's R-5 fallback cheap: if CEL ever has to be dropped, what is lost is one implementation
  * of `MessagePredicate`, not the shape of the browse pipeline.
  */
object CelFilterEngine {

  private val CompileSuccess: String = "success"
  private val CompileFailure: String = "failure"

  /** One compiled, ready-to-evaluate CEL program together with its original source and dynamic-field set.
    *
    * Both `CelRuntime.Program` and `neededDynamicFields` are immutable and thread-safe, so caching this
    * bundle eliminates per-call `runtime.createProgram(ast)` and AST walks on every warm `predicate()` and
    * `test()` call while keeping the original source for 64-bit [[FilterId]] collision verification.
    */
  final private[filter] case class PreparedProgram(
      source: String,
      program: CelRuntime.Program,
      neededDynamicFields: Set[String]
  )

  /** @param cluster
    *   whose filters these are, for the cache metric's attribute. The compiled-program cache is per cluster
    *   because a filter is written against one cluster's data and because an operator reading cache
    *   statistics is asking about one cluster at a time.
    */
  def resource[F[_]: Async](
      cluster: ClusterId,
      limits: FilterLimits,
      metrics: FilterMetrics[F],
      cacheMetrics: CacheMetrics[F]
  ): Resource[F, MessageFilterPort[F]] =
    for {
      cache <- BoundedCache.makeEither[F, String, KuiError, PreparedProgram](
        "filter.programs",
        cluster,
        limits.cacheSize,
        Some(limits.cacheTtl),
        cacheMetrics
      )
      // The compiler and the runtime are shared immutable flyweights built once per JVM.
      // `warmedFlyweight` runs a one-time cold compile and evaluation so the *first* records of the
      // *first* filtered browse after a restart do not pay cold classloading and standard function
      // dispatcher setup inside the ten-millisecond per-record deadline. All three run in a single
      // `Sync[F].blocking` call so cold initialization and `lazy val` monitor contention stay off
      // Cats Effect compute threads with one pool shift.
      flyweights <- Resource.eval(
        Sync[F].blocking {
          val runtime = CelEnvironment.runtime
          val compiler = CelEnvironment.compiler
          val _ = warmedFlyweight
          (compiler, runtime)
        }
      )
    } yield fromCache(limits, metrics, cache, flyweights._1, flyweights._2)

  private[filter] def fromCache[F[_]: Async](
      limits: FilterLimits,
      metrics: FilterMetrics[F],
      cache: TypedBoundedCache[F, String, KuiError, PreparedProgram],
      compiler: dev.cel.compiler.CelCompiler = CelEnvironment.compiler,
      runtime: CelRuntime = CelEnvironment.runtime
  ): MessageFilterPort[F] =
    new Impl[F](limits, metrics, cache, compiler, runtime)

  /** Compiles and evaluates one trivial program once per JVM, so that nothing a user writes pays for the cold
    * path. A failed warm-up is swallowed: the engine still works and anything genuinely broken shows up on
    * the first real compile.
    */
  private lazy val warmedFlyweight: Unit = {
    val _ = Either.catchNonFatal {
      val ast = CelEnvironment.compiler.compile("record.partition == 0").getAst
      val _ = CelEnvironment.runtime.createProgram(ast).eval(CelEnvironment.activation(WarmUpRecord))
    }
  }

  private val WarmUpRecord: FilterableRecord =
    FilterableRecord(0, 0L, 0L, "", "", Map.empty)

  private def catchCompile[A](thunk: => A): Either[KuiError, A] =
    Either
      .catchNonFatal(thunk)
      .leftMap(t =>
        ApplicationError.FilterCompile(
          Option(t.getMessage).getOrElse("the filter could not be compiled"),
          Nil
        )
      )

  /** Computes the exact UTF-8 encoded byte length of `source` (matching `source.getBytes(UTF_8).length`)
    * without allocating an intermediate `Array[Byte]`.
    */
  private[filter] def utf8ByteLength(source: String): Int = {
    val len = source.length

    @annotation.tailrec
    def loop(index: Int, total: Long): Long =
      if index >= len then total
      else {
        val c = source.charAt(index)
        if c < 0x80 then loop(index + 1, total + 1L)
        else if c < 0x800 then loop(index + 1, total + 2L)
        else if Character.isHighSurrogate(c) then
          if index + 1 < len && Character.isLowSurrogate(source.charAt(index + 1)) then
            loop(index + 2, total + 4L)
          else loop(index + 1, total + 1L)
        else if Character.isLowSurrogate(c) then loop(index + 1, total + 1L)
        else loop(index + 1, total + 3L)
      }

    math.min(loop(0, 0L), Int.MaxValue.toLong).toInt
  }

  private[filter] def checkSourceSize(limits: FilterLimits, source: String): Either[KuiError, Unit] = {
    val bytes = utf8ByteLength(source)
    if bytes > limits.maxSourceBytes then
      Left(
        ApplicationError.Invalid(
          s"the filter is $bytes bytes and the limit is ${limits.maxSourceBytes}",
          List(FieldError.of("filterSource", s"at most ${limits.maxSourceBytes} bytes"))
        )
      )
    else Right(())
  }

  /** Compilation, as a pure function, so that the size and complexity rules are testable without an effect.
    *
    * The order matters. Size is checked **before** parsing, because parsing a megabyte of text to discover it
    * is too long is the denial of service the limit exists to prevent. Node count is checked after parsing
    * and before caching, because it can only be known from the AST and because caching an AST that will
    * always be rejected wastes an entry.
    */
  private[filter] def compile(
      compiler: dev.cel.compiler.CelCompiler,
      limits: FilterLimits,
      source: String
  ): Either[KuiError, CelAbstractSyntaxTree] =
    checkSourceSize(limits, source).flatMap { _ =>
      validated(compiler, source).flatMap { ast =>
        catchCompile(CelNavigableAst.fromAst(ast).getRoot.allNodes().count()).flatMap { nodes =>
          if nodes > limits.maxAstNodes then
            Left(
              ApplicationError.Invalid(
                s"the filter has $nodes expression nodes and the limit is ${limits.maxAstNodes}",
                List(FieldError.of("filterSource", s"at most ${limits.maxAstNodes} expression nodes"))
              )
            )
          else Right(ast)
        }
      }
    }

  /** CEL's own compile errors, turned into `KUI-FILTER-COMPILE` with the position kept.
    *
    * The position is the whole point: it is what the editor underlines. An error that says only "syntax
    * error" sends the user to re-read a line they have already read three times.
    */
  private def validated(
      compiler: dev.cel.compiler.CelCompiler,
      source: String
  ): Either[KuiError, CelAbstractSyntaxTree] =
    catchCompile(compiler.compile(source)).flatMap { result =>
      if result.hasError then {
        val issues = result.getErrors.asScala.toList
        Left(
          ApplicationError.FilterCompile(
            issues.headOption.fold("the filter could not be compiled")(_.getMessage),
            issues.map { issue =>
              val at = issue.getSourceLocation
              FieldError(
                Some("filterSource"),
                List(s"line ${at.getLine}, column ${at.getColumn}: ${issue.getMessage}")
              )
            }
          )
        )
      } else catchCompile(result.getAst)
    }

  private def prepare(
      compiler: dev.cel.compiler.CelCompiler,
      runtime: CelRuntime,
      limits: FilterLimits,
      source: String
  ): Either[KuiError, PreparedProgram] =
    for {
      ast <- compile(compiler, limits, source)
      // Build the `Program` and compute `neededDynamicFields` once on cache miss rather than on every
      // warm `predicate()` or `test()` call. Both are immutable and safe to reuse across fibers.
      compiledProgram <- catchCompile(runtime.createProgram(ast))
      // Computed once per compiled program rather than once per record, so a filter that never mentions
      // `record.key`/`record.value` — `record.partition == 0` being the obvious one — does not pay to parse
      // and convert either payload as JSON on every record of the browse. Falls back to converting both, the
      // pre-existing behaviour, if inspecting the AST itself ever fails; a failure here is a reason to do
      // the extra work, never a reason to skip a field a filter might actually need.
      neededDynamicFields = Either
        .catchNonFatal(CelEnvironment.referencedDynamicFields(ast))
        .getOrElse(CelEnvironment.AllDynamicFields)
    } yield PreparedProgram(source, compiledProgram, neededDynamicFields)

  final private class Impl[F[_]: Async](
      limits: FilterLimits,
      metrics: FilterMetrics[F],
      cache: TypedBoundedCache[F, String, KuiError, PreparedProgram],
      compiler: dev.cel.compiler.CelCompiler,
      runtime: CelRuntime
  ) extends MessageFilterPort[F] {

    private def recordCompiled(outcome: String): F[Unit] =
      Async[F].defer(metrics.compiled(outcome)).recover { case NonFatal(_) => () }

    private def recordErrored(kind: String): F[Unit] =
      Async[F].defer(metrics.errored(kind)).recover { case NonFatal(_) => () }

    def register(source: String): F[Either[KuiError, FilterId]] =
      checkSourceSize(limits, source) match {
        case Left(error) => recordCompiled(CompileFailure).as(Left(error))
        case Right(()) =>
          val id = FilterId.of(source)
          compiledChecked(id.value, source).map(_.as(id))
      }

    def predicate(id: FilterId, source: Option[String]): F[Either[KuiError, MessagePredicate[F]]] =
      source match {
        case Some(text) =>
          checkSourceSize(limits, text) match {
            case Left(error) => Sync[F].pure(Left(error))
            case Right(()) =>
              val computed = FilterId.of(text)
              if computed != id then
                // Check this before consulting the cache. Otherwise a source/id mismatch is rejected on a
                // cold replica but silently accepted on a warm one, so the same request runs different
                // filters based only on which pod receives it.
                Sync[F].pure(
                  Left(
                    ApplicationError.Invalid(
                      "the filter source does not match the filter id it was sent with",
                      List(
                        FieldError.of("filterId", "must be sha256(filterSource) truncated to 16 characters")
                      )
                    )
                  )
                )
              else compiledChecked(computed.value, text).map(_.map(program))
          }
        case None =>
          cache.get(id.value).map {
            case Some(cached) => Right(program(cached))
            case None =>
              Left(ApplicationError.NotFound("filter", id.value, ErrorCode.Validation))
          }
      }

    override def evaluate(source: String, sample: FilterableRecord)(using
        F: Functor[F]
    ): F[Either[KuiError, FilterTestOutcome]] =
      compiled(source).flatMap {
        case Left(error) => Sync[F].pure(Left(error))
        case Right(preparedProgram) =>
          F.map(program(preparedProgram).test(sample)) {
            case Right(true) => Right(FilterTestOutcome.Matched)
            case Right(false) => Right(FilterTestOutcome.DidNotMatch)
            // On the test endpoint a runtime error *is* the answer the user needs, so it is reported in the
            // typed outcome rather than collapsed into `KuiError`.
            case Left(failure) => Right(FilterTestOutcome.Failed(failure))
          }
      }

    def test(source: String, sample: FilterableRecord): F[Either[KuiError, Boolean]] =
      evaluate(source, sample).map {
        case Left(error) => Left(error)
        case Right(FilterTestOutcome.Matched) => Right(true)
        case Right(FilterTestOutcome.DidNotMatch) => Right(false)
        // Legacy test contract encodes runtime evaluation failures as a detail-less validation error.
        case Right(FilterTestOutcome.Failed(failure)) => Left(ApplicationError.Invalid(failure.describe, Nil))
      }

    /** The prepared program for a source, enforcing `maxSourceBytes` before hashing or locking the cache,
      * then single-flight compiling through `TypedBoundedCache.getOrLoadEither` on a cold miss with 64-bit
      * `FilterId` collision verification.
      */
    private def compiled(source: String): F[Either[KuiError, PreparedProgram]] =
      checkSourceSize(limits, source) match {
        case Left(error) => recordCompiled(CompileFailure).as(Left(error))
        case Right(()) => compiledChecked(FilterId.of(source).value, source)
      }

    private def compiledChecked(key: String, source: String): F[Either[KuiError, PreparedProgram]] =
      cache.getOrLoadEither(key)(runPrepare(source)).flatMap {
        case Left(error) => Async[F].pure(Left(error))
        case Right(cached) if cached.source == source => Async[F].pure(Right(cached))
        case Right(_) =>
          // Rare 64-bit `FilterId` collision: recompile and overwrite with the requested source.
          compileAndPut(key, source)
      }

    private def runPrepare(source: String): F[Either[KuiError, PreparedProgram]] =
      Sync[F].interruptible(prepare(compiler, runtime, limits, source)).flatTap {
        case Left(_) => recordCompiled(CompileFailure)
        case Right(_) => recordCompiled(CompileSuccess)
      }

    private def compileAndPut(key: String, source: String): F[Either[KuiError, PreparedProgram]] =
      runPrepare(source).flatTap {
        case Right(preparedProgram) => cache.put(key, preparedProgram)
        case Left(_) => Async[F].unit
      }

    /** Wraps an already-prepared [[PreparedProgram]] as a `MessagePredicate` in O(1), with no AST traversal
      * or `runtime.createProgram` on the hot path.
      */
    private def program(preparedProgram: PreparedProgram): MessagePredicate[F] = new MessagePredicate[F] {

      def test(record: FilterableRecord): F[Either[FilterError, Boolean]] = {
        val evaluate = Sync[F]
          .interruptible {
            // `interruptible`, not `blocking`: cancelling a browse has to cancel the evaluation in flight
            // rather than wait out its deadline. With twenty thousand records queued behind it, ten
            // milliseconds each is more than three minutes of work nobody is waiting for any more.
            //
            // `interruptible` only requests `Thread.interrupt()`; it is best-effort, not a wall-clock
            // guarantee, because CEL's own evaluation and the JSON conversion inside `activation` are not
            // obligated to check for it. `maxJsonValueNodes` is what actually bounds the JSON half of this
            // call regardless (see `CelEnvironment`'s `## The limits`); nothing bounds the CEL half beyond
            // the AST node limit already applied at compile time.
            preparedProgram.program.eval(
              CelEnvironment.activation(
                record,
                limits.maxJsonValueNodes,
                limits.maxJsonValueChars,
                preparedProgram.neededDynamicFields
              )
            )
          }
          .map(asBoolean)
          .handleError(t =>
            Left(FilterError.Runtime(Option(t.getMessage).getOrElse(t.getClass.getSimpleName)))
          )

        evaluate
          .timeoutTo(
            limits.evaluationDeadline,
            Sync[F].pure(Left(FilterError.Timeout(limits.evaluationDeadline.toMillis)))
          )
          .flatTap {
            case Left(error) => recordErrored(error.kind)
            case Right(_) => Sync[F].unit
          }
      }
    }

    /** A CEL program that returns something other than a boolean is a runtime error, not a truthy value.
      *
      * `1 + 1` is a perfectly good CEL expression and a nonsensical filter. Treating a non-empty string or a
      * non-zero number as "matched" is how a user ends up with a filter that appears to work and silently
      * matches everything.
      */
    private def asBoolean(result: Object): Either[FilterError, Boolean] =
      result match {
        case boolean: java.lang.Boolean => Right(boolean.booleanValue())
        case other =>
          Left(
            FilterError.Runtime(
              s"the filter returned ${Option(other).fold("null")(_.getClass.getSimpleName)} rather than true or false"
            )
          )
      }
  }
}
