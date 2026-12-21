package kui.metrics.infrastructure.prometheus

import java.time.Instant

import scala.annotation.tailrec

import io.circe.{parser, Json, JsonObject}

import kui.config.MetricsSourceSettings

/** The strict JSON boundary for successful Prometheus instant and range query responses.
  *
  * It deliberately retains no warning text, info text, error text or response fragment. Those strings may
  * contain raw PromQL and label values; callers receive bounded counts and typed failure categories instead.
  */
object PrometheusResponseDecoder {

  /** A response can report arbitrarily many diagnostics. The UI and telemetry only need to know that they
    * exist and roughly how many, so the count is saturated before it enters the typed answer.
    */
  val MaxDiagnosticCount: Int = 32

  def decodeInstant(
      body: String,
      retrievedAt: Instant,
      limits: PrometheusDecodeLimits
  ): Either[PrometheusDecodeProblem, QueryAnswer[InstantQueryResult]] =
    for {
      _ <- validateLimits(limits)
      payload <- successPayload(body, ExpectedResult.Vector)
      _ <- requireSeriesLimit(payload.result, limits)
      _ <- requireTotalSampleLimit(payload.result.size.toLong, limits)
      series <- decodeAll(payload.result)(instantSeries(_, limits))
      _ <- rejectDuplicateSeries(series)(_.labels)
    } yield QueryAnswer(InstantQueryResult(series), QueryFreshness.Fresh(retrievedAt), payload.diagnostics)

  def decodeRange(
      body: String,
      retrievedAt: Instant,
      query: RangeQuery,
      limits: PrometheusDecodeLimits
  ): Either[PrometheusDecodeProblem, QueryAnswer[RangeQueryResult]] =
    for {
      _ <- validateLimits(limits)
      payload <- successPayload(body, ExpectedResult.Matrix)
      _ <- requireSeriesLimit(payload.result, limits)
      _ <- validateRangeShape(payload.result, query, limits)
      series <- decodeAll(payload.result)(rangeSeries(_, query, limits))
      _ <- rejectDuplicateSeries(series)(_.labels)
    } yield QueryAnswer(RangeQueryResult(series), QueryFreshness.Fresh(retrievedAt), payload.diagnostics)

  private def validateLimits(limits: PrometheusDecodeLimits): Either[PrometheusDecodeProblem, Unit] =
    Either.cond(
      limits.maxSeries > 0 &&
        limits.maxPointsPerSeries > 0 &&
        limits.maxTotalSamples > 0 &&
        limits.maxLabelsPerSeries > 0 &&
        limits.maxLabelBytesPerSeries > 0,
      (),
      PrometheusDecodeProblem.InvalidLimits
    )

  private def successPayload(
      body: String,
      expected: ExpectedResult
  ): Either[PrometheusDecodeProblem, SuccessPayload] =
    for {
      _ <- DuplicateKeyDetector.validate(body)
      json <- parser.parse(body).left.map(_ => PrometheusDecodeProblem.InvalidJson)
      envelope <- json.asObject.toRight(PrometheusDecodeProblem.InvalidEnvelope)
      status <- envelope("status").flatMap(_.asString).toRight(PrometheusDecodeProblem.InvalidEnvelope)
      _ <- status match {
        case "success" => Right(())
        case "error" => Left(PrometheusDecodeProblem.UpstreamError)
        case _ => Left(PrometheusDecodeProblem.InvalidEnvelope)
      }
      data <- envelope("data").flatMap(_.asObject).toRight(PrometheusDecodeProblem.InvalidEnvelope)
      resultType <- data("resultType").flatMap(_.asString).toRight(PrometheusDecodeProblem.InvalidEnvelope)
      _ <- validateResultType(resultType, expected)
      result <- data("result").flatMap(_.asArray).toRight(PrometheusDecodeProblem.InvalidEnvelope)
      warningCount <- diagnosticCount(envelope, "warnings")
      infoCount <- diagnosticCount(envelope, "infos")
    } yield SuccessPayload(result, QueryDiagnostics(warningCount, infoCount))

  private def validateResultType(
      resultType: String,
      expected: ExpectedResult
  ): Either[PrometheusDecodeProblem, Unit] =
    if resultType == expected.wire then Right(())
    else if resultType == ExpectedResult.Vector.wire || resultType == ExpectedResult.Matrix.wire then
      Left(PrometheusDecodeProblem.MismatchedResultType)
    else Left(PrometheusDecodeProblem.UnsupportedResultType)

  private def diagnosticCount(
      envelope: JsonObject,
      field: String
  ): Either[PrometheusDecodeProblem, Int] =
    envelope(field) match {
      case None => Right(0)
      case Some(json) =>
        json.asArray
          .filter(_.forall(_.asString.isDefined))
          .map(values => math.min(values.size, MaxDiagnosticCount))
          .toRight(PrometheusDecodeProblem.InvalidDiagnostics)
    }

  private def instantSeries(
      json: Json,
      limits: PrometheusDecodeLimits
  ): Either[PrometheusDecodeProblem, InstantSeries] =
    for {
      series <- json.asObject.toRight(PrometheusDecodeProblem.InvalidSeries)
      _ <- rejectNativeHistogram(series)
      labels <- labelsOf(series, limits)
      value <- series("value").toRight(PrometheusDecodeProblem.InvalidSeries)
      sample <- sampleOf(value)
    } yield InstantSeries(labels, sample)

  private def rangeSeries(
      json: Json,
      query: RangeQuery,
      limits: PrometheusDecodeLimits
  ): Either[PrometheusDecodeProblem, RangeSeries] =
    for {
      series <- json.asObject.toRight(PrometheusDecodeProblem.InvalidSeries)
      _ <- rejectNativeHistogram(series)
      labels <- labelsOf(series, limits)
      values <- series("values").flatMap(_.asArray).toRight(PrometheusDecodeProblem.InvalidSeries)
      samples <- decodeAll(values)(sampleOf)
      _ <- validateRangeSamples(samples, query)
    } yield RangeSeries(labels, samples)

  private def labelsOf(
      series: JsonObject,
      limits: PrometheusDecodeLimits
  ): Either[PrometheusDecodeProblem, MetricLabels] =
    series("metric").flatMap(_.asObject).toRight(PrometheusDecodeProblem.InvalidSeries).flatMap { labels =>
      if labels.size > limits.maxLabelsPerSeries then
        Left(PrometheusDecodeProblem.LimitExceeded(PrometheusDecodeLimit.LabelsPerSeries))
      else {
        val maxBytes = limits.maxLabelBytesPerSeries.toLong
        val iter = labels.toIterable.iterator
        val out = Map.newBuilder[String, String]

        @tailrec
        def loop(totalBytes: Long): Either[PrometheusDecodeProblem, MetricLabels] =
          if !iter.hasNext then Right(MetricLabels(out.result()))
          else {
            val entry = iter.next()
            entry._2.asString match {
              case None => Left(PrometheusDecodeProblem.InvalidSeries)
              case Some(label) =>
                val nextBytes = totalBytes + utf8ByteLength(entry._1) + utf8ByteLength(label)
                if nextBytes > maxBytes then
                  Left(PrometheusDecodeProblem.LimitExceeded(PrometheusDecodeLimit.LabelBytesPerSeries))
                else {
                  val _ = out += (entry._1 -> label)
                  loop(nextBytes)
                }
            }
          }

        loop(0L)
      }
    }

  /** Zero-allocation UTF-8 encoded byte length matching `String.getBytes(StandardCharsets.UTF_8).length`
    * including supplementary surrogate pairs (4 bytes) and unpaired surrogates replaced by `'?'` (1 byte).
    */
  private[prometheus] def utf8ByteLength(value: String): Long = {
    val len = value.length

    @tailrec
    def loop(index: Int, total: Long): Long =
      if index >= len then total
      else {
        val c = value.charAt(index)
        if c <= 0x7f then loop(index + 1, total + 1L)
        else if c <= 0x7ff then loop(index + 1, total + 2L)
        else if Character.isHighSurrogate(c) then
          if index + 1 < len && Character.isLowSurrogate(value.charAt(index + 1)) then
            loop(index + 2, total + 4L)
          else loop(index + 1, total + 1L)
        else if Character.isLowSurrogate(c) then loop(index + 1, total + 1L)
        else loop(index + 1, total + 3L)
      }

    loop(0, 0L)
  }

  private def rejectNativeHistogram(series: JsonObject): Either[PrometheusDecodeProblem, Unit] =
    Either.cond(
      !series.contains("histogram") && !series.contains("histograms"),
      (),
      PrometheusDecodeProblem.NativeHistogramUnsupported
    )

  private val InvalidSampleResult: Either[PrometheusDecodeProblem, QuerySample] =
    Left(PrometheusDecodeProblem.InvalidSample)

  private def sampleOf(json: Json): Either[PrometheusDecodeProblem, QuerySample] =
    json.asArray match {
      case Some(tuple) if tuple.size == 2 =>
        tuple(0).asNumber match {
          case None => InvalidSampleResult
          case Some(number) =>
            val decodedTimestamp =
              number.toLong match {
                case Some(epochSec) =>
                  PrometheusTimestamp.fromExactEpochSecond(epochSec)
                case None =>
                  number.toBigDecimal match {
                    case None => Left(PrometheusProtocolProblem.TimestampOutOfRange)
                    case Some(seconds) => PrometheusTimestamp.fromUnixSeconds(seconds)
                  }
              }

            decodedTimestamp match {
              case Left(_) => InvalidSampleResult
              case Right(timestamp) =>
                tuple(1).asString match {
                  case None => InvalidSampleResult
                  case Some(rawValue) =>
                    SampleValue.parse(rawValue) match {
                      case Right(value) => Right(QuerySample(timestamp, value))
                      case Left(_) => InvalidSampleResult
                    }
                }
            }
        }
      case _ => InvalidSampleResult
    }

  private def requireSeriesLimit(
      result: Vector[Json],
      limits: PrometheusDecodeLimits
  ): Either[PrometheusDecodeProblem, Unit] =
    Either.cond(
      result.size <= limits.maxSeries,
      (),
      PrometheusDecodeProblem.LimitExceeded(PrometheusDecodeLimit.Series)
    )

  private def requireTotalSampleLimit(
      count: Long,
      limits: PrometheusDecodeLimits
  ): Either[PrometheusDecodeProblem, Unit] =
    Either.cond(
      count <= limits.maxTotalSamples.toLong,
      (),
      PrometheusDecodeProblem.LimitExceeded(PrometheusDecodeLimit.TotalSamples)
    )

  private def validateRangeShape(
      result: Vector[Json],
      query: RangeQuery,
      limits: PrometheusDecodeLimits
  ): Either[PrometheusDecodeProblem, Unit] = {
    val maximumPoints = math.min(query.expectedPoints, limits.maxPointsPerSeries)
    val maxTotalSamples = limits.maxTotalSamples.toLong
    val size = result.size

    @tailrec
    def loop(index: Int, count: Long): Either[PrometheusDecodeProblem, Unit] =
      if index >= size then Right(())
      else
        result(index).asObject match {
          case None => Left(PrometheusDecodeProblem.InvalidSeries)
          case Some(series) =>
            if series.contains("histogram") || series.contains("histograms") then
              Left(PrometheusDecodeProblem.NativeHistogramUnsupported)
            else
              series("values").flatMap(_.asArray) match {
                case None => Left(PrometheusDecodeProblem.InvalidSeries)
                case Some(values) =>
                  if values.size > maximumPoints then
                    Left(PrometheusDecodeProblem.LimitExceeded(PrometheusDecodeLimit.PointsPerSeries))
                  else {
                    val total = count + values.size.toLong
                    if total > maxTotalSamples then
                      Left(PrometheusDecodeProblem.LimitExceeded(PrometheusDecodeLimit.TotalSamples))
                    else loop(index + 1, total)
                  }
              }
        }

    loop(0, 0L)
  }

  private def validateRangeSamples(
      samples: Vector[QuerySample],
      query: RangeQuery
  ): Either[PrometheusDecodeProblem, Unit] = {
    val size = samples.size
    if size == 0 then Right(())
    else {
      val from = query.from.instant
      val to = query.to.instant
      val first = samples(0).at.instant
      if first.isBefore(from) || first.isAfter(to) then Left(PrometheusDecodeProblem.SampleOutsideRange)
      else {
        @tailrec
        def loop(index: Int, previous: Instant, monotonic: Boolean): Either[PrometheusDecodeProblem, Unit] =
          if index >= size then
            if monotonic then Right(()) else Left(PrometheusDecodeProblem.NonMonotonicSamples)
          else {
            val current = samples(index).at.instant
            if current.isBefore(from) || current.isAfter(to) then
              Left(PrometheusDecodeProblem.SampleOutsideRange)
            else loop(index + 1, current, monotonic && previous.isBefore(current))
          }

        loop(1, first, monotonic = true)
      }
    }
  }

  private def rejectDuplicateSeries[A](
      series: Vector[A]
  )(labelsOf: A => MetricLabels): Either[PrometheusDecodeProblem, Unit] = {
    val size = series.size
    if size <= 1 then Right(())
    else {
      val seen = scala.collection.mutable.HashSet.empty[MetricLabels]

      @tailrec
      def loop(index: Int): Either[PrometheusDecodeProblem, Unit] =
        if index >= size then Right(())
        else if !seen.add(labelsOf(series(index))) then Left(PrometheusDecodeProblem.DuplicateSeries)
        else loop(index + 1)

      loop(0)
    }
  }

  private def decodeAll[A](
      values: Vector[Json]
  )(decode: Json => Either[PrometheusDecodeProblem, A]): Either[PrometheusDecodeProblem, Vector[A]] = {
    val size = values.size
    val out = Vector.newBuilder[A]

    @tailrec
    def loop(index: Int): Either[PrometheusDecodeProblem, Vector[A]] =
      if index >= size then Right(out.result())
      else
        decode(values(index)) match {
          case Left(problem) => Left(problem)
          case Right(decoded) =>
            val _ = out += decoded
            loop(index + 1)
        }

    loop(0)
  }

  final private case class SuccessPayload(result: Vector[Json], diagnostics: QueryDiagnostics)

  private enum ExpectedResult(val wire: String) {
    case Vector extends ExpectedResult("vector")
    case Matrix extends ExpectedResult("matrix")
  }

  /** Circe's default JSON object construction is last-key-wins. Reject ambiguity before construction so an
    * error status cannot be overwritten by success and two differently escaped copies of a label cannot
    * collapse silently.
    */
  private object DuplicateKeyDetector {
    sealed private trait Frame
    final private case class ObjectFrame(keys: Set[String], expectingKey: Boolean) extends Frame
    private case object ArrayFrame extends Frame

    def validate(body: String): Either[PrometheusDecodeProblem, Unit] = loop(body, 0, Nil)

    @tailrec
    private def loop(
        body: String,
        index: Int,
        frames: List[Frame]
    ): Either[PrometheusDecodeProblem, Unit] =
      if index >= body.length then Right(())
      else
        body.charAt(index) match {
          case '"' =>
            val packed = scanStringEnd(body, index + 1, escaped = false, needsDecode = false)
            if packed < 0L then Right(()) // The JSON parser reports the malformed string.
            else {
              val end = (packed >>> 1).toInt
              val needsDecode = (packed & 1L) != 0L
              frames match {
                case ObjectFrame(keys, true) :: tail =>
                  if !needsDecode then {
                    val key = body.substring(index + 1, end)
                    if keys.contains(key) then Left(PrometheusDecodeProblem.DuplicateObjectKey)
                    else loop(body, end + 1, ObjectFrame(keys + key, false) :: tail)
                  } else
                    decodeKey(body.substring(index, end + 1)) match {
                      case Some(key) if keys.contains(key) =>
                        Left(PrometheusDecodeProblem.DuplicateObjectKey)
                      case Some(key) => loop(body, end + 1, ObjectFrame(keys + key, false) :: tail)
                      case None => loop(body, end + 1, frames)
                    }
                case _ => loop(body, end + 1, frames)
              }
            }
          case '{' => loop(body, index + 1, ObjectFrame(Set.empty, true) :: frames)
          case '[' => loop(body, index + 1, ArrayFrame :: frames)
          case '}' | ']' => loop(body, index + 1, frames.drop(1))
          case ',' =>
            frames match {
              case ObjectFrame(keys, _) :: tail =>
                loop(body, index + 1, ObjectFrame(keys, true) :: tail)
              case _ => loop(body, index + 1, frames)
            }
          case _ => loop(body, index + 1, frames)
        }

    /** Packs `(endIndex, needsDecode)` into a primitive `Long` (`-1L` when unterminated) so string scanning
      * avoids per-token allocations and invokes Circe key decoding only when escapes or control chars appear.
      */
    @tailrec
    private def scanStringEnd(body: String, index: Int, escaped: Boolean, needsDecode: Boolean): Long =
      if index >= body.length then -1L
      else {
        val current = body.charAt(index)
        if escaped then scanStringEnd(body, index + 1, escaped = false, needsDecode = true)
        else if current == '\\' then scanStringEnd(body, index + 1, escaped = true, needsDecode = true)
        else if current == '"' then (index.toLong << 1) | (if needsDecode then 1L else 0L)
        else scanStringEnd(body, index + 1, escaped = false, needsDecode = needsDecode || current < 0x20)
      }

    private def decodeKey(raw: String): Option[String] =
      parser.parse(raw).toOption.flatMap(_.asString)
  }
}

/** Structural limits applied after the HTTP layer has bounded the raw response body. */
final case class PrometheusDecodeLimits(
    maxSeries: Int,
    maxPointsPerSeries: Int,
    maxTotalSamples: Int,
    maxLabelsPerSeries: Int,
    maxLabelBytesPerSeries: Int
)

object PrometheusDecodeLimits {

  val MaxLabelsPerSeries: Int = 64
  val MaxLabelBytesPerSeries: Int = 16 * 1024

  /** Conservative baseline for tests and fixed callers. Query clients derive their validated source limits.
    */
  val Default: PrometheusDecodeLimits = PrometheusDecodeLimits(
    maxSeries = 200,
    maxPointsPerSeries = 600,
    maxTotalSamples = 120000,
    maxLabelsPerSeries = MaxLabelsPerSeries,
    maxLabelBytesPerSeries = MaxLabelBytesPerSeries
  )

  def fromSettings(settings: MetricsSourceSettings): PrometheusDecodeLimits = {
    val total = settings.maxSeriesPerQuery.toLong * settings.maxPointsPerSeries.toLong
    PrometheusDecodeLimits(
      maxSeries = settings.maxSeriesPerQuery,
      maxPointsPerSeries = settings.maxPointsPerSeries,
      maxTotalSamples = total.min(Int.MaxValue.toLong).toInt,
      maxLabelsPerSeries = MaxLabelsPerSeries,
      maxLabelBytesPerSeries = MaxLabelBytesPerSeries
    )
  }
}

enum PrometheusDecodeLimit {
  case Series
  case PointsPerSeries
  case TotalSamples
  case LabelsPerSeries
  case LabelBytesPerSeries
}

object PrometheusDecodeLimit {
  given CanEqual[PrometheusDecodeLimit, PrometheusDecodeLimit] = CanEqual.derived
}

/** Safe failure categories for the JSON boundary. No case carries source-controlled response text. */
enum PrometheusDecodeProblem {
  case InvalidLimits
  case InvalidJson
  case InvalidEnvelope
  case DuplicateObjectKey
  case UpstreamError
  case UnsupportedResultType
  case MismatchedResultType
  case NativeHistogramUnsupported
  case InvalidDiagnostics
  case InvalidSeries
  case InvalidSample
  case LimitExceeded(limit: PrometheusDecodeLimit)
  case DuplicateSeries
  case NonMonotonicSamples
  case SampleOutsideRange
}

object PrometheusDecodeProblem {
  given CanEqual[PrometheusDecodeProblem, PrometheusDecodeProblem] = CanEqual.derived
}
