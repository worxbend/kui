package kui.metrics.infrastructure

import java.time.Instant
import java.util.Locale

import scala.annotation.tailrec
import scala.collection.mutable.{HashSet, ListBuffer}

import kui.metrics.domain.{BrokerSample, PurgatoryQueue, TopicProducer}

/** One line of a Prometheus text exposition, as this adapter needs to see it.
  *
  * The name is kept exactly as it was served and the comparison is done at the point of use, because the two
  * spellings this parser has to survive differ only in case: a JMX exporter run with `lowercaseOutputName`
  * serves `kafka_server_brokertopicmetrics_bytesinpersec_oneminuterate`, and one run without it serves
  * `kafka_server_BrokerTopicMetrics_OneMinuteRate{name="BytesInPerSec",}`.
  */
final case class PrometheusSample(name: String, labels: Map[String, String], value: Double)

object PrometheusSample {
  given CanEqual[PrometheusSample, PrometheusSample] = CanEqual.derived
}

/** The Prometheus text exposition format, reduced to the questions the dashboard's metrics cards ask.
  *
  * ==Why a parser and not a client library==
  *
  * The format is five lines of grammar — a name, optional labels, a value, an optional timestamp, and
  * comments beginning with `#` — and every Prometheus client library that reads it brings a registry, a
  * scrape scheduler and an HTTP stack, all three of which KUI already has and none of which are
  * interchangeable with the ones it has (ADR-037's breaker and bulkhead, ADR-016's retention). What is left
  * of such a library is this file.
  *
  * ==What it recognises, and what it does with everything else==
  *
  * A JMX exporter in front of a Kafka broker serves several hundred families — 670 of them under the stock
  * ruleset, measured against the quickstart broker, recorded in ADR-052:29 and counted in the header of the
  * capture committed beside this file
  * (`services/metrics/infrastructure/test/resources/exposition/kafka-broker-stock-ruleset.txt:7`). This
  * parser reads eight of them. Everything else — log-flush percentiles, JVM heap, the controller's own beans,
  * the exporter's scrape duration — is ignored rather than refused. An adapter that failed on a family it did
  * not know would break on the next Kafka release, and the honest reading of an exposition carrying
  * information KUI does not use is the information KUI does use.
  *
  * The one thing it will not do is answer from nothing: a body carrying none of the eight is a `Left`,
  * because a source that publishes nothing this service reads is a misconfiguration an operator has to be
  * told about, and a sample of nothing but `None`s would file a measured gap on every card instead.
  *
  * ==Aggregates and slices==
  *
  * `BrokerTopicMetrics` is published twice: once for the broker and once per topic, distinguished by a
  * `topic` label. Adding both would count every byte twice — once in the aggregate and once in whichever
  * topic carried it — so the two are read separately and for different cards. The broker-wide throughput
  * takes only the line with **no dimension at all** ([[dimensionsOf]]); the top-producers card takes only the
  * lines dimensioned by `topic` and nothing else.
  *
  * ==Why "no dimension" rather than a list of dimensions to skip==
  *
  * The two get a different answer wrong. A list of known slice labels has to be complete to be safe: the day
  * a broker publishes these families per listener or per rack, a parser holding a list would silently start
  * adding the slices to the aggregate, and the chart would read high with nothing failing. Requiring the
  * aggregate to carry no dimension means an unknown dimension is skipped, and the aggregate — which is
  * published beside every slice — is still there to be read.
  *
  * ==The names below are a contract==
  *
  * `deployment/metrics/kafka-jmx-exporter.yml` whitelists what a broker publishes, and its own comment calls
  * the list a contract with this file. Both spellings are accepted for every family, so the same parser reads
  * a stock-ruleset exporter and a whitelisted one.
  */
object PrometheusExposition {

  // -----------------------------------------------------------------------------------------------
  // The MBean types and attributes this parser reads, lowercased
  // -----------------------------------------------------------------------------------------------

  /** The three throughput rates, spelled as the lowercased JMX MBean attribute they come from. */
  val BytesIn: String = "bytesinpersec"
  val BytesOut: String = "bytesoutpersec"
  val MessagesIn: String = "messagesinpersec"

  /** The Kafka MBean type all three of them live under, and the per-topic slices with them. */
  val BrokerTopicMetrics: String = "brokertopicmetrics"

  /** `kafka.network:type=RequestMetrics,name=TotalTimeMs,request=…`, whose `99thPercentile` the broker
    * computes for itself. KUI never derives a percentile (ADR-052).
    */
  val RequestMetrics: String = "requestmetrics"
  val TotalTimeMs: String = "totaltimems"

  /** The two request kinds the Traffic screen draws, as the broker spells its `request` label. */
  val ProduceRequest: String = "produce"
  val FetchRequest: String = "fetchconsumer"

  /** `kafka.server:type=KafkaRequestHandlerPool,name=RequestHandlerAvgIdlePercent` — the pool that does the
    * disk and replication work, and the design's "IO IDLE". A meter, so the rate suffix applies.
    *
    * The attribute is matched whole. A broker also publishes `BrokerRequestHandlerAvgIdlePercent` and
    * `ControllerRequestHandlerAvgIdlePercent`, which are different pools and different numbers.
    */
  val RequestHandlerPool: String = "kafkarequesthandlerpool"
  val RequestHandlerIdle: String = "requesthandleravgidlepercent"

  /** `kafka.network:type=SocketServer,name=NetworkProcessorAvgIdlePercent` — the design's "NETWORK IDLE". A
    * plain gauge, so there is no rate suffix on it.
    */
  val SocketServer: String = "socketserver"
  val NetworkProcessorIdle: String = "networkprocessoravgidlepercent"

  /** `kafka.server:type=DelayedOperationPurgatory,name=PurgatorySize` — a queue **length**, per delayed
    * operation. There is no purgatory percentage to read (ADR-052).
    */
  val DelayedOperationPurgatory: String = "delayedoperationpurgatory"
  val PurgatorySize: String = "purgatorysize"

  /** Kafka's `BrokerTopicMetrics` are Yammer `Meter`s, so the broker publishes the rate itself and KUI does
    * not have to difference two counters to get one. The one-minute rate rather than the mean rate: a mean
    * taken since the broker booted is a number that stops moving after a week of uptime, which is the one
    * thing a *live* traffic chart must not draw.
    */
  private val RateSuffix: String = "oneminuterate"

  /** The Yammer histogram attribute the latency card is drawn from. */
  private val P99Suffix: String = "99thpercentile"

  /** The label an exporter with no rule file puts the MBean *attribute* in. It is not a dimension: it is the
    * attribute's own identity, which a whitelisted exporter puts in the metric name instead.
    */
  private val AttributeLabel: String = "name"

  /** The dimensions this parser understands, each belonging to exactly one family. */
  private val TopicLabel: String = "topic"
  private val RequestLabel: String = "request"
  private val DelayedOperationLabel: String = "delayedoperation"

  /** Precomputed underscore-anchored attribute tokens so hot-path scrapes avoid per-line string
    * interpolation.
    */
  private val BytesInToken: String = s"_$BytesIn"
  private val BytesOutToken: String = s"_$BytesOut"
  private val MessagesInToken: String = s"_$MessagesIn"
  private val TotalTimeMsToken: String = s"_$TotalTimeMs"
  private val RequestHandlerIdleToken: String = s"_$RequestHandlerIdle"
  private val NetworkProcessorIdleToken: String = s"_$NetworkProcessorIdle"
  private val PurgatorySizeToken: String = s"_$PurgatorySize"

  /** Every sample the body carried, in the order it carried them. Unreadable lines are dropped rather than
    * failing the body: a single malformed line in a three-hundred-family exposition is one metric lost, and
    * refusing the whole scrape over it would lose the other two hundred and ninety-nine.
    */
  def parse(body: String): List[PrometheusSample] = {
    val out = ListBuffer.empty[PrometheusSample]
    val cursor = new LineCursor
    val len = body.length

    @tailrec
    def loop(lineStart: Int): List[PrometheusSample] =
      if lineStart >= len then out.toList
      else {
        val nl = body.indexOf('\n', lineStart)
        val lineEnd = if nl < 0 then len else nl
        parseLineInto(body, lineStart, lineEnd, cursor, out)
        if nl < 0 then out.toList else loop(nl + 1)
      }

    loop(0)
  }

  /** Everything this body says about the broker as of `at`, or the reason it says nothing at all.
    *
    * `at` is the instant KUI took the reading and is a parameter for the reason the port's is: the axis is
    * drawn against KUI's clock, and a sample stamped with an exporter's would put a broker whose clock is two
    * minutes fast into a bucket that has not happened yet.
    *
    * A family the exporter does not serve leaves its field `None` and refuses nothing. That is the rule that
    * makes one dead family cost one card: an operator whose whitelist carries the byte rates and not the
    * request percentiles gets a throughput chart and a latency card that says why it has nothing.
    */
  def brokerSampleAt(at: Instant, body: String): Either[String, BrokerSample] = {
    val acc = new MutableBrokerAccumulator
    val cursor = new LineCursor
    val len = body.length

    @tailrec
    def loop(lineStart: Int): Unit =
      if lineStart < len then {
        val nl = body.indexOf('\n', lineStart)
        val lineEnd = if nl < 0 then len else nl
        accumulateLine(acc, body, lineStart, lineEnd, cursor)
        if nl >= 0 then loop(nl + 1)
      }

    loop(0)

    val sample = BrokerSample(
      at = at,
      bytesInPerSecond = acc.bytesInPerSecond,
      bytesOutPerSecond = acc.bytesOutPerSecond,
      recordsPerSecond = acc.recordsPerSecond,
      produceP99Millis = acc.produceP99Millis,
      fetchP99Millis = acc.fetchP99Millis,
      requestHandlerIdleRatio = acc.requestHandlerIdleRatio,
      networkProcessorIdleRatio = acc.networkProcessorIdleRatio,
      purgatory = acc.purgatory.toList.sortBy(_.operation),
      // The family is present exactly when *some* `BytesInPerSec` line was served, aggregate or slice. That
      // separates "the whitelist omits this family entirely" from "the family is here and carries no topic
      // line" — which is as far as an exposition can separate anything, because a broker with no producers
      // and a ruleset with no per-topic rule serve the same bytes. Both were seen on a live broker; the
      // second fact travels as an empty list and the card's sentence names both of its causes.
      topicBytesInPerSecond = Option.when(acc.hasBytesInFamily)(acc.topicBytesIn.toList.sortBy(_.topic))
    )

    if !sample.isEmpty then Right(sample)
    else if acc.sampleCount == 0 then
      Left(
        "it carries no Prometheus samples at all, so the address is answering with something that is not " +
          "an exposition"
      )
    else
      Left(
        s"it carries ${acc.sampleCount} samples and not one of them is a Kafka broker family this build " +
          s"reads ($BytesIn, $BytesOut, $MessagesIn, $RequestMetrics, $RequestHandlerIdle, " +
          s"$NetworkProcessorIdle, $PurgatorySize); check the exporter's whitelist"
      )
  }

  // -----------------------------------------------------------------------------------------------

  final private class MutableBrokerAccumulator {
    var sampleCount: Int = 0
    var bytesInPerSecond: Option[Double] = None
    var hasBytesInFamily: Boolean = false
    val topicBytesIn: ListBuffer[TopicProducer] = ListBuffer.empty
    val seenTopics: HashSet[String] = HashSet.empty
    var bytesOutPerSecond: Option[Double] = None
    var recordsPerSecond: Option[Double] = None
    var produceP99Millis: Option[Double] = None
    var fetchP99Millis: Option[Double] = None
    var requestHandlerIdleRatio: Option[Double] = None
    var networkProcessorIdleRatio: Option[Double] = None
    val purgatory: ListBuffer[PurgatoryQueue] = ListBuffer.empty
    val seenPurgatoryOperations: HashSet[String] = HashSet.empty
  }

  final private class LineCursor {
    var nameStart: Int = 0
    var nameEnd: Int = 0
    var labelsStart: Int = -1
    var labelsEnd: Int = -1
    var value: Double = Double.NaN
  }

  final private case class ParsedMetricLine(
      nameLower: String,
      labels: Map[String, String],
      attrLabelLower: Option[String],
      value: Double
  ) {
    def isRate: Boolean = nameLower.endsWith(RateSuffix)

    /** Whether this line is the named attribute, under either naming scheme.
      *
      * The attribute is anchored at a `_` in the metric name, so `replicationbytesinpersec` — which is a
      * different number, and a much smaller one — cannot be read as `bytesinpersec`, and
      * `brokerrequesthandleravgidlepercent` cannot be read as `requesthandleravgidlepercent`.
      */
    def hasAttribute(attributeToken: String, attribute: String): Boolean =
      nameLower.contains(attributeToken) || attrLabelLower.contains(attribute)
  }

  /** Linear, non-backtracking scanner for the Prometheus exposition line grammar:
    * `^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?\s+([^\s]+)(?:\s+[^\s]+)?\s*$`
    *
    * Populates `cursor` and returns `true` when the trimmed line carries a valid metric name, optional label
    * block, and finite IEEE-754 double value; returns `false` for comments, blank lines, malformed lines, or
    * non-finite values (`NaN`, `+Inf`, `-Inf`, overflow).
    */
  private def scanFiniteLine(
      body: String,
      lineStart: Int,
      lineEnd: Int,
      cursor: LineCursor
  ): Boolean = {
    val start = trimStart(body, lineStart, lineEnd)
    val end = trimEnd(body, start, lineEnd)
    if start >= end || body.charAt(start) == '#' || !isMetricNameStart(body.charAt(start)) then false
    else {
      val nameEnd = scanMetricNameEnd(body, start + 1, end)
      if nameEnd >= end then false
      else {
        val afterName = body.charAt(nameEnd)
        if afterName == '{' then scanBracedLine(body, start, nameEnd, end, cursor)
        else if isSpace(afterName) then scanUnbracedLine(body, start, nameEnd, end, cursor)
        else false
      }
    }
  }

  private def scanBracedLine(
      body: String,
      nameStart: Int,
      nameEnd: Int,
      end: Int,
      cursor: LineCursor
  ): Boolean = {
    val labelOpenEnd = nameEnd + 1
    val tok1Start = scanNonSpaceBackward(body, labelOpenEnd, end)
    if tok1Start <= labelOpenEnd || !isSpace(body.charAt(tok1Start - 1)) then false
    else {
      val beforeTok1 = skipSpacesBackward(body, labelOpenEnd, tok1Start)
      if beforeTok1 > labelOpenEnd && body.charAt(beforeTok1 - 1) == '}' then {
        val parsed = parseFiniteDoubleOrNaN(body.substring(tok1Start, end))
        if java.lang.Double.isNaN(parsed) then false
        else {
          cursor.nameStart = nameStart
          cursor.nameEnd = nameEnd
          cursor.labelsStart = labelOpenEnd
          cursor.labelsEnd = beforeTok1 - 1
          cursor.value = parsed
          true
        }
      } else if beforeTok1 <= labelOpenEnd then false
      else {
        val tok2Start = scanNonSpaceBackward(body, labelOpenEnd, beforeTok1)
        if tok2Start <= labelOpenEnd || !isSpace(body.charAt(tok2Start - 1)) then false
        else {
          val beforeTok2 = skipSpacesBackward(body, labelOpenEnd, tok2Start)
          if beforeTok2 > labelOpenEnd && body.charAt(beforeTok2 - 1) == '}' then {
            val parsed = parseFiniteDoubleOrNaN(body.substring(tok2Start, beforeTok1))
            if java.lang.Double.isNaN(parsed) then false
            else {
              cursor.nameStart = nameStart
              cursor.nameEnd = nameEnd
              cursor.labelsStart = labelOpenEnd
              cursor.labelsEnd = beforeTok2 - 1
              cursor.value = parsed
              true
            }
          } else false
        }
      }
    }
  }

  private def scanUnbracedLine(
      body: String,
      nameStart: Int,
      nameEnd: Int,
      end: Int,
      cursor: LineCursor
  ): Boolean = {
    val valStart = skipSpacesForward(body, nameEnd + 1, end)
    val valEnd = scanNonSpaceForward(body, valStart, end)
    if valStart >= valEnd then false
    else {
      val afterVal = skipSpacesForward(body, valEnd, end)
      val validTail =
        if afterVal >= end then true
        else {
          val tsEnd = scanNonSpaceForward(body, afterVal, end)
          skipSpacesForward(body, tsEnd, end) >= end
        }
      if !validTail then false
      else {
        val parsed = parseFiniteDoubleOrNaN(body.substring(valStart, valEnd))
        if java.lang.Double.isNaN(parsed) then false
        else {
          cursor.nameStart = nameStart
          cursor.nameEnd = nameEnd
          cursor.labelsStart = -1
          cursor.labelsEnd = -1
          cursor.value = parsed
          true
        }
      }
    }
  }

  /** `NaN`, `+Inf` and `-Inf` are legal exposition values and are not measurements: a JMX attribute that has
    * not been populated since the broker started reads as `NaN`, and a counter an exporter could not read
    * reads as `+Inf`. Charting either is the fabricated figure this product exists not to draw.
    */
  private def parseFiniteDoubleOrNaN(raw: String): Double =
    try {
      val parsed = java.lang.Double.parseDouble(raw)
      if java.lang.Double.isFinite(parsed) then parsed else Double.NaN
    } catch {
      case _: NumberFormatException => Double.NaN
    }

  private def parseLineInto(
      body: String,
      lineStart: Int,
      lineEnd: Int,
      cursor: LineCursor,
      out: ListBuffer[PrometheusSample]
  ): Unit =
    if scanFiniteLine(body, lineStart, lineEnd, cursor) then {
      val name = body.substring(cursor.nameStart, cursor.nameEnd)
      val labels =
        if cursor.labelsStart < 0 || cursor.labelsStart == cursor.labelsEnd then Map.empty[String, String]
        else labelsOf(body, cursor.labelsStart, cursor.labelsEnd)
      val _ = out += PrometheusSample(name, labels, cursor.value)
    }

  private inline def toAsciiLower(c: Char): Char =
    if c >= 'A' && c <= 'Z' then (c + 32).toChar else c

  private def endsWithLowerAscii(s: String, start: Int, end: Int, lowerSuffix: String): Boolean = {
    val suffixLen = lowerSuffix.length
    if end - start < suffixLen then false
    else {
      val offset = end - suffixLen

      @tailrec
      def loop(i: Int): Boolean =
        if i >= suffixLen then true
        else if toAsciiLower(s.charAt(offset + i)) == lowerSuffix.charAt(i) then loop(i + 1)
        else false

      loop(0)
    }
  }

  private def containsLowerAscii(s: String, start: Int, end: Int, lowerNeedle: String): Boolean = {
    val needleLen = lowerNeedle.length
    val lastStart = end - needleLen
    if lastStart < start then false
    else {
      val firstChar = lowerNeedle.charAt(0)

      @tailrec
      def matchAt(pos: Int, j: Int): Boolean =
        if j >= needleLen then true
        else if toAsciiLower(s.charAt(pos + j)) == lowerNeedle.charAt(j) then matchAt(pos, j + 1)
        else false

      @tailrec
      def search(pos: Int): Boolean =
        if pos > lastStart then false
        else if toAsciiLower(s.charAt(pos)) == firstChar && matchAt(pos, 1) then true
        else search(pos + 1)

      search(start)
    }
  }

  private def isCandidateMetric(s: String, nameStart: Int, nameEnd: Int): Boolean = {
    val isRate = endsWithLowerAscii(s, nameStart, nameEnd, RateSuffix)
    (isRate && (containsLowerAscii(s, nameStart, nameEnd, BrokerTopicMetrics) ||
      containsLowerAscii(s, nameStart, nameEnd, RequestHandlerPool))) ||
    (endsWithLowerAscii(s, nameStart, nameEnd, P99Suffix) &&
      containsLowerAscii(s, nameStart, nameEnd, RequestMetrics)) ||
    containsLowerAscii(s, nameStart, nameEnd, SocketServer) ||
    containsLowerAscii(s, nameStart, nameEnd, DelayedOperationPurgatory)
  }

  private def accumulateLine(
      acc: MutableBrokerAccumulator,
      body: String,
      lineStart: Int,
      lineEnd: Int,
      cursor: LineCursor
  ): Unit =
    if scanFiniteLine(body, lineStart, lineEnd, cursor) then {
      acc.sampleCount += 1
      if isCandidateMetric(body, cursor.nameStart, cursor.nameEnd) then {
        val strictLabels =
          if cursor.labelsStart < 0 || cursor.labelsStart == cursor.labelsEnd then
            Some(Map.empty[String, String])
          else labelsOfStrict(body, cursor.labelsStart, cursor.labelsEnd)

        strictLabels.foreach { labels =>
          val parsed = ParsedMetricLine(
            nameLower = body.substring(cursor.nameStart, cursor.nameEnd).toLowerCase(Locale.ROOT),
            labels = labels,
            attrLabelLower = labelOf(labels, AttributeLabel).map(_.toLowerCase(Locale.ROOT)),
            value = cursor.value
          )
          accumulateCandidate(acc, parsed)
        }
      }
    }

  private def accumulateCandidate(
      acc: MutableBrokerAccumulator,
      line: ParsedMetricLine
  ): Unit = {
    accumulateBrokerTopic(acc, line)
    accumulateRequestLatency(acc, line)
    accumulateHandlerPool(acc, line)
    accumulateSocketServer(acc, line)
    accumulatePurgatory(acc, line)
  }

  private def accumulateBrokerTopic(
      acc: MutableBrokerAccumulator,
      line: ParsedMetricLine
  ): Unit =
    if line.isRate && line.nameLower.contains(BrokerTopicMetrics) then {
      accumulateBytesIn(acc, line)
      if acc.bytesOutPerSecond.isEmpty &&
        line.hasAttribute(BytesOutToken, BytesOut) &&
        hasNoDimensions(line.labels)
      then acc.bytesOutPerSecond = Some(line.value)

      if acc.recordsPerSecond.isEmpty &&
        line.hasAttribute(MessagesInToken, MessagesIn) &&
        hasNoDimensions(line.labels)
      then acc.recordsPerSecond = Some(line.value)
    }

  private def accumulateBytesIn(
      acc: MutableBrokerAccumulator,
      line: ParsedMetricLine
  ): Unit =
    if line.hasAttribute(BytesInToken, BytesIn) then {
      acc.hasBytesInFamily = true
      if acc.bytesInPerSecond.isEmpty && hasNoDimensions(line.labels) then
        acc.bytesInPerSecond = Some(line.value)
      singleDimensionValue(line.labels, TopicLabel).foreach { topic =>
        if acc.seenTopics.add(topic) then {
          val _ = acc.topicBytesIn += TopicProducer(topic, line.value)
        }
      }
    }

  private def accumulateRequestLatency(
      acc: MutableBrokerAccumulator,
      line: ParsedMetricLine
  ): Unit =
    if line.nameLower.endsWith(P99Suffix) &&
      line.nameLower.contains(RequestMetrics) &&
      (acc.produceP99Millis.isEmpty || acc.fetchP99Millis.isEmpty) &&
      line.hasAttribute(TotalTimeMsToken, TotalTimeMs)
    then
      singleDimensionValue(line.labels, RequestLabel).map(_.toLowerCase(Locale.ROOT)) match {
        case Some(ProduceRequest) if acc.produceP99Millis.isEmpty =>
          acc.produceP99Millis = Some(line.value)
        case Some(FetchRequest) if acc.fetchP99Millis.isEmpty =>
          acc.fetchP99Millis = Some(line.value)
        case _ => ()
      }

  private def accumulateHandlerPool(
      acc: MutableBrokerAccumulator,
      line: ParsedMetricLine
  ): Unit =
    if line.isRate &&
      line.nameLower.contains(RequestHandlerPool) &&
      acc.requestHandlerIdleRatio.isEmpty &&
      line.hasAttribute(RequestHandlerIdleToken, RequestHandlerIdle) &&
      hasNoDimensions(line.labels)
    then acc.requestHandlerIdleRatio = Some(line.value)

  private def accumulateSocketServer(
      acc: MutableBrokerAccumulator,
      line: ParsedMetricLine
  ): Unit =
    if line.nameLower.contains(SocketServer) &&
      acc.networkProcessorIdleRatio.isEmpty &&
      line.hasAttribute(NetworkProcessorIdleToken, NetworkProcessorIdle) &&
      hasNoDimensions(line.labels)
    then acc.networkProcessorIdleRatio = Some(line.value)

  private def accumulatePurgatory(
      acc: MutableBrokerAccumulator,
      line: ParsedMetricLine
  ): Unit =
    if line.nameLower.contains(DelayedOperationPurgatory) &&
      line.hasAttribute(PurgatorySizeToken, PurgatorySize)
    then
      singleDimensionValue(line.labels, DelayedOperationLabel).foreach { operation =>
        if acc.seenPurgatoryOperations.add(operation) then {
          val _ = acc.purgatory += PurgatoryQueue(operation, Math.round(line.value))
        }
      }

  /** One label's value, whatever case the exporter spelled the key in.
    *
    * `lowercaseOutputLabelNames` is a rule file's setting and an exporter run without one serves
    * `delayedOperation` where a whitelisted one serves `delayedoperation`. Both stacks KUI ships set it; an
    * operator pointing this build at their own exporter has not necessarily done so, and a key lookup that
    * matched only one spelling would silently drop a whole family for them.
    */
  private def labelOf(labels: Map[String, String], key: String): Option[String] =
    labels.collectFirst { case (name, value) if name.equalsIgnoreCase(key) => value }

  /** Whether `labels` carries no slice dimension (ignoring the non-dimensional `name` attribute label). */
  private def hasNoDimensions(labels: Map[String, String]): Boolean =
    labels.keysIterator.forall(_.equalsIgnoreCase(AttributeLabel))

  /** The value of `dimension` if and only if it is the sole slice dimension present (ignoring `name`). */
  private def singleDimensionValue(labels: Map[String, String], dimension: String): Option[String] = {
    val iter = labels.iterator

    @tailrec
    def loop(found: Option[String]): Option[String] =
      if !iter.hasNext then found
      else {
        val entry = iter.next()
        val key = entry._1
        if key.equalsIgnoreCase(AttributeLabel) then loop(found)
        else if key.equalsIgnoreCase(dimension) then loop(if found.isDefined then found else Some(entry._2))
        else None
      }

    loop(None)
  }

  /** The label set between a sample's braces: `a="1",b="2",` read left to right in one pass.
    *
    * ==Why a scanner and not a regular expression==
    *
    * The obvious pattern, `name="((?:[^"\\]|\\.)*)"`, is a starred alternation, and `java.util.regex` matches
    * one of those by recursing once per character. Label values come from an exporter KUI does not control,
    * in a body capped at 4 MiB by default, and a value of a few thousand characters overflows the matcher's
    * stack. `StackOverflowError` is a `VirtualMachineError`: no `NonFatal` guard on the scrape path catches
    * it, and cats-effect answers a fatal error on any fiber by shutting down every `IORuntime` in the
    * process. One long label value took down the metrics service, or every service in all-in-one.
    *
    * This reads each character at most once and holds no stack of its own, so its cost is the length of the
    * line and nothing else.
    *
    * ==What it reads==
    *
    * A label name (`[a-zA-Z_][a-zA-Z0-9_]*`), then `="`, then a value in which `\x` is one escaped character
    * and the first unescaped `"` ends it, then any run of `,` and whitespace before the next label. The
    * trailing comma the JMX exporter prints is one such run. A later label with the same name replaces an
    * earlier one, as `toMap` did. A malformed tail ends the scan and keeps the labels already read: one bad
    * label costs the labels after it, never the line's value.
    */
  private def labelsOf(raw: String, from: Int, to: Int): Map[String, String] = {
    @tailrec
    def labelsFrom(at: Int, read: Map[String, String]): Map[String, String] =
      labelAt(raw, skipSeparators(raw, at, to), to) match {
        case Some(ScannedLabel(name, value, next)) => labelsFrom(next, read + (name -> unescape(value)))
        case None => read
      }

    labelsFrom(from, Map.empty)
  }

  /** Strict counterpart of [[labelsOf]] for [[brokerSampleAt]]: rejects any label block that stops before
    * consuming the entire brace body so a truncated/malformed dimension tail can never turn a sliced metric
    * into a broker-wide aggregate.
    */
  private def labelsOfStrict(raw: String, from: Int, to: Int): Option[Map[String, String]] = {
    @tailrec
    def labelsFrom(at: Int, read: Map[String, String]): Option[Map[String, String]] = {
      val pos = skipSeparators(raw, at, to)
      if pos == to then Some(read)
      else
        labelAt(raw, pos, to) match {
          case Some(ScannedLabel(name, value, next)) => labelsFrom(next, read + (name -> unescape(value)))
          case None => None
        }
    }

    labelsFrom(from, Map.empty)
  }

  /** One label read from `raw`: its name, its still-escaped value, and the index past its closing quote. */
  final private case class ScannedLabel(name: String, value: String, next: Int)

  /** The label starting exactly at `start`, or `None` when the text there is not a well-formed label. */
  private def labelAt(raw: String, start: Int, endLimit: Int): Option[ScannedLabel] =
    if start >= endLimit || !isLabelNameStart(raw.charAt(start)) then None
    else {
      val end = nameEnd(raw, start + 1, endLimit)
      val valueStart = end + 2

      if endLimit - end < 2 || raw.charAt(end) != '=' || raw.charAt(end + 1) != '"' then None
      else
        closingQuote(raw, valueStart, endLimit).map(close =>
          ScannedLabel(raw.substring(start, end), raw.substring(valueStart, close), close + 1)
        )
    }

  /** The index just past the last character of a label name that has already begun before `at`. */
  @tailrec
  private def nameEnd(raw: String, at: Int, endLimit: Int): Int =
    if at < endLimit && isLabelNamePart(raw.charAt(at)) then nameEnd(raw, at + 1, endLimit) else at

  /** The index of the unescaped `"` that ends a value beginning at `at`, or `None` if the value never ends.
    *
    * A backslash consumes the character after it whatever that character is, so `\"` and `\\` are each one
    * step and neither can end the value. A backslash with nothing after it is an unterminated value.
    */
  @tailrec
  private def closingQuote(raw: String, at: Int, endLimit: Int): Option[Int] =
    if at >= endLimit then None
    else
      raw.charAt(at) match {
        case '"' => Some(at)
        case '\\' => if at + 1 < endLimit then closingQuote(raw, at + 2, endLimit) else None
        case _ => closingQuote(raw, at + 1, endLimit)
      }

  /** The index of the first character at or after `at` that is neither a comma nor whitespace. */
  @tailrec
  private def skipSeparators(raw: String, at: Int, endLimit: Int): Int =
    if at < endLimit && (raw.charAt(at) == ',' || raw.charAt(at).isWhitespace) then
      skipSeparators(raw, at + 1, endLimit)
    else at

  @tailrec
  private def trimStart(s: String, from: Int, to: Int): Int =
    if from < to && s.charAt(from) <= ' ' then trimStart(s, from + 1, to) else from

  @tailrec
  private def trimEnd(s: String, from: Int, to: Int): Int =
    if to > from && s.charAt(to - 1) <= ' ' then trimEnd(s, from, to - 1) else to

  private inline def isSpace(c: Char): Boolean =
    c == ' ' || c == '\t' || c == '\n' || c == '\u000b' || c == '\f' || c == '\r'

  private inline def isMetricNameStart(c: Char): Boolean =
    (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == ':'

  private inline def isMetricNamePart(c: Char): Boolean =
    isMetricNameStart(c) || (c >= '0' && c <= '9')

  @tailrec
  private def scanMetricNameEnd(s: String, at: Int, end: Int): Int =
    if at < end && isMetricNamePart(s.charAt(at)) then scanMetricNameEnd(s, at + 1, end) else at

  @tailrec
  private def skipSpacesForward(s: String, at: Int, end: Int): Int =
    if at < end && isSpace(s.charAt(at)) then skipSpacesForward(s, at + 1, end) else at

  @tailrec
  private def scanNonSpaceForward(s: String, at: Int, end: Int): Int =
    if at < end && !isSpace(s.charAt(at)) then scanNonSpaceForward(s, at + 1, end) else at

  @tailrec
  private def skipSpacesBackward(s: String, min: Int, at: Int): Int =
    if at > min && isSpace(s.charAt(at - 1)) then skipSpacesBackward(s, min, at - 1) else at

  @tailrec
  private def scanNonSpaceBackward(s: String, min: Int, at: Int): Int =
    if at > min && !isSpace(s.charAt(at - 1)) then scanNonSpaceBackward(s, min, at - 1) else at

  /** `[a-zA-Z_]`, spelled out because `Char.isLetter` would admit every alphabet Unicode has. */
  private inline def isLabelNameStart(c: Char): Boolean =
    (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'

  /** `[a-zA-Z0-9_]`. */
  private inline def isLabelNamePart(c: Char): Boolean =
    isLabelNameStart(c) || (c >= '0' && c <= '9')

  /** The three escapes the format defines inside a label value, decoded in a single left-to-right pass so an
    * escaped backslash (`\\`) is never re-interpreted as the prefix of a following `n` or `"`. Unrecognised
    * `\x` sequences are preserved verbatim.
    */
  private def unescape(value: String): String =
    if !value.contains('\\') then value
    else {
      val out = new StringBuilder(value.length)

      @tailrec
      def loop(at: Int): String =
        if at >= value.length then out.result()
        else if value.charAt(at) == '\\' && at + 1 < value.length then
          value.charAt(at + 1) match {
            case '\\' =>
              val _ = out.append('\\')
              loop(at + 2)
            case '"' =>
              val _ = out.append('"')
              loop(at + 2)
            case 'n' =>
              val _ = out.append('\n')
              loop(at + 2)
            case other =>
              val _ = out.append('\\').append(other)
              loop(at + 2)
          }
        else {
          val _ = out.append(value.charAt(at))
          loop(at + 1)
        }

      loop(0)
    }
}
