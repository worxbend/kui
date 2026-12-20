package kui.message.application

import scala.concurrent.duration.{Duration, FiniteDuration}

import cats.effect.kernel.{Async, Ref, Temporal}
import cats.syntax.all.*
import fs2.Stream

import kui.kernel.TopicName
import kui.kernel.browse.{Direction, PollBudget, SeekMode}
import kui.kernel.error.KuiError
import kui.message.domain.ports.{ClusterProfileSource, SerdeSource}
import kui.message.domain.{
  BrowseLimits,
  BrowseRequest,
  DecodedRecord,
  MatchOperator,
  PreparedMatch,
  TrackHit,
  TrackQuery
}

/** What a track has to say. */
enum TrackEvent {

  /** A record that matched, and the topic it was in. */
  case Hit(hit: TrackHit)

  /** How much has been read so far, so that a scan which matches nothing does not look like a scan that is
    * stuck. It is the same distinction the browse's `consumed` event makes, and for the same reason: reading
    * a million records and matching none of them is the ordinary case for a track, and without a number on
    * screen it is indistinguishable from an empty cluster.
    */
  case Scanned(topic: TopicName, read: Long, matched: Long)

  /** The scan finished. `truncated` is true unless every topic positively reached its captured end and the
    * hit limit was not reached. Budget exhaustion and unavailable topics must not look like a complete
    * search.
    */
  case Finished(read: Long, matched: Long, truncated: Boolean)

  /** The scan stopped because something broke. It carries the ordinary `KuiError` so that the layer above
    * renders it with the code it already knows.
    */
  case Failed(error: KuiError)
}

object TrackEvent {
  given CanEqual[TrackEvent, TrackEvent] = CanEqual.derived
}

/** Following one business event across several topics (ET-001, ADR-029).
  *
  * ==What it is==
  *
  * "Where did order 4711 go?" — the question a support engineer actually has, and the one thing a console
  * consumer cannot answer, because the answer spans six topics and they have to be read together and put in
  * time order. Kouncil's defining second feature, and the reason its users keep it.
  *
  * ==Why it is a scan and not an index==
  *
  * Because KUI holds no index and building one would be a database. So a track is a bounded read of each
  * named topic over a closed time window, and every bound is mandatory: `TrackQuery` refuses an unordered
  * window, a window wider than the deployment allows, and a query with no topics — because an unbounded scan
  * of a production cluster is not a search, it is an outage with a progress bar.
  *
  * ==Why there is no join here==
  *
  * ADR-029 is explicit: a track adds the topic to each hit and stops. Correlating hits into one event — the
  * graph, the causal order — is M9's work, and building it here on the assumption that this was it would be
  * the expensive mistake. The hits come back in the order they were read, and the screen sorts them by
  * timestamp, which is what a person means by "in order".
  *
  * ==Why the topics are read one at a time==
  *
  * A track over six topics is six Kafka consumers. Read together they are six times the load on a cluster
  * somebody is already investigating an incident on, and the wall-clock saving is smaller than it looks
  * because the budget bounds the whole scan either way. Sequential also gives the deterministic partial
  * result that makes the `limit` ending meaningful: the hits are "the first `limit` in this topic order", not
  * "whichever six consumers happened to win".
  */
trait TrackUseCase[F[_]] {
  def track(query: TrackQuery, budget: PollBudget): Stream[F, TrackEvent]
}

object TrackUseCase {

  /** How many records go by between two `Scanned` events. The same number the browse uses, for the same
    * reason: often enough that a long scan visibly moves, rarely enough that it does not spend its bandwidth
    * reporting on itself.
    */
  val ProgressEvery: Long = 500L

  def make[F[_]: Temporal](
      clusters: ClusterProfileSource[F],
      serdes: SerdeSource[F],
      source: RecordSource[F],
      masking: RecordMasking[F],
      limits: BrowseLimits = BrowseLimits.Default
  ): TrackUseCase[F] =
    makeImpl[F](
      clusters,
      serdes,
      source,
      masking,
      limits,
      runRegex = (prepared, record, allowedNanos) =>
        Temporal[F].cede.map(_ => prepared.matchesWithin(record, allowedNanos)) <* Temporal[F].cede
    )

  /** Like [[make]], offloading [[MatchOperator.Regex]] evaluation to the blocking pool via
    * `Async[F].interruptible` so CPU-bound regex backtracking cannot starve compute workers and aborts
    * promptly via thread interruption when cancelled or timed out.
    */
  def makeAsync[F[_]: Async](
      clusters: ClusterProfileSource[F],
      serdes: SerdeSource[F],
      source: RecordSource[F],
      masking: RecordMasking[F],
      limits: BrowseLimits = BrowseLimits.Default
  ): TrackUseCase[F] =
    makeImpl[F](
      clusters,
      serdes,
      source,
      masking,
      limits,
      runRegex = (prepared, record, allowedNanos) =>
        Async[F].interruptible(prepared.matchesWithin(record, allowedNanos))
    )

  private def makeImpl[F[_]: Temporal](
      clusters: ClusterProfileSource[F],
      serdes: SerdeSource[F],
      source: RecordSource[F],
      masking: RecordMasking[F],
      limits: BrowseLimits,
      runRegex: (PreparedMatch, DecodedRecord, Long) => F[Boolean]
  ): TrackUseCase[F] =
    new TrackUseCase[F] {

      def track(query: TrackQuery, budget: PollBudget): Stream[F, TrackEvent] =
        Stream.eval(clusters.cluster(query.cluster)).flatMap {
          case Left(error) => Stream.emit(TrackEvent.Failed(error))
          case Right(_) =>
            Stream.eval((Ref.of[F, Progress](Progress.empty), Temporal[F].monotonic).tupled).flatMap {
              case (progress, startedAt) =>
                val ctx = TrackContext(query, budget, PreparedMatch.of(query.matcher), progress, startedAt)
                scanning(ctx).interruptAfter(budget.deadline) ++ ending(ctx)
            }
        }

      /** Every named topic, in the order the caller named them, until the limit is reached. */
      private def scanning(ctx: TrackContext[F]): Stream[F, TrackEvent] =
        Stream
          .emits(ctx.query.topics.toList)
          .flatMap(topic => topicScan(ctx, topic))
          // The scan stops as soon as the limit is reached. It also stops *between* topics — `topicScan`
          // checks before it opens anything — because without that a track whose first topic filled the
          // limit would still open a consumer on the other five and read them to no purpose.
          .through(stopAtLimit(ctx))

      private def topicScan(ctx: TrackContext[F], topic: TopicName): Stream[F, TrackEvent] =
        requestFor(ctx.query, topic) match {
          // A topic name that will not make a legal browse is reported and skipped rather than failing the
          // whole track: five topics' worth of answers is a better answer than none.
          case Left(error) => Stream.emit(TrackEvent.Failed(error))
          case Right(request) =>
            Stream.eval((ctx.progress.get, Temporal[F].monotonic).tupled).flatMap { case (before, now) =>
              val remaining = ctx.budget.consume(
                math.min(before.read, Int.MaxValue.toLong).toInt,
                before.bytes,
                now - ctx.startedAt
              )
              if before.matched >= ctx.query.limit.toLong || remaining.isExhausted then Stream.empty
              else
                // Once per topic, not once per record, and not once per track: masking rules are scoped
                // by topic pattern, so a track over six topics has six answers and each is constant for
                // the whole of its topic's scan.
                Stream.eval(masking.forTopic(ctx.query.cluster, topic)).flatMap { mask =>
                  val topicCtx = TopicScan(topic, mask)
                  source
                    .scan(request, remaining)
                    .takeThrough {
                      case ScanEvent.Failed(_) => false
                      case _ => true
                    }
                    .evalMap {
                      case ScanEvent.Failed(error) => (TrackEvent.Failed(error): TrackEvent).some.pure[F]
                      case ScanEvent.Completed(ScanCompletion.End) =>
                        ctx.progress
                          .update(now => now.copy(completedTopics = now.completedTopics + 1))
                          .as(Option.empty[TrackEvent])
                      case ScanEvent.Completed(_) => Option.empty[TrackEvent].pure[F]
                      case ScanEvent.Record(raw) => consider(ctx, topicCtx, raw)
                    }
                    .unNone
                }
            }
        }

      /** One record: decode it, count it, and say so if it matched or if enough have gone by.
        *
        * The window's far end is checked here rather than by the browse, because a browse has no notion of
        * "until": it seeks to a timestamp and reads forwards. Both endpoints are checked for every record:
        * CreateTime timestamps can regress at later offsets, so neither endpoint is a stopping condition.
        */
      private def consider(
          ctx: TrackContext[F],
          topicCtx: TopicScan,
          raw: RawRecord
      ): F[Option[TrackEvent]] =
        if raw.timestamp.isBefore(ctx.query.from) || raw.timestamp.isAfter(ctx.query.until) then
          ctx.progress.update(_.saw(raw, false)).as(Option.empty[TrackEvent])
        else
          decode(ctx.query, topicCtx, raw).flatMap { record =>
            matchRecord(ctx, record).flatMap { matched =>
              ctx.progress.updateAndGet(_.saw(raw, matched)).map { now =>
                if matched && now.matched <= ctx.query.limit.toLong then
                  Some(TrackEvent.Hit(TrackHit(topicCtx.topic, record)))
                else if now.read % ProgressEvery == 0L then
                  Some(TrackEvent.Scanned(topicCtx.topic, now.read, now.matched))
                else None
              }
            }
          }

      /** Evaluates `ctx.prepared` against one decoded record.
        *
        * For [[MatchOperator.Regex]], clamps the per-record CPU budget to the remaining track deadline and
        * yields cooperatively around the synchronous match so pathological patterns cannot starve compute
        * threads or delay deadline interruption.
        */
      private def matchRecord(ctx: TrackContext[F], record: DecodedRecord): F[Boolean] =
        ctx.query.matcher.operator match {
          case MatchOperator.Regex =>
            Temporal[F].monotonic.flatMap { now =>
              val remaining = ctx.budget.deadline - (now - ctx.startedAt)
              val allowedNanos =
                if remaining <= Duration.Zero then 0L
                else math.min(PreparedMatch.MatchBudget.toNanos, remaining.toNanos)
              if allowedNanos <= 0L then Temporal[F].cede.as(false)
              else runRegex(ctx.prepared, record, allowedNanos)
            }
          case _ =>
            ctx.prepared.matches(record).pure[F]
        }

      /** Ends the stream once the limit has been reached, whichever topic reached it. */
      private def stopAtLimit(ctx: TrackContext[F]): Stream[F, TrackEvent] => Stream[F, TrackEvent] =
        _.evalMap(event => ctx.progress.get.map(now => (event, now.matched >= ctx.query.limit.toLong)))
          .takeThrough((_, reached) => !reached)
          .map(_._1)

      private def ending(ctx: TrackContext[F]): Stream[F, TrackEvent] =
        Stream.eval(ctx.progress.get).map { now =>
          TrackEvent.Finished(
            now.read,
            now.matched,
            truncated = now.matched >= ctx.query.limit.toLong || now.completedTopics < ctx.query.topics.size
          )
        }

      /** One topic's slice of the track, as an ordinary browse.
        *
        * A forward read from the window's start, which is what makes the hits come back in time order per
        * topic and is why `AtTimestamp` exists. The limit is the *record* ceiling rather than the hit
        * ceiling: a scan may legitimately read every record in the window and match one of them.
        */
      private def requestFor(query: TrackQuery, topic: TopicName): Either[KuiError, BrowseRequest] =
        BrowseRequest.of(
          cluster = query.cluster,
          topic = topic,
          seek = SeekMode.AtTimestamp(query.from.toEpochMilli),
          direction = Some(Direction.Forward),
          partitions = None,
          limit = Some(limits.max),
          isolation = Some(query.isolation),
          keySerde = None,
          valueSerde = None,
          stringFilter = None,
          filter = None,
          live = false,
          limits = limits
        )

      /** The same decoding a browse does, so that what a track matches on is what the screen would show.
        *
        * Matching on the decoded text and not the raw bytes is the point: a person searching for `order-4711`
        * means the characters they can read, and a search of the bytes would miss it on every topic whose
        * values are not plain text — which is most of them.
        *
        * The mask is applied here for the same reason and with the same consequence as in the browse
        * (`RecordMasking`): a track matches on what the screen would show, so a masked field is not
        * trackable. A track that matched on the unmasked text would be a search over exactly the values the
        * rule hides, and it would return the record while drawing a row of asterisks — which tells the
        * searcher what they were looking for without ever printing it.
        */
      private def decode(
          query: TrackQuery,
          topicCtx: TopicScan,
          raw: RawRecord
      ): F[DecodedRecord] =
        RecordDecoder.decode(serdes, query.cluster, topicCtx.topic, None, None, raw, topicCtx.mask)
    }

  /** Immutable per-run context threaded through a single track scan. */
  final private case class TrackContext[F[_]](
      query: TrackQuery,
      budget: PollBudget,
      prepared: PreparedMatch,
      progress: Ref[F, Progress],
      startedAt: FiniteDuration
  )

  /** Per-topic topic name and resolved mask for one topic slice of a track. */
  final private case class TopicScan(topic: TopicName, mask: RecordMask)

  /** How much has been read and how much has matched, across every topic in the scan. */
  final private case class Progress(read: Long, matched: Long, bytes: Long, completedTopics: Int) {
    def saw(record: RawRecord, hit: Boolean): Progress =
      copy(
        read = read + 1L,
        matched = if hit then matched + 1L else matched,
        bytes = RawRecord.saturatingAdd(bytes, record.serialisedSize)
      )
  }

  private object Progress {
    val empty: Progress = Progress(0L, 0L, 0L, 0)
  }
}
