package kui.topic.application

import java.time.Instant

import scala.compiletime.asMatchable
import scala.util.hashing.MurmurHash3

import cats.effect.kernel.Concurrent
import cats.syntax.all.*

import kui.kernel.{ClusterId, TopicName}
import kui.topic.domain.{TopicAdmin, TopicDetail, TopicError, TopicSnapshot, TopicSummary}

/** A value, plus whether it was read now or recovered from the last snapshot.
  *
  * The edge turns this into `Section.Ok` or `Section.Stale`. Making it explicit here rather than letting the
  * `api` layer infer it from a timestamp stops that layer from guessing, and a guess there is how a page ends
  * up either claiming stale data is current or refusing to show data it has.
  */
sealed trait Fresh[+A] {

  /** The value itself, whichever way it was obtained.
    *
    * Named `get` and not `value`, because both cases already have a field of that name and a method of the
    * same name on the type would clash with them.
    */
  def get: A = this match {
    case Fresh.Live(value) => value
    case Fresh.FromSnapshot(value, _, _) => value
  }

  def isLive: Boolean = this match {
    case Fresh.Live(_) => true
    case Fresh.FromSnapshot(_, _, _) => false
  }

  /** The typed reachability failure that caused a snapshot fallback, when known. */
  def cause: Option[TopicError.Unreachable] = this match {
    case Fresh.Live(_) => None
    case from: Fresh.FromSnapshot[?] => from.failure
  }

  /** Whether the reachability failure behind a snapshot fallback is worth retrying, when known. */
  def retryable: Option[Boolean] = cause.map(_.retryable)
}

object Fresh {
  given [A, B] => CanEqual[A, B] => CanEqual[Fresh[A], Fresh[B]] = CanEqual.derived

  final case class Live[+A](value: A) extends Fresh[A]

  final class FromSnapshot[+A](val value: A, val scrapedAt: Instant, val reason: String)(
      val failure: Option[TopicError.Unreachable] = None
  ) extends Fresh[A]
      with Product
      with Serializable {

    def _1: A = value
    def _2: Instant = scrapedAt
    def _3: String = reason

    override def productPrefix: String = "FromSnapshot"
    override def productArity: Int = 3
    override def productElement(n: Int): Any = (value, scrapedAt, reason).productElement(n)
    override def productElementName(n: Int): String = Vector("value", "scrapedAt", "reason")(n)
    override def canEqual(that: Any): Boolean = that.isInstanceOf[FromSnapshot[?]]

    /** Explicit single-parameter-list `copy` so default arguments preserve `failure` instead of resetting it
      * to `None` as a two-parameter-list case class's synthesized `copy` would.
      */
    def copy[B >: A](
        value: B = this.value,
        scrapedAt: Instant = this.scrapedAt,
        reason: String = this.reason,
        failure: Option[TopicError.Unreachable] = this.failure
    ): FromSnapshot[B] =
      new FromSnapshot(value, scrapedAt, reason)(failure)

    override def equals(other: Any): Boolean = other.asMatchable match {
      case that: FromSnapshot[?] =>
        value == that.value &&
        scrapedAt == that.scrapedAt &&
        reason == that.reason &&
        failure == that.failure
      case _ => false
    }

    override def hashCode(): Int = {
      val h1 = MurmurHash3.mix(MurmurHash3.productSeed, value.##)
      val h2 = MurmurHash3.mix(h1, scrapedAt.##)
      val h3 = MurmurHash3.mix(h2, reason.##)
      val h4 = MurmurHash3.mixLast(h3, failure.##)
      MurmurHash3.finalizeHash(h4, 4)
    }

    override def toString: String =
      s"FromSnapshot($value,$scrapedAt,$reason,$failure)"
  }

  object FromSnapshot {

    /** Preserves 3-arg callers when only a rendered reason string is available. */
    def apply[A](value: A, scrapedAt: Instant, reason: String): FromSnapshot[A] =
      new FromSnapshot(value, scrapedAt, reason)(None)

    /** Constructs a snapshot fallback with an explicit typed failure option. */
    def apply[A](value: A, scrapedAt: Instant, reason: String)(
        failure: Option[TopicError.Unreachable]
    ): FromSnapshot[A] =
      new FromSnapshot(value, scrapedAt, reason)(failure)

    /** Constructs a snapshot fallback carrying the typed reachability failure that caused it. */
    def of[A](value: A, scrapedAt: Instant, failure: TopicError.Unreachable): FromSnapshot[A] =
      new FromSnapshot(value, scrapedAt, failure.message)(Some(failure))

    def unapply[A](snapshot: FromSnapshot[A]): FromSnapshot[A] = snapshot
  }
}

trait TopicDetailUseCase[F[_]] {

  /** One topic's detail.
    *
    * Read **live** rather than from the snapshot, and this is the one place in M2 where a request costs an
    * admin call. A list is a thousand rows a user scans; a detail page is one topic a user is looking at
    * because something is wrong with it, and showing them a minute-old partition assignment during an
    * incident is the wrong trade. The cost is bounded by the number of humans looking at topic pages, not by
    * the number of topics.
    *
    * When the live read fails, the snapshot's row is the fallback, marked with the snapshot's own `scrapedAt`
    * and the reason the live read failed. A red page when KUI has a perfectly good answer thirty seconds old
    * is the behaviour ADR-032's stale rule exists to prevent.
    */
  def detail(cluster: ClusterId, topic: TopicName): F[Either[TopicError, Fresh[TopicDetail]]]
}

object TopicDetailUseCase {

  def make[F[_]: Concurrent](
      admin: TopicAdmin[F],
      snapshots: TopicSnapshots[F]
  ): TopicDetailUseCase[F] =
    new TopicDetailUseCase[F] {

      def detail(cluster: ClusterId, topic: TopicName): F[Either[TopicError, Fresh[TopicDetail]]] =
        admin.detail(cluster, topic).flatMap {
          case Right(live) => Fresh.Live(live).asRight[TopicError].pure[F].widen
          // Only reachability failures may fall back to the cached snapshot. Definitive answers — an absent
          // topic or cluster, an authorization refusal, or a domain refusal — must never be overruled by
          // cached data: a deleted topic would be resurrected, and an ACL revocation would either serve
          // stale data as 200 or turn 403 Forbidden into 404 NotFound for an incomplete topic.
          case Left(failure: TopicError.Unreachable) => fallback(cluster, topic, failure)
          case Left(
                definitive @ (
                  _: TopicError.NotFound | _: TopicError.ClusterNotFound | _: TopicError.Forbidden |
                  _: TopicError.AlreadyExists | _: TopicError.Rejected
                )
              ) =>
            definitive.asLeft[Fresh[TopicDetail]].pure[F].widen
        }

      /** The snapshot's row for this topic, if there is a snapshot and it knows the topic. */
      private def fallback(
          cluster: ClusterId,
          topic: TopicName,
          failure: TopicError.Unreachable
      ): F[Either[TopicError, Fresh[TopicDetail]]] =
        snapshots.of(cluster).flatMap {
          case None => failure.asLeft[Fresh[TopicDetail]].pure[F].widen
          case Some(cell) =>
            cell.get.map { snapshot =>
              (snapshot.value, snapshot.scrapedAt) match {
                case (Some(taken), Some(at)) =>
                  rowOf(taken, topic) match {
                    case Some(row) => Right(Fresh.FromSnapshot.of(detailOf(row), at, failure))
                    // The snapshot saw this topic during listTopics but could not describe it, so it has no
                    // row to fall back to. Mapping it to NotFound would be a false 404; surface the live
                    // reachability failure instead.
                    case None if taken.incomplete.contains(topic) => Left(failure)
                    // The snapshot is real and neither lists nor holds this topic. That is a 404 and not the
                    // live read's failure: KUI has evidence the topic is absent.
                    case None => Left(TopicError.NotFound(topic))
                  }
                case _ => Left(failure)
              }
            }
        }

      private def rowOf(snapshot: TopicSnapshot, topic: TopicName): Option[TopicSummary] = snapshot.get(topic)

      /** A detail page built from a list row.
        *
        * The partitions are genuinely unknown — the list snapshot holds counts, not partition assignments,
        * because ten thousand topics of fifty partitions each is half a million objects held to render six
        * columns. So the fallback page carries the summary and an empty partition table, and the screen shows
        * its stale badge over exactly what KUI knows rather than inventing rows.
        */
      private def detailOf(row: TopicSummary): TopicDetail =
        TopicDetail(
          summary = row,
          partitions = Nil,
          // The scrape reads `cleanup.policy` in the same batch that builds the row, so the fallback page
          // can show the header's tag. It is the row's own value and not a second read: a fallback that
          // blanked a field the snapshot holds would tell an operator KUI does not know something it does.
          cleanupPolicy = row.cleanupPolicy,
          segmentCount = None
        )
    }

  /** Whether a snapshot has anything worth falling back to.
    *
    * Pure and exposed so that the rule is asserted directly rather than through four effectful scenarios: a
    * fallback needs a value *and* the instant it was taken, and a snapshot that is still initialising has
    * neither.
    */
  def hasFallback[A](snapshot: kui.cache.Snapshot[A]): Boolean =
    snapshot.value.isDefined && snapshot.scrapedAt.isDefined
}
