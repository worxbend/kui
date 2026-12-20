package kui.alerts.infrastructure

import java.time.Instant

import scala.concurrent.duration.FiniteDuration

import cats.data.EitherT
import cats.effect.Async
import cats.syntax.all.*
import cats.{Functor, Monad}
import fs2.Stream
import io.circe.syntax.*
import io.circe.{Codec, Decoder, DecodingFailure, Encoder, HCursor, Json}
import org.typelevel.log4cats.StructuredLogger

import kui.alerts.application.{AlertFeed, AlertStore}
import kui.alerts.domain.*
import kui.config.store.*
import kui.kernel.error.{ErrorCode, KuiError}
import kui.kernel.{ClusterId, GroupId}
import kui.security.Principal

/** Durable alert history backed by the deployment's compacted `__kui_config` topic.
  *
  * One record per cluster keeps the event projection, rule state and last evaluation together, so a replica
  * can never observe an event list from one pass with rule state from another. Per-principal read watermarks
  * share [[UserStateStore]] records with appearance settings; its field-preserving optimistic update keeps a
  * theme click and a bell click from overwriting one another.
  *
  * The projection is bounded both when it is written and when untrusted metadata is decoded. A malformed or
  * oversized record fails closed with `KUI-STORE-ENVELOPE`; it is never treated as an empty feed, because
  * doing that would reopen continuing conditions and relight every reader's bell.
  */
final class DurableAlertStore[F[_]: Async] private (
    store: ConfigStore[F],
    retention: FiniteDuration,
    logger: StructuredLogger[F]
) extends AlertStore[F] {

  import DurableAlertStore.*
  import DurableAlertStore.given

  private val users = UserStateStore[F](store)

  def feed(
      cluster: ClusterId,
      principal: Principal,
      limit: Int,
      markRead: Option[Instant]
  ): F[AlertFeed] =
    readFeed(cluster, principal, limit, markRead).flatMap(lift)

  /** The feed with every durable failure \u2014 a malformed record, a read-marker version conflict, an
    * unavailable metadata topic \u2014 left as the named [[KuiError]] it is, rather than raised.
    */
  override def feedResult(
      cluster: ClusterId,
      principal: Principal,
      limit: Int,
      markRead: Option[Instant]
  )(using functor: Functor[F]): F[Either[KuiError, AlertFeed]] = {
    val _ = functor
    readFeed(cluster, principal, limit, markRead).flatTap {
      case Left(error) =>
        safeLog(logger.error(s"${error.code.wire}: durable alert feed read failed: ${error.message}"))
      case Right(_) => Async[F].unit
    }
  }

  override def openCountResult(
      cluster: ClusterId
  )(using functor: Functor[F]): F[Either[KuiError, Int]] = {
    val _ = functor
    read(cluster).map(_.map(_.openCount)).flatTap {
      case Left(error) =>
        safeLog(logger.error(s"${error.code.wire}: durable alert open-count read failed: ${error.message}"))
      case Right(_) => Async[F].unit
    }
  }

  private def readFeed(
      cluster: ClusterId,
      principal: Principal,
      limit: Int,
      markRead: Option[Instant]
  ): F[Either[KuiError, AlertFeed]] =
    (for {
      held <- EitherT(read(cluster))
      user <- EitherT(users.get(cluster, principal))
      effectiveMarker <- markRead match {
        case None => EitherT.rightT[F, KuiError](user.alertsReadAt)
        case Some(at) => EitherT(users.markAlertsRead(cluster, principal, at)).map(Option(_))
      }
    } yield held.toFeed(limit, effectiveMarker)).value

  def acknowledge(
      cluster: ClusterId,
      event: AlertEventId,
      at: Instant,
      by: String
  ): F[Either[KuiError, AlertEvent]] = {
    def attempt(remaining: Int): F[Either[KuiError, AlertEvent]] =
      readVersioned(cluster).flatMap {
        case Left(error) => error.asLeft[AlertEvent].pure[F]
        case Right((version, held)) =>
          held.acknowledge(event, at, by) match {
            case Left(error) => error.asLeft[AlertEvent].pure[F]
            case Right((next, closed)) =>
              put(cluster, next, version).flatMap {
                case Right(_) => closed.asRight[KuiError].pure[F]
                case Left(error) if error.code == ErrorCode.ConfigVersionConflict && remaining > 1 =>
                  attempt(remaining - 1)
                case Left(error) => error.asLeft[AlertEvent].pure[F]
              }
          }
      }

    attempt(MaxWriteAttempts)
  }

  def record(cluster: ClusterId, evaluation: Evaluation, at: Instant): F[Unit] = {
    def attempt(remaining: Int): F[Either[KuiError, Unit]] =
      readVersioned(cluster).flatMap {
        case Left(error) => error.asLeft[Unit].pure[F]
        case Right((version, held)) =>
          held.applyEvaluation(evaluation, at, retention) match {
            case None => ().asRight[KuiError].pure[F]
            case Some(next) =>
              put(cluster, next, version).flatMap {
                case Right(_) => ().asRight[KuiError].pure[F]
                case Left(error) if error.code == ErrorCode.ConfigVersionConflict && remaining > 1 =>
                  attempt(remaining - 1)
                case Left(error) => error.asLeft[Unit].pure[F]
              }
          }
      }

    attempt(MaxWriteAttempts).flatMap(lift)
  }

  def ruleState(cluster: ClusterId): F[AlertRuleState] =
    read(cluster).flatMap(lift).map(_.ruleState)

  override def evaluationSnapshot(cluster: ClusterId)(using
      monad: Monad[F]
  ): F[(List[AlertEvent], AlertRuleState)] = {
    val _ = monad
    read(cluster).flatMap(lift).map(held => (held.events.toList, held.ruleState))
  }

  /** Store changes include this process's own read-back and writes from every other replica. */
  def changes: Stream[F, ClusterId] =
    store.changes.flatMap {
      case change @ (StoreChange.Upserted(_) | StoreChange.Deleted(_, _, _)) =>
        Stream.fromOption[F](change.keyOption.flatMap(clusterFrom))
      case StoreChange.Desynchronized(missed) =>
        Stream.eval(
          safeLog(logger.warn(s"alert metadata subscriber lost $missed changes; reloading alert clusters"))
        ) >> Stream.evalSeq(
          store
            .list(StoreSection.Alerts)
            .map(_.flatMap(record => clusterFrom(record.key)))
        )
    }

  private def read(cluster: ClusterId): F[Either[KuiError, AlertProjection]] =
    readVersioned(cluster).map(_.map(_._2))

  private def readVersioned(
      cluster: ClusterId
  ): F[Either[KuiError, (Option[Long], AlertProjection)]] = {
    val key = keyOf(cluster)
    store.get(key).map {
      case None => Right(None -> AlertProjection.empty)
      case Some(record) =>
        Decoder[AlertProjection]
          .decodeJson(record.payload)
          .left
          .map(failure => malformed(key, failure.message))
          .map(projection => Some(record.version) -> projection)
    }
  }

  private def put(
      cluster: ClusterId,
      projection: AlertProjection,
      version: Option[Long]
  ): F[Either[KuiError, StoreRecord]] =
    store.put(keyOf(cluster), projection.asJson, version, s"kui-alerts/${cluster.value}")

  private def safeLog(log: => F[Unit]): F[Unit] =
    Async[F].defer(log).handleError(_ => ())

  private def lift[A](result: Either[KuiError, A]): F[A] =
    result match {
      case Right(value) => value.pure[F]
      case Left(error) =>
        safeLog(
          logger.error(s"${error.code.wire}: durable alert metadata operation failed: ${error.message}")
        ) *> Async[F].raiseError[A](DurableAlertStoreFailure(error))
    }
}

object DurableAlertStore {
  val CurrentFormatVersion: Int = 1
  val MaxWriteAttempts: Int = 4
  val MaxRebalancingGroups: Int = AlertProjection.MaxRebalancingGroups

  private val MaxSubjectLength = AlertProjection.MaxSubjectLength
  private val MaxTitleLength = AlertProjection.MaxTitleLength
  private val MaxDetailLength = AlertProjection.MaxDetailLength
  private val MaxActorLength = AlertProjection.MaxActorLength
  private val MaxErrorMessageLength = 2048

  def apply[F[_]: Async](
      store: ConfigStore[F],
      retention: FiniteDuration,
      logger: StructuredLogger[F]
  ): DurableAlertStore[F] = new DurableAlertStore(store, retention, logger)

  given Codec[AlertEvent] = Codec.from(
    Decoder.instance { cursor =>
      for {
        rawId <- boundedString(cursor, "id", AlertEventId.MaxLength, allowEmpty = false)
        id <- AlertEventId
          .from(rawId)
          .toRight(DecodingFailure("id is not a valid alert event id", cursor.history))
        rule <- enumValue(cursor, "rule", AlertRule.fromWire, "alert rule")
        subject <- boundedString(cursor, "subject", MaxSubjectLength, allowEmpty = true)
        severity <- enumValue(cursor, "severity", AlertSeverity.fromWire, "alert severity")
        openedAt <- cursor.get[Instant]("openedAt")
        lastSeenAt <- cursor.get[Instant]("lastSeenAt")
        title <- boundedString(cursor, "title", MaxTitleLength, allowEmpty = false)
        detail <- boundedString(cursor, "detail", MaxDetailLength, allowEmpty = true)
        resolution <- cursor.get[Option[AlertResolution]]("resolution")(using
          Decoder.decodeOption(using alertResolutionCodec)
        )
        key = AlertKey(rule, subject)
        _ <- ensure(
          id == AlertEventId.of(key, openedAt),
          cursor,
          "id does not match the event key and openedAt"
        )
        _ <- ensure(!lastSeenAt.isBefore(openedAt), cursor, "lastSeenAt is before openedAt")
        _ <- ensure(
          resolution.forall(r => !r.at.isBefore(openedAt)),
          cursor,
          "resolution.at is before openedAt"
        )
      } yield AlertEvent(id, key, severity, openedAt, lastSeenAt, title, detail, resolution)
    },
    Encoder.instance { (event: AlertEvent) =>
      val bounded = AlertProjection.boundEvent(event)
      Json.obj(
        "id" -> Json.fromString(bounded.id.value),
        "rule" -> Json.fromString(bounded.key.rule.wire),
        "subject" -> Json.fromString(bounded.key.subject),
        "severity" -> Json.fromString(bounded.severity.wire),
        "openedAt" -> bounded.openedAt.asJson,
        "lastSeenAt" -> bounded.lastSeenAt.asJson,
        "title" -> Json.fromString(bounded.title),
        "detail" -> Json.fromString(bounded.detail),
        "resolution" -> Encoder.encodeOption(using alertResolutionCodec).apply(bounded.resolution)
      )
    }
  )

  given alertResolutionCodec: Codec[AlertResolution] = Codec.from(
    Decoder.instance { cursor =>
      for {
        at <- cursor.get[Instant]("at")
        kind <- enumValue(cursor, "kind", AlertResolutionKind.fromWire, "resolution kind")
        by <- cursor.get[Option[String]]("by")
        _ <- ensure(by.forall(_.length <= MaxActorLength), cursor, s"by exceeds $MaxActorLength characters")
        // A cleared row naming an actor, or an acknowledged one naming nobody, is a record no writer of
        // this format produces; it fails closed like every other incoherent field.
        resolution <- AlertResolution.from(at, kind, by).left.map(DecodingFailure(_, cursor.history))
      } yield resolution
    },
    Encoder.instance(resolution =>
      Json.obj(
        "at" -> resolution.at.asJson,
        "kind" -> Json.fromString(resolution.kind.wire),
        "by" -> resolution.by.asJson
      )
    )
  )

  given Codec[AlertRuleState] = Codec.from(
    Decoder.instance { cursor =>
      cursor.get[Map[String, Instant]]("rebalancingSince").flatMap { raw =>
        for {
          _ <- ensure(
            raw.size <= MaxRebalancingGroups,
            cursor,
            s"rebalancingSince contains ${raw.size} entries; maximum is $MaxRebalancingGroups"
          )
          entries <- raw.toList.traverse { (name, at) =>
            GroupId
              .from(name)
              .left
              .map(_ => DecodingFailure("rebalancingSince contains an invalid group id", cursor.history))
              .map(_ -> at)
          }
        } yield AlertRuleState(entries.toMap)
      }
    },
    Encoder.instance(state =>
      Json.obj(
        "rebalancingSince" -> state.rebalancingSince.map((group, at) => group.value -> at).asJson
      )
    )
  )

  given Codec[RuleReport] = Codec.from(
    Decoder.instance { cursor =>
      for {
        rule <- enumValue(cursor, "rule", AlertRule.fromWire, "alert rule")
        outcome <- cursor.get[RuleOutcome]("outcome")(using ruleOutcomeCodec)
      } yield RuleReport(rule, outcome)
    },
    Encoder.instance(report =>
      Json.obj(
        "rule" -> Json.fromString(report.rule.wire),
        "outcome" -> ruleOutcomeCodec(report.outcome)
      )
    )
  )

  given ruleOutcomeCodec: Codec[RuleOutcome] = Codec.from(
    Decoder.instance { cursor =>
      cursor.get[String]("kind").flatMap {
        case "evaluated" =>
          cursor.get[Int]("unmeasuredSubjects").flatMap { count =>
            ensure(count >= 0, cursor, "unmeasuredSubjects must be non-negative")
              .as(RuleOutcome.Evaluated(count))
          }
        case "not-evaluated" =>
          for {
            rawCode <- cursor.get[String]("code")
            code <- ErrorCode
              .fromWire(rawCode)
              .toRight(DecodingFailure(s"unknown error code '$rawCode'", cursor.history))
            message <- boundedString(cursor, "message", MaxErrorMessageLength, allowEmpty = false)
          } yield RuleOutcome.NotEvaluated(KuiError.remote(code, message))
        case other => Left(DecodingFailure(s"unknown rule outcome '$other'", cursor.history))
      }
    },
    Encoder.instance {
      case RuleOutcome.Evaluated(count) =>
        Json.obj(
          "kind" -> Json.fromString("evaluated"),
          "unmeasuredSubjects" -> Json.fromInt(count)
        )
      case RuleOutcome.NotEvaluated(error) =>
        val message =
          (if error.message.isEmpty then error.code.wire else error.message).take(MaxErrorMessageLength)
        Json.obj(
          "kind" -> Json.fromString("not-evaluated"),
          "code" -> Json.fromString(error.code.wire),
          "message" -> Json.fromString(message)
        )
    }
  )

  private given alertProjectionCodec: Codec[AlertProjection] = Codec.from(
    Decoder.instance { cursor =>
      for {
        version <- cursor.get[Int]("formatVersion")
        _ <- ensure(
          version == CurrentFormatVersion,
          cursor,
          s"unsupported alert formatVersion $version (expected $CurrentFormatVersion)"
        )
        events <- cursor.get[Vector[AlertEvent]]("events")
        _ <- ensure(
          events.size <= InMemoryAlertStore.MaxEventsPerCluster,
          cursor,
          s"events contains ${events.size} entries; maximum is ${InMemoryAlertStore.MaxEventsPerCluster}"
        )
        _ <- ensure(
          events.map(_.id).toSet.size == events.size,
          cursor,
          "events contains duplicate alert event ids"
        )
        openEvents = events.filter(_.isOpen)
        _ <- ensure(
          openEvents.map(_.key).toSet.size == openEvents.size,
          cursor,
          "events contains multiple open alerts for the same key"
        )
        state <- cursor.get[AlertRuleState]("ruleState")
        evaluatedAt <- cursor.get[Option[Instant]]("evaluatedAt")
        reports <- cursor.get[List[RuleReport]]("reports")
        _ <- ensure(
          reports.size <= AlertRule.All.size,
          cursor,
          s"reports contains ${reports.size} entries; maximum is ${AlertRule.All.size}"
        )
        _ <- ensure(
          reports.map(_.rule).toSet.size == reports.size,
          cursor,
          "reports contains duplicate alert rules"
        )
      } yield AlertProjection(events, state, evaluatedAt, reports)
    },
    Encoder.instance { projection =>
      Json.obj(
        "formatVersion" -> Json.fromInt(CurrentFormatVersion),
        "events" -> projection.events.asJson,
        "ruleState" -> projection.ruleState.asJson,
        "evaluatedAt" -> projection.evaluatedAt.asJson,
        "reports" -> projection.reports.asJson
      )
    }
  )

  private def keyOf(cluster: ClusterId): StoreKey = StoreKey(StoreSection.Alerts, cluster.value)

  private def clusterFrom(key: StoreKey): Option[ClusterId] =
    Option.when(key.section == StoreSection.Alerts)(key.id).flatMap(ClusterId.from(_).toOption)

  private def malformed(key: StoreKey, why: String): KuiError =
    StoreError.toKuiError(StoreError.MalformedRecord(key.render, s"alert payload: $why"))

  private def boundedString(
      cursor: HCursor,
      field: String,
      maximum: Int,
      allowEmpty: Boolean
  ): Decoder.Result[String] =
    cursor.get[String](field).flatMap { value =>
      ensure(
        value.length <= maximum && (allowEmpty || value.nonEmpty),
        cursor,
        s"$field must be ${if allowEmpty then "at most" else "between 1 and"} $maximum characters"
      ).as(value)
    }

  private def enumValue[A](
      cursor: HCursor,
      field: String,
      decode: String => Option[A],
      label: String
  ): Decoder.Result[A] =
    cursor
      .get[String](field)
      .flatMap(raw => decode(raw).toRight(DecodingFailure(s"$field is not a known $label", cursor.history)))

  private def ensure(condition: Boolean, cursor: HCursor, message: String): Decoder.Result[Unit] =
    Either.cond(condition, (), DecodingFailure(message, cursor.history))
}

/** Preserves the named KUI error for logs while crossing an `F[A]` port whose shape predates durability. */
final private class DurableAlertStoreFailure(val error: KuiError) extends RuntimeException(error.message)
