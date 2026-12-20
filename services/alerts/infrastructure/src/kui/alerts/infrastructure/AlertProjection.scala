package kui.alerts.infrastructure

import java.time.Instant

import scala.annotation.tailrec
import scala.concurrent.duration.FiniteDuration

import kui.alerts.application.AlertFeed
import kui.alerts.domain.*
import kui.kernel.error.{ApplicationError, FieldError, KuiError}

/** Shared per-cluster alert projection state and transition rules used by both [[InMemoryAlertStore]] and
  * [[DurableAlertStore]].
  *
  * Centralizing feed assembly, acknowledgement, evaluation folding, timestamp monotonicity, open-event
  * coalescing, retention/size bounding, and actor/state caps guarantees both store adapters enforce identical
  * invariants.
  */
final private[infrastructure] case class AlertProjection(
    events: Vector[AlertEvent],
    ruleState: AlertRuleState,
    evaluatedAt: Option[Instant],
    reports: List[RuleReport]
) {

  /** Counts currently open events without sorting or grouping. */
  def openCount: Int = events.count(_.isOpen)

  /** Assembles an [[AlertFeed]] from this projection and a principal's effective read watermark. */
  def toFeed(limit: Int, effectiveMarker: Option[Instant]): AlertFeed = {
    val pageLimit = limit.max(0)
    val source = if pageLimit == 0 then events else events.sorted
    val openByRule = scala.collection.mutable.HashMap.empty[AlertRule, Int]

    @tailrec
    def summarize(index: Int, open: Int, unread: Int): (Int, Int) =
      if index >= source.size then (open, unread)
      else {
        val event = source(index)
        val nextOpen =
          if event.isOpen then {
            val rule = event.key.rule
            openByRule.update(rule, openByRule.getOrElse(rule, 0) + 1)
            open + 1
          } else open
        val nextUnread =
          if effectiveMarker.forall(event.openedAt.isAfter) then unread + 1 else unread
        summarize(index + 1, nextOpen, nextUnread)
      }

    val counts = summarize(0, 0, 0)
    AlertFeed(
      events = if pageLimit == 0 then Nil else source.take(pageLimit).toList,
      total = source.size,
      openCount = counts._1,
      // Counted over the whole store rather than over the page, for the reason `openCount` is: a rule's
      // own row saying `2 open` must not change when a caller asks for fewer rows.
      openByRule = openByRule.toMap,
      unreadCount = counts._2,
      lastReadAt = effectiveMarker,
      evaluatedAt = evaluatedAt,
      reports = reports
    )
  }

  /** Marks an open event as acknowledged, validating and bounding the actor name to
    * [[AlertProjection.MaxActorLength]] before mutating projection state.
    *
    * Clamps the persisted resolution timestamp to at least `target.openedAt` so replica wall-clock skew can
    * never persist a record with `resolution.at < openedAt` (which [[DurableAlertStore]]'s fail-closed
    * decoder rejects with `KUI-STORE-ENVELOPE`).
    */
  def acknowledge(
      event: AlertEventId,
      at: Instant,
      by: String
  ): Either[KuiError, (AlertProjection, AlertEvent)] = {
    val boundedActor = by.take(AlertProjection.MaxActorLength)
    AlertResolution
      .from(at, AlertResolutionKind.Acknowledged, Some(boundedActor))
      .left
      .map(reason => ApplicationError.Invalid(reason, List(FieldError.of("by", reason))))
      .flatMap { resolution =>
        events.indexWhere(_.id == event) match {
          case -1 => Left(InMemoryAlertStore.notOpen(event))
          case index if !events(index).isOpen => Left(InMemoryAlertStore.alreadyClosed(event))
          case index =>
            val target = events(index)
            val effectiveAt = if at.isBefore(target.openedAt) then target.openedAt else at
            val closed = target.copy(resolution = Some(resolution.copy(at = effectiveAt)))
            Right((copy(events = events.updated(index, closed)), closed))
        }
      }
  }

  /** Applies an evaluation pass if `at` is strictly newer than [[evaluatedAt]].
    *
    * Returns `None` for stale or duplicate-timestamp evaluations so a delayed pass cannot move the
    * projection's clock or an event's `lastSeenAt` backwards.
    */
  def applyEvaluation(
      evaluation: Evaluation,
      at: Instant,
      retention: FiniteDuration
  ): Option[AlertProjection] =
    if evaluatedAt.exists(current => !current.isBefore(at)) then None
    else {
      val resolved = evaluation.resolved.toSet
      val refreshed = evaluation.refreshed.map(event => event.id -> event).toMap
      val updated = events.map { event =>
        if !event.isOpen then event
        else if resolved.contains(event.id) then event.cleared(at)
        else
          refreshed
            .get(event.id)
            .fold(event)(latest =>
              event.copy(
                severity = latest.severity,
                title = AlertProjection.boundTitle(latest.title, event.key.rule),
                detail = AlertProjection.boundDetail(latest.detail),
                lastSeenAt = at
              )
            )
      }
      // Concurrent evaluations can both decide that one condition is new before either write becomes visible.
      // Their opening instants (and therefore ids) differ, so id-only deduplication would leave two open
      // rows. Keep the earliest event identity and the latest observation for each still-open condition.
      val opened = evaluation.opened.map(AlertProjection.boundEvent)
      val byId =
        AlertProjection.coalesceOpenEvents(updated ++ opened).map(event => event.id -> event).toMap

      Some(
        AlertProjection(
          events = AlertProjection.bounded(byId.values.toVector, at, retention),
          ruleState = AlertProjection.boundRuleState(evaluation.state),
          evaluatedAt = Some(at),
          reports = evaluation.reports.distinctBy(_.rule).take(AlertRule.All.size)
        )
      )
    }
}

private[infrastructure] object AlertProjection {

  val MaxEventsPerCluster: Int = 500
  val MaxRebalancingGroups: Int = 2000
  val MaxSubjectLength: Int = AlertKey.MaxSubjectLength
  val MaxTitleLength: Int = 1024
  val MaxDetailLength: Int = 4096
  val MaxActorLength: Int = 512

  val empty: AlertProjection = AlertProjection(Vector.empty, AlertRuleState.empty, None, Nil)

  private[infrastructure] def boundSubject(subject: String): String =
    AlertKey.boundSubject(subject)

  private[infrastructure] def boundTitle(title: String, rule: AlertRule): String =
    if title.isEmpty then rule.wire else title.take(MaxTitleLength)

  private[infrastructure] def boundDetail(detail: String): String =
    detail.take(MaxDetailLength)

  private[infrastructure] def boundEvent(event: AlertEvent): AlertEvent = {
    val boundedSubject = boundSubject(event.key.subject)
    val boundedKey =
      if boundedSubject == event.key.subject then event.key
      else event.key.copy(subject = boundedSubject)
    val boundedId =
      if boundedKey == event.key then event.id
      else AlertEventId.of(boundedKey, event.openedAt)
    event.copy(
      id = boundedId,
      key = boundedKey,
      title = boundTitle(event.title, boundedKey.rule),
      detail = boundDetail(event.detail)
    )
  }

  /** Retention first, then the ceiling.
    *
    * An event is kept for `retention` **after it opened**, resolved or not, which is the window
    * `AlertsConfig.retention` documents. Not after it resolved: an incident review reads a week of events,
    * and a store that kept a resolved one for a further seven days would be answering a different question
    * from the one the operator configured.
    */
  private def bounded(
      events: Vector[AlertEvent],
      at: Instant,
      retention: FiniteDuration
  ): Vector[AlertEvent] = {
    val cutoff = at.minusMillis(retention.toMillis)
    events.filterNot(_.openedAt.isBefore(cutoff)).sorted.take(MaxEventsPerCluster)
  }

  private def boundRuleState(state: AlertRuleState): AlertRuleState =
    AlertRuleState(state.rebalancingSince.toList.sortBy(_._1).take(MaxRebalancingGroups).toMap)

  private def coalesceOpenEvents(events: Vector[AlertEvent]): Vector[AlertEvent] = {
    val partitioned = events.partition(_.isOpen)
    val open = partitioned._1
    val closed = partitioned._2
    val onePerCondition = open.groupBy(_.key).valuesIterator.map { duplicates =>
      val earliest = duplicates.reduceLeft { (left, right) =>
        if left.openedAt.isBefore(right.openedAt) ||
          (left.openedAt == right.openedAt && left.id.value <= right.id.value)
        then left
        else right
      }
      val latest = duplicates.reduceLeft { (left, right) =>
        if left.lastSeenAt.isAfter(right.lastSeenAt) then left else right
      }
      earliest.copy(
        lastSeenAt = latest.lastSeenAt,
        severity = latest.severity,
        title = latest.title,
        detail = latest.detail
      )
    }

    closed ++ onePerCondition
  }
}
