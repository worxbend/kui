package kui.consumer.infrastructure

import java.time.Instant

import scala.util.Try

import cats.data.EitherT
import cats.effect.kernel.Async
import cats.effect.kernel.implicits.parallelForGenSpawn
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.consumer.domain.*
import kui.kafka.admin.{
  CommittedOffset,
  GroupAdmin,
  GroupDescription,
  GroupListing,
  GroupMember as KafkaGroupMember,
  OffsetLookup
}
import kui.kafka.{BatchResult, SkipReason}
import kui.kernel.cluster.ClusterConnection
import kui.kernel.error.{ApplicationError, ErrorCode, FieldError, InfrastructureError, KuiError}
import kui.kernel.group.GroupState
import kui.kernel.{GroupId, Offset, TopicPartition}

/** The consumer domain's port, over `libs/kafka`'s `GroupAdmin` and `OffsetLookup`.
  *
  * This is where the two vocabularies meet, and it is the only place they do: above it nothing knows what an
  * `AdminClient` is, and below it nothing knows what a `ConsumerGroup` is.
  *
  * The composition rule that matters is DEVPLAN §10 D7: a group's committed offsets and the end offsets its
  * lag is computed against come from **one pass**. Fetching them from two would produce a lag between a
  * commit read at one moment and a log end read at another — a number describing a cluster that never
  * existed, and one that looks perfectly plausible.
  */
object KafkaGroupAdminPort {

  def make[F[_]: Async](
      admin: GroupAdmin[F],
      offsets: OffsetLookup[F],
      connection: ClusterConnection,
      logger: StructuredLogger[F]
  ): GroupAdminPort[F] = new Impl[F](admin, offsets, connection, logger)

  private enum MissingResource(val what: String, val code: ErrorCode) {
    case Group extends MissingResource("consumer group", ErrorCode.GroupNotFound)
    case TopicPartition extends MissingResource("topic partition", ErrorCode.TopicNotFound)
  }

  final private case class OffsetSnapshot(
      endOffsetsKnown: Boolean,
      endOffsets: Map[TopicPartition, Offset],
      beginOffsets: Map[TopicPartition, Offset],
      skipped: Map[TopicPartition, SkipReason],
      observedAt: Instant
  )

  final private class Impl[F[_]: Async](
      admin: GroupAdmin[F],
      offsets: OffsetLookup[F],
      connection: ClusterConnection,
      logger: StructuredLogger[F]
  ) extends GroupAdminPort[F] {

    private val context: Map[String, String] =
      Map("component" -> GroupAdmin.Component, "cluster.id" -> connection.id.value)

    private def safeLog(write: => F[Unit]): F[Unit] =
      Async[F].defer(write).handleError(_ => ())

    def list(states: Set[GroupState]): F[Either[KuiError, GroupListingPage]] =
      admin
        .listGroups(connection, states)
        .map(_.map { listed =>
          GroupListingPage(
            groups = listed.groups.map(summaryOf),
            incompleteCoordinators = listed.coordinatorFailures.size
          )
        })

    /** Existence by listing.
      *
      * Never by describing: `GroupAdmin.describeGroups` normalises an unknown group into a fabricated dead
      * one, so a describe cannot tell "not there" from "there and finished". This is the check every offset
      * operation makes first.
      *
      * Absence is only authoritative when every coordinator answered; if the group was not found and one or
      * more coordinators failed, return a retryable failure instead of falsely claiming `GroupNotFound`.
      */
    def exists(id: GroupId): F[Either[KuiError, Boolean]] =
      admin
        .listGroups(connection, Set.empty)
        .map(_.flatMap { listed =>
          if listed.groups.exists(_.groupId == id) then true.asRight[KuiError]
          else
            listed.coordinatorFailures match {
              case Nil => false.asRight[KuiError]
              case single :: Nil => skipToError(single, MissingResource.Group).asLeft[Boolean]
              case failures =>
                InfrastructureError
                  .Unreachable(
                    "kafka",
                    s"${failures.size} group coordinators did not answer while checking whether " +
                      s"consumer group '${id.value}' exists"
                  )
                  .asLeft[Boolean]
            }
        })

    /** Describe, then commits, then log ends — one pass, in that order, because each needs the one before it.
      *
      * Only the describe is required. Without commits every partition is `NoCommit`-shaped and the
      * completeness record says the offsets are unknown; without log ends the lag is `None` everywhere and it
      * says that instead. Neither degradation is an error, because on a cluster where KUI may describe a
      * group but not read its topics, both are the permanent steady state.
      */
    def describe(ids: List[GroupId]): F[Either[KuiError, Map[GroupId, ConsumerGroup]]] =
      (
        admin.describeGroups(connection, ids, includeAuthorizedOperations = false),
        admin.committedOffsets(connection, ids, partitions = None, requireStable = false)
      ).parTupled.flatMap {
        case (Left(error), _) => error.asLeft[Map[GroupId, ConsumerGroup]].pure[F]
        case (Right(described), committed) =>
          ids match {
            case single :: Nil =>
              requireResult(described, single, MissingResource.Group) match {
                case Left(error) => error.asLeft[Map[GroupId, ConsumerGroup]].pure[F]
                case Right(_) => describeBatch(described, committed)
              }
            case _ => describeBatch(described, committed)
          }
      }

    private def describeBatch(
        described: BatchResult[GroupId, GroupDescription],
        committed: Either[KuiError, BatchResult[GroupId, List[CommittedOffset]]]
    ): F[Either[KuiError, Map[GroupId, ConsumerGroup]]] = {
      val commitsByGroup = committed.toOption.map(_.values).getOrElse(Map.empty)
      for {
        _ <- committed.left.toOption.traverse_(error =>
          safeLog(
            logger.debug(context ++ Map("error.code" -> error.code.wire))(
              s"committed offsets are not available: ${error.message}"
            )
          )
        )
        wanted = partitionsOf(described, commitsByGroup)
        endsAndBegins <-
          if wanted.isEmpty then (noEnds, noEnds).pure[F]
          else offsets.offsetBounds(connection, wanted)
        (ends, begins) = endsAndBegins
        _ <- ends.left.toOption.traverse_(error =>
          safeLog(
            logger.debug(context ++ Map("error.code" -> error.code.wire))(
              s"log end offsets are not available: ${error.message}"
            )
          )
        )
        _ <- begins.left.toOption.traverse_(error =>
          safeLog(
            logger.debug(context ++ Map("error.code" -> error.code.wire))(
              s"log beginning offsets are not available: ${error.message}"
            )
          )
        )
        now <- Async[F].realTimeInstant
      } yield {
        val snapshot = OffsetSnapshot(
          endOffsetsKnown = ends.isRight,
          endOffsets = ends.map(_.values).getOrElse(Map.empty),
          beginOffsets = begins.map(_.values).getOrElse(Map.empty),
          skipped = ends.map(_.skipped).getOrElse(Map.empty),
          observedAt = now
        )

        described.values
          .map { (id, description) =>
            id -> groupOf(
              description = description,
              commits = commitsByGroup.getOrElse(id, Nil),
              committedKnown = committed.exists(requireResult(_, id, MissingResource.Group).isRight),
              offsets = snapshot
            )
          }
          .asRight[KuiError]
      }
    }

    /** Everything the planner needs, gathered in one pass (DEVPLAN §10 D7).
      *
      * The leaderless set is read first and carried through, so that the planner can refuse before it plans
      * rather than the write discovering it — a partial reset leaves a group where nobody asked for it.
      */
    def offsetWindow(
        group: GroupId,
        scope: ResetScope,
        at: Option[Instant]
    ): F[Either[KuiError, OffsetWindow]] = {
      val partitions = scope.partitions

      (for {
        atEpochMilli <- EitherT.fromEither[F](
          at.traverse { instant =>
            Try(instant.toEpochMilli).toOption
              .filter(_ >= 0L)
              .toRight(
                ApplicationError.Invalid(
                  s"timestamp must be between ${Instant.EPOCH} and ${Instant.ofEpochMilli(Long.MaxValue)}",
                  List(
                    FieldError.of(
                      "timestamp",
                      s"must be between ${Instant.EPOCH} and ${Instant.ofEpochMilli(Long.MaxValue)}"
                    )
                  )
                ): KuiError
              )
          }
        )
        window <- EitherT(offsets.offsetWindow(connection, partitions, atEpochMilli))
        offline = window.leaderless
        askable = partitions.diff(offline)
        begin <- EitherT.fromEither[F](
          requireResults(window.beginning, askable, MissingResource.TopicPartition)
        )
        end <- EitherT.fromEither[F](
          requireResults(window.end, askable, MissingResource.TopicPartition)
        )
        committed <- EitherT(
          admin
            .committedOffsets(connection, List(group), Some(partitions), requireStable = true)
            .map(_.flatMap(requireResult(_, group, MissingResource.Group)))
        )
        timestamps <- atEpochMilli match {
          case None => EitherT.pure[F, KuiError](Map.empty[TopicPartition, Option[Offset]])
          case Some(_) =>
            EitherT.fromEither[F](
              requireResults(window.atTimestamp, askable, MissingResource.TopicPartition)
            )
        }
      } yield OffsetWindow(
        begin = begin,
        end = end,
        committed = committed
          .map(offset => offset.partition -> offset.offset)
          .toMap,
        atTimestamp = timestamps,
        leaderless = offline
      )).value
    }

    def applyOffsets(group: GroupId, offsets: Map[TopicPartition, Offset]): F[Either[KuiError, Unit]] =
      admin.alterOffsets(connection, group, offsets)

    def deleteOffsets(group: GroupId, partitions: Set[TopicPartition]): F[Either[KuiError, Unit]] =
      admin.deleteOffsets(connection, group, partitions)

    def deleteGroup(id: GroupId): F[Either[KuiError, Unit]] =
      admin.deleteGroups(connection, List(id)).map {
        case Left(error) => error.asLeft[Unit]
        case Right(result) =>
          result.get(id) match {
            case Right(_) => ().asRight[KuiError]
            // A per-group skip in a batch of one is that group's failure, and it is reported as one
            // rather than as an empty success.
            case Left(reason) => skipToError(reason, MissingResource.Group).asLeft[Unit]
          }
      }

    // ---------------------------------------------------------------- mapping

    private val noEnds: Either[KuiError, BatchResult[TopicPartition, Offset]] =
      BatchResult.empty[TopicPartition, Offset].asRight[KuiError]

    private def partitionsOf(
        described: BatchResult[GroupId, GroupDescription],
        commits: Map[GroupId, List[CommittedOffset]]
    ): Set[TopicPartition] = {
      val builder = Set.newBuilder[TopicPartition]
      described.values.valuesIterator.foreach { description =>
        description.members.foreach { member =>
          val _ = builder.addAll(member.assignment.partitions)
        }
      }
      commits.valuesIterator.foreach { offsets =>
        offsets.foreach { offset =>
          val _ = builder.addOne(offset.partition)
        }
      }

      // The union: a partition a member holds but has never committed on still has a row, and a
      // partition with a commit but no member still has its lag. Either one alone loses half a page.
      builder.result()
    }

    private def summaryOf(listing: GroupListing): GroupSummary =
      GroupSummary(
        groupId = listing.groupId,
        state = listing.state,
        protocol = listing.protocol,
        isSimple = listing.isSimple,
        memberCount = 0,
        topicCount = 0,
        partitionCount = 0,
        coordinator = None,
        totalLag = None,
        pace = None,
        // A listing knows the group exists and nothing else. Saying so is what stops a row built
        // from a listing alone from rendering as a group with no members and no lag.
        completeness = GroupCompleteness.Complete.withoutMembers.withoutCommittedOffsets.withoutEndOffsets
      )

    private def groupOf(
        description: GroupDescription,
        commits: List[CommittedOffset],
        committedKnown: Boolean,
        offsets: OffsetSnapshot
    ): ConsumerGroup = {
      val committed = commits.iterator.map(offset => offset.partition -> offset.offset).toMap
      val holder = description.members.iterator
        .flatMap(member => member.assignment.partitions.iterator.map(_ -> member))
        .toMap

      val groupPartitions = committed.keySet ++ holder.keySet
      val groupSkipped =
        if offsets.skipped.isEmpty then Map.empty[TopicPartition, SkipReason]
        else groupPartitions.iterator.flatMap(tp => offsets.skipped.get(tp).map(tp -> _)).toMap

      val subscriptions = groupPartitions
        .groupBy(_.topic)
        .iterator
        .map { (topic, topicPartitions) =>
          val states = topicPartitions.iterator
            .map(partitionStateOf(_, committed, holder, offsets, groupSkipped))
            .toList
            .sortBy(_.partition.value)

          TopicSubscription(topic, states)
        }
        .toList
        .sortBy(_.topic.value)

      val completeness = groupSkipped.foldLeft(
        GroupCompleteness.Complete
          .copy(committedOffsetsKnown = committedKnown, endOffsetsKnown = offsets.endOffsetsKnown)
      ) { case (acc, (partition, reason)) =>
        acc.excluding(partition, reason.message)
      }

      ConsumerGroup(
        groupId = description.groupId,
        state = description.state,
        protocol = description.protocol,
        isSimple = description.isSimple,
        partitionAssignor = description.partitionAssignor,
        members = description.members.map(memberOf),
        coordinator = description.coordinator.map(c => GroupCoordinatorRef(c.id, c.host, c.port)),
        subscriptions = subscriptions,
        completeness = completeness,
        observedAt = offsets.observedAt
      )
    }

    private def partitionStateOf(
        partition: TopicPartition,
        committed: Map[TopicPartition, Offset],
        holder: Map[TopicPartition, KafkaGroupMember],
        offsets: OffsetSnapshot,
        groupSkipped: Map[TopicPartition, SkipReason]
    ): PartitionState = {
      val member = holder.get(partition)
      val committedOffset = committed.get(partition)
      val beginOffset = offsets.beginOffsets.get(partition)
      val endOffset = offsets.endOffsets.get(partition)
      val lag = (groupSkipped.get(partition), offsets.endOffsetsKnown) match {
        case (Some(SkipReason.NoLeader), _) => PartitionLag.noLeader
        case (
              Some(
                SkipReason.NotAuthorized(_) | SkipReason.NotFound(_) | SkipReason.Unsupported(_) |
                SkipReason.Failed(_, _)
              ),
              _
            ) | (None, false) =>
          if committedOffset.isEmpty then PartitionLag.noCommit else PartitionLag.Unknown
        case (None, true) =>
          LagMath.lagOf(committedOffset, beginOffset, endOffset)
      }

      PartitionState(
        partition = partition.partition,
        committed = committedOffset,
        begin = beginOffset,
        end = endOffset,
        memberId = member.map(_.memberId),
        host = member.map(_.host),
        lag = lag
      )
    }

    private def memberOf(member: KafkaGroupMember): GroupMember =
      GroupMember(
        memberId = member.memberId,
        groupInstanceId = member.groupInstanceId,
        clientId = member.clientId,
        host = member.host,
        partitions = member.assignment.partitions,
        targetPartitions = member.targetAssignment.map(_.partitions)
      )

    /** A missing batch key is a failed lookup, not a successful absent offset. */
    private def requireResults[K, V](
        batch: BatchResult[K, V],
        keys: Set[K],
        missing: MissingResource
    ): Either[KuiError, Map[K, V]] =
      keys.toList.traverse(key => requireResult(batch, key, missing).map(key -> _)).map(_.toMap)

    private def requireResult[K, V](
        batch: BatchResult[K, V],
        key: K,
        missing: MissingResource
    ): Either[KuiError, V] =
      batch.skipped.get(key) match {
        case Some(reason) => Left(skipToError(reason, missing))
        case None => batch.get(key).left.map(skipToError(_, missing))
      }

    private def skipToError(reason: SkipReason, missing: MissingResource): KuiError = reason match {
      case SkipReason.NotAuthorized(detail) => ApplicationError.Forbidden(detail)
      case SkipReason.NotFound(detail) => ApplicationError.NotFound(missing.what, detail, missing.code)
      case SkipReason.Unsupported(feature) => ApplicationError.Unsupported(feature)
      case SkipReason.NoLeader => ApplicationError.InvalidState(reason.message)
      case SkipReason.Failed(code, detail) =>
        if KuiError.isInfrastructure(code) then InfrastructureError.Remote(code, detail, Nil)
        else ApplicationError.Refused(code, detail)
    }
  }
}
