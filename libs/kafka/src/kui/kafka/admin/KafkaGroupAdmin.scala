package kui.kafka.admin

import scala.jdk.CollectionConverters.*
import scala.jdk.OptionConverters.*
import scala.util.Try

import cats.effect.Async
import cats.syntax.all.*
import org.apache.kafka.clients.admin.{
  ConsumerGroupDescription,
  DeleteConsumerGroupsResult,
  DescribeConsumerGroupsOptions,
  ListConsumerGroupOffsetsOptions,
  ListConsumerGroupOffsetsResult,
  ListConsumerGroupOffsetsSpec,
  ListGroupsOptions
}
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.errors.GroupIdNotFoundException
import org.apache.kafka.common.{GroupState as KafkaGroupState, KafkaFuture}
import org.typelevel.log4cats.Logger

import kui.kafka.{
  AdminBatch,
  AdminClientPool,
  AdminLogging,
  BatchResult,
  KafkaErrorMapper,
  KafkaFutures,
  SkipReason
}
import kui.kernel.cluster.ClusterConnection
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.kernel.group.GroupState
import kui.kernel.{GroupId, Offset, TopicPartition, ValidationError}

/** `GroupAdmin` over the raw `Admin` client, through `AdminClientPool`.
  *
  * The same shape as `KafkaClusterAdmin`, and for the same reasons: raw `Admin` for admin work (ADR-006
  * amendment 1), one exception-to-`KuiError` translation at this boundary and nowhere else, and every call
  * timed by the pool rather than by twelve remembered call sites.
  */
object KafkaGroupAdmin {

  def apply[F[_]: Async](
      pool: AdminClientPool[F],
      log: Option[Logger[F]] = None
  ): GroupAdmin[F] = new Impl[F](pool, log)

  final private case class ListingAcc(
      matched: List[GroupListing],
      totalSeen: Int,
      nonConsumer: Int,
      unaddressable: Int
  )

  /** Every method of the port has a body here; `GroupTypesSuite` asserts reflectively that none is missing,
    * so a signature added to the trait cannot arrive without one.
    */
  final private class Impl[F[_]: Async](pool: AdminClientPool[F], log: Option[Logger[F]])
      extends GroupAdmin[F] {

    // ---------------------------------------------------------------- listGroups

    def listGroups(
        conn: ClusterConnection,
        states: Set[GroupState]
    ): F[Either[KuiError, GroupListingResult]] = {
      val brokerStates = states.flatMap(kafkaState)
      val filterAtBroker =
        states.nonEmpty && !states.contains(GroupState.Unknown) && brokerStates.nonEmpty
      val requestedStates = Option.when(filterAtBroker)(brokerStates + KafkaGroupState.UNKNOWN)

      listWith(conn, states, requestedStates)
        .recoverWith {
          // The broker does not know the state filter — before Kafka 2.6, or a managed service that
          // rejects the option (or `UNKNOWN` in it) with `InvalidRequestException` instead. This is a
          // capability downgrade, not a retry: the second call asks a smaller question, and the states are
          // then applied in memory so that the caller cannot tell which path answered it.
          case failure if filterAtBroker && isFilterUnsupported(failure) =>
            AdminLogging.bestEffort(log)(
              _.debug(
                s"cluster ${conn.id.value} does not support the group state filter; " +
                  "listing every group and filtering in memory"
              )
            ) >> listWith(conn, states, brokerFilter = None)
        }
        .attempt
        .map {
          case Right(result) => Right(result)
          case Left(failure) =>
            Left(KafkaErrorMapper.map(GroupAdmin.Operation.List, failure, apiTimeout(conn)))
        }
    }

    private def listWith(
        conn: ClusterConnection,
        states: Set[GroupState],
        brokerFilter: Option[Set[KafkaGroupState]]
    ): F[GroupListingResult] =
      pool.run(conn, GroupAdmin.Operation.List) { admin =>
        val options = new ListGroupsOptions()
        brokerFilter.foreach(requested => options.inGroupStates(requested.asJava): Unit)

        KafkaFutures.withPending(
          acquire = Async[F].delay(admin.listGroups(options)),
          pending = result => List(result.valid(), result.errors())
        ) { result =>
          for {
            listings <- KafkaFutures.fromFuture(Async[F].delay(result.valid()))
            failures <- KafkaFutures.fromFuture(Async[F].delay(result.errors()))
            acc = listings.asScala.foldLeft(ListingAcc(Nil, 0, 0, 0)) { (current, raw) =>
              if !AdminConversions.isConsumerGroup(raw.`type`.toScala) then
                current.copy(
                  totalSeen = current.totalSeen + 1,
                  nonConsumer = current.nonConsumer + 1
                )
              else
                // Today only the legacy empty id lands in Left. It is dropped rather than raised: one row
                // KUI cannot address must not cost the operator every other row on the page.
                AdminConversions.groupListing(raw) match {
                  case Left(_) =>
                    current.copy(
                      totalSeen = current.totalSeen + 1,
                      unaddressable = current.unaddressable + 1
                    )
                  case Right(listing) =>
                    // The in-memory half of the filter. It runs on both paths: on the broker-filtered one it
                    // removes nothing, and running it unconditionally is what keeps the two paths' answers
                    // identical rather than merely intended to be.
                    val nextMatched =
                      if matches(states, listing) then listing :: current.matched else current.matched
                    current.copy(matched = nextMatched, totalSeen = current.totalSeen + 1)
                }
            }
            groups = acc.matched.sortBy(_.groupId.value)
            reasons = failures.asScala.iterator.map(coordinatorFailure).toList
            // Nothing answered, and something failed. "There are no groups" and "no coordinator would
            // tell me" are different screens, so this is a failure rather than an empty list.
            _ <-
              if groups.isEmpty && acc.totalSeen == 0 && reasons.nonEmpty then
                Async[F].raiseError[Unit](
                  failures.asScala.headOption.getOrElse(
                    new IllegalStateException("every coordinator failed to list groups")
                  )
                )
              else Async[F].unit
            _ <- AdminLogging.bestEffort(log)(
              _.debug(
                s"cluster ${conn.id.value} listed ${groups.size} consumer group(s); " +
                  s"${acc.nonConsumer} non-consumer group(s) dropped; " +
                  s"${acc.unaddressable} group(s) with an id KUI cannot address dropped; " +
                  s"${reasons.size} coordinator(s) did not answer"
              )
            )
          } yield GroupListingResult(groups, reasons, acc.nonConsumer)
        }
      }

    /** A group whose state is `Unknown` survives an in-memory filter.
      *
      * Dropping it would hide a group because a broker declined to say what state it is in, which is the
      * opposite of what a state filter is for: the operator asked to see fewer groups, not fewer facts.
      */
    private def matches(states: Set[GroupState], listing: GroupListing): Boolean =
      states.isEmpty || states.contains(listing.state) || listing.state == GroupState.Unknown

    /** KUI's states, back into Kafka's. `Unknown` has no counterpart to send, and the KIP-848 pair that
      * folded onto one KUI state expands back into both.
      */
    private def kafkaState(state: GroupState): Set[KafkaGroupState] = state match {
      case GroupState.Stable => Set(KafkaGroupState.STABLE)
      case GroupState.Empty => Set(KafkaGroupState.EMPTY)
      case GroupState.Dead => Set(KafkaGroupState.DEAD)
      case GroupState.PreparingRebalance =>
        Set(KafkaGroupState.PREPARING_REBALANCE, KafkaGroupState.ASSIGNING, KafkaGroupState.NOT_READY)
      case GroupState.CompletingRebalance =>
        Set(KafkaGroupState.COMPLETING_REBALANCE, KafkaGroupState.RECONCILING)
      case GroupState.Unknown => Set.empty
    }

    private def coordinatorFailure(failure: Throwable): SkipReason =
      KafkaErrorMapper
        .suppressible(failure)
        .getOrElse(SkipReason.Failed(ErrorCode.UpstreamUnavailable, "a coordinator did not answer"))

    private def isFilterUnsupported(failure: Throwable): Boolean =
      KafkaErrorMapper.isUnsupportedRpc(failure)

    // ---------------------------------------------------------------- describeGroups

    def describeGroups(
        conn: ClusterConnection,
        ids: List[GroupId],
        includeAuthorizedOperations: Boolean
    ): F[Either[KuiError, BatchResult[GroupId, GroupDescription]]] =
      runChunked(conn, ids)(
        chunk => describeChunk(conn, chunk, includeAuthorizedOperations),
        KafkaErrorMapper.map(GroupAdmin.Operation.Describe, _, apiTimeout(conn))
      )

    /** One `describeConsumerGroups` request, awaited per group id rather than through `all()`.
      *
      * `all()` fails the whole chunk when one group is not authorized, which would cost fifty groups their
      * row because of one ACL. Awaiting each id's own future keeps suppressible per-group failures on their
      * own key while letting reconnect-class and other non-suppressible failures escape `pool.run` so the
      * pool invalidates a dead client generation and metrics record the real outcome.
      */
    private def describeChunk(
        conn: ClusterConnection,
        chunk: List[GroupId],
        includeAuthorizedOperations: Boolean
    ): F[BatchResult[GroupId, GroupDescription]] =
      pool.run(conn, GroupAdmin.Operation.Describe) { admin =>
        val options = new DescribeConsumerGroupsOptions()
          .includeAuthorizedOperations(includeAuthorizedOperations)

        KafkaFutures.withPending(
          acquire = Async[F].delay(
            admin.describeConsumerGroups(chunk.map(_.value).asJava, options).describedGroups()
          ),
          pending = _.values.asScala
        ) { described =>
          AdminBatch.collectOutcomes(chunk, conn.admin.parallelism)(id => describeOne(conn, described, id))
        }
      }

    /** One group's description, or the reason there is none.
      *
      * This is also where the fabricated dead group is produced: a `GroupIdNotFoundException` for one id
      * becomes a `Dead` description with no members, before `KafkaErrorMapper` — or any caller — sees it.
      */
    private def describeOne(
        conn: ClusterConnection,
        described: java.util.Map[String, KafkaFuture[ConsumerGroupDescription]],
        id: GroupId
    ): F[Either[SkipReason, GroupDescription]] =
      Option(described.get(id.value)) match {
        case None => Async[F].pure(Right(GroupDescription.dead(id)))
        case Some(future) =>
          KafkaFutures
            .fromFuture(Async[F].delay(future))
            .map(raw => AdminConversions.groupDescription(id, raw))
            .recoverWith {
              case failure if isGroupNotFound(failure) =>
                AdminLogging
                  .bestEffort(log)(
                    _.debug(
                      s"cluster ${conn.id.value} does not know group ${ValidationError.preview(id.value)}; " +
                        "describing it as a dead group with no members"
                    )
                  )
                  .as(GroupDescription.dead(id))
            }
            .map(_.asRight[SkipReason])
            .handleErrorWith(failure =>
              AdminBatch.skipOrRaise(failure, KafkaErrorMapper.suppressible(failure))
            )
      }

    private def isGroupNotFound(failure: Throwable): Boolean =
      KafkaFutures.unwrap(failure) match {
        case _: GroupIdNotFoundException => true
        case _ => false
      }

    /** The scaffolding the three group batches share: distinct ids, cut into chunks of `groupChunkSize`, at
      * most `parallelism` chunks in flight, merged in the order the chunks were cut rather than the order
      * they finished — a result that depends on scheduling cannot be reproduced from a bug report — and one
      * translation of whatever escaped into a `KuiError`.
      */
    private def runChunked[A](conn: ClusterConnection, ids: List[GroupId])(
        chunk: List[GroupId] => F[BatchResult[GroupId, A]],
        mapError: Throwable => KuiError
    ): F[Either[KuiError, BatchResult[GroupId, A]]] =
      if ids.isEmpty then Async[F].pure(Right(BatchResult.empty[GroupId, A]))
      else
        AdminBatch
          .chunkedBatch(ids.distinct, conn.admin.groupChunkSize, conn.admin.parallelism)(chunk)
          .attempt
          .map(_.leftMap(mapError))

    // ---------------------------------------------------------------- committedOffsets

    def committedOffsets(
        conn: ClusterConnection,
        groups: List[GroupId],
        partitions: Option[Set[TopicPartition]],
        requireStable: Boolean
    ): F[Either[KuiError, BatchResult[GroupId, List[CommittedOffset]]]] =
      if groups.isEmpty then Async[F].pure(Right(BatchResult.empty[GroupId, List[CommittedOffset]]))
      else {
        val spec = new ListConsumerGroupOffsetsSpec()
        partitions.foreach(wanted =>
          spec.topicPartitions(wanted.iterator.map(AdminConversions.kafkaPartition).toList.asJava): Unit
        )
        runChunked(conn, groups)(
          chunk => offsetsChunk(conn, chunk, spec, requireStable),
          KafkaErrorMapper.map(GroupAdmin.Operation.Offsets, _, apiTimeout(conn))
        )
      }

    /** One multi-group `listConsumerGroupOffsets` (KIP-709, Kafka 3.3), downgraded to one call per group when
      * the broker will not take the multi-group form.
      *
      * `requireStable` is dropped on a broker that refuses it rather than failing the call: an operator
      * looking at a group's offsets is better served by offsets that may include an in-flight transaction
      * than by an error, and the downgrade is logged.
      */
    private def offsetsChunk(
        conn: ClusterConnection,
        chunk: List[GroupId],
        spec: ListConsumerGroupOffsetsSpec,
        requireStable: Boolean
    ): F[BatchResult[GroupId, List[CommittedOffset]]] =
      pool
        .run(conn, GroupAdmin.Operation.Offsets) { admin =>
          val request = chunk.iterator.map(id => id.value -> spec).toMap.asJava
          val options = new ListConsumerGroupOffsetsOptions().requireStable(requireStable)

          KafkaFutures.withPending(
            acquire = Async[F].delay(admin.listConsumerGroupOffsets(request, options)),
            pending =
              result => chunk.flatMap(id => Try(result.partitionsToOffsetAndMetadata(id.value)).toOption)
          ) { result =>
            AdminBatch.collectOutcomes(chunk, conn.admin.parallelism)(id =>
              offsetsForOne(result, id, requireStable)
            )
          }
        }
        .recoverWith {
          case failure if requireStable && isFilterUnsupported(failure) =>
            AdminLogging.bestEffort(log)(
              _.debug(
                s"cluster ${conn.id.value} does not support requireStable committed offsets; " +
                  "asking without it"
              )
            ) >> offsetsChunk(conn, chunk, spec, requireStable = false)
        }

    /** One group's committed offsets. A refused `requireStable` always escapes, whatever `suppressible` would
      * say, so that `offsetsChunk` can retry the whole chunk without it.
      */
    private def offsetsForOne(
        result: ListConsumerGroupOffsetsResult,
        id: GroupId,
        requireStable: Boolean
    ): F[Either[SkipReason, List[CommittedOffset]]] =
      KafkaFutures
        .fromFuture(Async[F].delay(result.partitionsToOffsetAndMetadata(id.value)))
        .map(offsets => AdminConversions.committedOffsets(offsets).asRight[SkipReason])
        .handleErrorWith { failure =>
          val reason =
            if requireStable && isFilterUnsupported(failure) then None
            else KafkaErrorMapper.suppressible(failure)

          AdminBatch.skipOrRaise(failure, reason)
        }

    // ---------------------------------------------------------------- mutations

    def alterOffsets(
        conn: ClusterConnection,
        group: GroupId,
        offsets: Map[TopicPartition, Offset]
    ): F[Either[KuiError, Unit]] =
      // Nothing to write is not a call. A mutation that reaches the broker with an empty map is a
      // request that can still fail, and failing to do nothing is not a failure worth reporting.
      if offsets.isEmpty then Async[F].pure(Right(()))
      else
        announced(conn, group, GroupAdmin.Operation.AlterOffsets, offsets.size) {
          pool.run(conn, GroupAdmin.Operation.AlterOffsets) { admin =>
            val request = offsets.map { (partition, offset) =>
              AdminConversions.kafkaPartition(partition) -> new OffsetAndMetadata(offset.value)
            }.asJava

            KafkaFutures
              .fromFuture(Async[F].delay(admin.alterConsumerGroupOffsets(group.value, request).all()))
              .void
          }
        }

    def deleteOffsets(
        conn: ClusterConnection,
        group: GroupId,
        partitions: Set[TopicPartition]
    ): F[Either[KuiError, Unit]] =
      if partitions.isEmpty then Async[F].pure(Right(()))
      else
        announced(conn, group, GroupAdmin.Operation.DeleteOffsets, partitions.size) {
          pool.run(conn, GroupAdmin.Operation.DeleteOffsets) { admin =>
            KafkaFutures
              .fromFuture(
                Async[F].delay(
                  admin
                    .deleteConsumerGroupOffsets(
                      group.value,
                      partitions.map(AdminConversions.kafkaPartition).asJava
                    )
                    .all()
                )
              )
              .void
          }
        }

    /** Deleting several groups reports what it did.
      *
      * One group that still has members costs that group its row and nothing else: a bulk delete that rolls
      * nothing back and reports nothing is worse than one that says "two deleted, one refused because it
      * still has members".
      */
    def deleteGroups(
        conn: ClusterConnection,
        ids: List[GroupId]
    ): F[Either[KuiError, BatchResult[GroupId, Unit]]] =
      runChunked(conn, ids)(
        chunk => deleteChunk(conn, chunk),
        mutationError(GroupAdmin.Operation.Delete, _, conn)
      )

    private def deleteChunk(
        conn: ClusterConnection,
        chunk: List[GroupId]
    ): F[BatchResult[GroupId, Unit]] =
      pool.run(conn, GroupAdmin.Operation.Delete) { admin =>
        KafkaFutures.withPending(
          acquire = Async[F].delay(admin.deleteConsumerGroups(chunk.map(_.value).asJava)),
          pending = _.deletedGroups.values.asScala
        ) { result =>
          AdminBatch.collectOutcomes(chunk, conn.admin.parallelism)(id => deleteOne(result, id))
        }
      }

    private def deleteOne(result: DeleteConsumerGroupsResult, id: GroupId): F[Either[SkipReason, Unit]] =
      Option(result.deletedGroups.get(id.value))
        .fold(
          Async[F].raiseError[Unit](
            new IllegalStateException(s"no result for ${ValidationError.preview(id.value)}")
          )
        )(future => KafkaFutures.fromFuture(Async[F].delay(future)).void)
        .map(_.asRight[SkipReason])
        .handleErrorWith(failure => AdminBatch.skipOrRaise(failure, deleteSkipReason(id, failure)))

    private def deleteSkipReason(
        id: GroupId,
        failure: Throwable
    ): Option[SkipReason] =
      KafkaErrorMapper.mapGroupError(failure) match {
        case Some(ApplicationError.NotFound(_, _, _)) =>
          Some(SkipReason.NotFound(ValidationError.preview(id.value)))
        case Some(ApplicationError.Forbidden(message)) => Some(SkipReason.NotAuthorized(message))
        case Some(error) => Some(SkipReason.Failed(error.code, error.message))
        case None => KafkaErrorMapper.suppressible(failure)
      }

    /** An INFO line before the call and one after it, and the mapping the three mutations share.
      *
      * Before, because a mutation that is attempted and then times out must leave a trace that it was
      * attempted: an operator reading the log after an incident needs to know KUI tried. The offsets
      * themselves are not logged — that is the audit record's job, and it has a place to put them.
      */
    private def announced(
        conn: ClusterConnection,
        group: GroupId,
        operation: String,
        partitions: Int
    )(call: F[Unit]): F[Either[KuiError, Unit]] = {
      val renderedGroup = ValidationError.preview(group.value)
      AdminLogging.bestEffort(log)(
        _.info(
          s"cluster ${conn.id.value}: $operation on group $renderedGroup over $partitions partition(s)"
        )
      ) >> call.attempt.flatMap {
        case Right(()) =>
          AdminLogging
            .bestEffort(log)(
              _.info(s"cluster ${conn.id.value}: $operation on group $renderedGroup succeeded")
            )
            .as(Right(()))
        case Left(failure) =>
          val error = mutationError(operation, failure, conn)
          AdminLogging
            .bestEffort(log)(
              _.info(
                s"cluster ${conn.id.value}: $operation on group $renderedGroup was refused " +
                  s"(${error.code.wire})"
              )
            )
            .as(Left(error))
      }
    }

    /** The group-specific refusals first, the general mapping second. */
    private def mutationError(operation: String, failure: Throwable, conn: ClusterConnection): KuiError =
      KafkaErrorMapper
        .mapGroupError(failure)
        .getOrElse(KafkaErrorMapper.map(operation, failure, apiTimeout(conn)))

    // ---------------------------------------------------------------- helpers

    private def apiTimeout(conn: ClusterConnection): Long = conn.admin.apiTimeout.toMillis
  }
}
