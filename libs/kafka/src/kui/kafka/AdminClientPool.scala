package kui.kafka

import scala.concurrent.duration.*

import cats.effect.std.Semaphore
import cats.effect.syntax.all.*
import cats.effect.{Async, Deferred, Ref, Resource}
import cats.syntax.all.*
import fs2.io.file.Files
import org.apache.kafka.clients.admin.Admin
import org.typelevel.log4cats.Logger

import kui.kafka.auth.{ClientPurpose, ConnectionProperties}
import kui.kernel.ClusterId
import kui.kernel.cluster.{BootstrapServers, ClientProperties, ClusterConnection, ClusterSecurity}
import kui.kernel.error.KuiError

/** One admin client per cluster: created on first use, shared by every caller, and replaced when a failure
  * says the old one is finished.
  *
  * The pool is a resource cache, not a data cache (ADR-016): it holds no cluster data, so it needs no TTL and
  * no invalidation policy beyond "the connection broke" and "the profile changed".
  */
trait AdminClientPool[F[_]] {

  /** Runs one admin call.
    *
    * `operation` is the metric and log label — `describeCluster`, `describeLogDirs` — and must come from a
    * short closed set. It becomes a metric attribute, and an attribute whose values multiply with the request
    * is how a metrics backend runs out of memory.
    *
    * Failures arrive as `Throwable`: this layer does not map them. KAFKA-005 puts the mapping on top, and
    * `ClusterAdmin` (KAFKA-007) is the first thing a caller outside this module sees.
    */
  def run[A](connection: ClusterConnection, operation: String)(call: Admin => F[A]): F[A]

  /** Closes the current client for this cluster, if any; the next `run` builds a new one.
    *
    * Idempotent and safe to call concurrently.
    */
  def invalidate(id: ClusterId): F[Unit]

  /** Closes and forgets a cluster entirely — for a profile that was removed from configuration, or whose
    * connection details changed, since the old client is bound to the old bootstrap list and the old
    * credentials.
    */
  def evict(id: ClusterId): F[Unit]
}

/** A configuration problem surfaced through an effect that can only carry a `Throwable`.
  *
  * `run` has to fail with something, and the thing that went wrong is a `KuiError` — a bad keystore, a
  * missing login module. Wrapping it rather than flattening it to a message means KAFKA-005's mapper, and the
  * service above it, can still see the original error and its code.
  */
final case class KafkaClientConfigurationFailure(error: KuiError)
    extends RuntimeException(error.message)
    with scala.util.control.NoStackTrace

object AdminClientPool {

  /** How long `close` may take before the pool gives up on a broker that has stopped answering.
    *
    * Bounded on purpose: an unbounded close is how a process that is being shut down hangs, and a shutdown
    * that hangs is one an orchestrator eventually kills, losing whatever else was still draining.
    */
  private val CloseTimeout: FiniteDuration = 5.seconds

  /** Maximum number of clients closed or abandoned concurrently during [[Impl.closeAll]]. */
  private val CloseParallelism: Int = 16

  /** The connection fields that actually shape the underlying Kafka `Admin` client.
    *
    * Chunk sizes, parallelism, and refresh intervals are applied per call outside the client, so changing
    * them keeps the pooled client warm. Changing bootstrap servers, security/credentials, raw overrides, or
    * client-level timeouts produces a new fingerprint so `AdminClientPool` atomically replaces the client
    * even if a request arrives before an asynchronous profile-watcher `evict` runs.
    */
  final private case class ClientFingerprint(
      bootstrapServers: BootstrapServers,
      security: ClusterSecurity,
      overrides: ClientProperties,
      requestTimeout: FiniteDuration,
      apiTimeout: FiniteDuration
  )

  private object ClientFingerprint {
    def of(connection: ClusterConnection): ClientFingerprint =
      ClientFingerprint(
        bootstrapServers = connection.bootstrapServers,
        security = connection.security,
        overrides = connection.overrides,
        requestTimeout = connection.admin.requestTimeout,
        apiTimeout = connection.admin.apiTimeout
      )

    given CanEqual[ClientFingerprint, ClientFingerprint] = CanEqual.derived
  }

  /** What the pool holds for one cluster.
    *
    * `generation` is what makes invalidation idempotent under concurrency: `run` remembers the generation it
    * used and invalidates *that* one, so two requests failing at once on the same dead client replace it once
    * rather than twice. That is the difference between a reconnect and a reconnect storm.
    *
    * `release` closes the client *and* deletes the keystore files that were materialized for it, in that
    * order, which is why it is stored rather than recomputed. It is uncancelable, and so is every path that
    * takes an entry out of the map and releases it. Once an entry has left the map, `closeAll` cannot find
    * it, so whoever removed it has to finish releasing it.
    */
  final private case class Entry[F[_]](
      client: Admin,
      clientId: ClientId,
      generation: Long,
      fingerprint: ClientFingerprint,
      release: F[Unit]
  )

  /** Pool state held under a single atomic `Ref` so shutdown (`closed = true`), in-flight client insertion,
    * and concurrent remove/evict releases linearize cleanly without leaking clients or materialized
    * keystores.
    */
  final private case class PoolState[F[_]](
      entries: Map[ClusterId, Entry[F]],
      inFlightReleases: Map[Long, (Admin, Deferred[F, Unit])],
      closed: Boolean
  )

  /** Reference-counted per-cluster gate so creation and eviction serialize per cluster while idle clusters
    * retain no `Semaphore` entries in memory.
    */
  final private case class GateEntry[F[_]](semaphore: Semaphore[F], waiters: Int)

  /** How a client is built. A parameter so that the pool's own behaviour — sharing, generations,
    * invalidation, measurement — can be tested without a broker, which is a different question from whether
    * `Admin.create` works and is answered by KAFKA-007 against a real one.
    */
  type Factory[F[_]] = (ClusterConnection, ClientId, ClientProperties) => Resource[F, Admin]

  def resource[F[_]: {Async, Files}](
      metrics: AdminMetrics[F],
      log: Option[Logger[F]] = None
  ): Resource[F, AdminClientPool[F]] =
    resourceWith(metrics, defaultFactory[F], log)

  def resourceWith[F[_]: {Async, Files}](
      metrics: AdminMetrics[F],
      factory: Factory[F],
      log: Option[Logger[F]] = None
  ): Resource[F, AdminClientPool[F]] =
    resourceWithGateCount(metrics, factory, log).map(_._1)

  private[kafka] def resourceWithGateCount[F[_]: {Async, Files}](
      metrics: AdminMetrics[F],
      factory: Factory[F],
      log: Option[Logger[F]] = None
  ): Resource[F, (AdminClientPool[F], F[Int])] =
    Resource.make(
      for {
        state <- Ref.of[F, PoolState[F]](PoolState(Map.empty, Map.empty, closed = false))
        gates <- Ref.of[F, Map[ClusterId, GateEntry[F]]](Map.empty)
        generations <- Ref.of[F, Long](0L)
      } yield (new Impl[F](state, gates, generations, metrics, factory, log), gates.get.map(_.size))
    )(_._1.closeAll)

  /** `Admin.create` parses the properties and starts a network thread, so it is blocking work and belongs on
    * the blocking pool rather than on a compute worker.
    */
  private def defaultFactory[F[_]: Async]: Factory[F] =
    (_, _, properties) =>
      Resource.make(Async[F].blocking(Admin.create(toJava(properties))))(client =>
        Async[F].blocking(client.close(java.time.Duration.ofMillis(CloseTimeout.toMillis)))
      )

  private def toJava(properties: ClientProperties): java.util.Map[String, Object] = {
    val map = new java.util.HashMap[String, Object]()
    properties.unsafeValues.foreach((key, value) => map.put(key, value))
    map
  }

  final private class Impl[F[_]: {Async, Files}](
      state: Ref[F, PoolState[F]],
      gates: Ref[F, Map[ClusterId, GateEntry[F]]],
      generations: Ref[F, Long],
      metrics: AdminMetrics[F],
      factory: Factory[F],
      log: Option[Logger[F]]
  ) extends AdminClientPool[F] {

    def run[A](connection: ClusterConnection, operation: String)(call: Admin => F[A]): F[A] =
      for {
        entry <- entryFor(connection)
        // `defer`, because `call` is the caller's code and may throw before it returns an effect: a
        // lambda that calls the `Admin` directly does exactly that on a closed client. Evaluated as a
        // plain argument, that throw would escape `timed` and `onError` both, so the metric would
        // miss the failure and a dead client would never be replaced.
        result <- metrics
          .timed(connection.id, operation)(Async[F].defer(call(entry.client)))
          .onError(failure =>
            if AdminInvalidation.isReconnectClass(failure) then
              // The failed call still fails, with its original error. Retrying here would double
              // every timeout and hide the failure from the metric; the caller's own policy —
              // `SnapshotCell` keeps serving the previous value — is where retrying belongs.
              //
              // Best-effort, because `onError` re-raises only if its handler succeeds. A failing
              // log line here would otherwise replace the Kafka exception, and `KafkaErrorMapper`
              // would classify the logger's failure instead of the broker's.
              invalidateGeneration(connection.id, entry.generation, failure).attempt.void
            else Async[F].unit
          )
      } yield result

    def invalidate(id: ClusterId): F[Unit] =
      state.get.flatMap { current =>
        if current.closed then Async[F].unit
        else current.entries.get(id).fold(Async[F].unit)(entry => remove(id, entry.generation).void)
      }

    def evict(id: ClusterId): F[Unit] =
      state.get.flatMap { current =>
        if current.closed then Async[F].unit
        else
          // Check for an active gate before inspecting `state.entries`. A concurrent `create`
          // installs its gate before inserting into `state.entries` and removes its gate only
          // afterwards, so checking `gates` first guarantees `evict` either serializes behind the
          // in-flight creation or observes the inserted entry on the subsequent `state.get`.
          checkoutExistingGate(id).use {
            case Some(gate) =>
              evictAndLog(id, gate.permit.use(_ => evictUnderGate(id)))
            case None =>
              state.get.flatMap { afterGateCheck =>
                if afterGateCheck.closed || !afterGateCheck.entries.contains(id) then Async[F].unit
                else evictAndLog(id, withGate(id)(evictUnderGate(id)))
              }
          }
      }

    private def evictAndLog(id: ClusterId, runEvict: F[Boolean]): F[Unit] =
      runEvict.flatMap { wasClosed =>
        if wasClosed then Async[F].unit
        else AdminLogging.bestEffort(log)(_.debug(s"admin client for cluster ${id.value} evicted"))
      }

    private def evictUnderGate(id: ClusterId): F[Boolean] =
      // Waiting for the gate stays cancellable; this part does not. Once the entry is out
      // of the map, `closeAll` tracks it via `inFlightReleases` until release finishes.
      Async[F].uncancelable { _ =>
        Deferred[F, Unit].flatMap { done =>
          state
            .modify { inside =>
              if inside.closed then (inside, (true, None))
              else
                inside.entries.get(id) match {
                  case Some(entry) =>
                    val next = inside.copy(
                      entries = inside.entries - id,
                      inFlightReleases = inside.inFlightReleases + (entry.generation -> (entry.client, done))
                    )
                    (next, (false, Some(entry)))
                  case None =>
                    (inside, (false, None))
                }
            }
            .flatMap { (wasClosed, removed) =>
              removed.fold(Async[F].unit)(releaseTracked(_, done)).as(wasClosed)
            }
        }
      }

    /** Closes every client the pool still holds and waits for any concurrent remove/evict releases to finish.
      * Runs on `Resource` release, including on the cancellation path, which is the only thing standing
      * between a cancelled startup and a process that keeps a Kafka network thread alive for ever.
      *
      * Calls still pending here are abandoned first. Everything that ran through the pool was acquired inside
      * its scope and has been released already, so nobody can receive their answers, and `close`'s grace
      * period would only wait for them: against a broker that never answers that is the whole
      * [[CloseTimeout]], once per pool, on every shutdown. Entries are closed concurrently (bounded by
      * [[CloseParallelism]]) so N unreachable clusters do not serialize N * [[CloseTimeout]].
      */
    def closeAll: F[Unit] =
      state
        .modify { current =>
          (
            PoolState[F](Map.empty, Map.empty, closed = true),
            (current.entries.values.toList, current.inFlightReleases.values.toList)
          )
        }
        .flatMap { (entries, inFlight) =>
          val closeEntries = entries
            .parTraverseN(CloseParallelism)(entry =>
              (abandonPendingCalls(entry.client).attempt >> entry.release).attempt.void
            )
            .void
          val drainInFlight =
            inFlight
              .parTraverseN(CloseParallelism)((client, _) => abandonPendingCalls(client).attempt.void)
              .void >>
              inFlight.traverse_((_, done) => done.get)
          Async[F].both(closeEntries, drainInFlight).void
        }

    private def releaseTracked(entry: Entry[F], done: Deferred[F, Unit]): F[Unit] =
      entry.release.attempt.void.guarantee(
        state.update(s => s.copy(inFlightReleases = s.inFlightReleases - entry.generation)) >>
          done.complete(()).void
      )

    /** Moves the client's hard-shutdown deadline to now, which aborts its pending calls.
      *
      * Not `Duration.ZERO`: Kafka joins its I/O thread for the same duration, and a zero join waits without a
      * limit. The release that follows still waits up to [[CloseTimeout]] for that thread to exit.
      */
    private def abandonPendingCalls(client: Admin): F[Unit] =
      Async[F].blocking(client.close(java.time.Duration.ofMillis(1L)))

    // -------------------------------------------------------------- creation

    private def closedError[A]: F[A] =
      Async[F].raiseError[A](new IllegalStateException("AdminClientPool is closed"))

    private def entryFor(connection: ClusterConnection): F[Entry[F]] = {
      val wanted = ClientFingerprint.of(connection)
      state.get.flatMap { current =>
        if current.closed then closedError[Entry[F]]
        else
          current.entries.get(connection.id) match {
            case Some(entry) if entry.fingerprint == wanted => entry.pure[F]
            case _ => withGate(connection.id)(getOrCreateUnderGate(connection, wanted))
          }
      }
    }

    private def getOrCreateUnderGate(
        connection: ClusterConnection,
        wanted: ClientFingerprint
    ): F[Entry[F]] =
      // Re-read inside the gate: ten concurrent first calls (or callers observing a connection change)
      // all miss above, and exactly one of them should replace or create the client.
      state.get.flatMap { inside =>
        if inside.closed then closedError[Entry[F]]
        else
          inside.entries.get(connection.id) match {
            case Some(entry) if entry.fingerprint == wanted => entry.pure[F]
            case Some(stale) =>
              remove(connection.id, stale.generation).flatMap { removed =>
                AdminLogging
                  .bestEffort(log)(
                    _.debug(
                      s"admin client for cluster ${connection.id.value} (generation ${stale.generation}) " +
                        "replaced after connection change"
                    )
                  )
                  .whenA(removed) >>
                  state.get.flatMap { afterRemove =>
                    if afterRemove.closed then closedError[Entry[F]]
                    else create(connection, wanted)
                  }
              }
            case None => create(connection, wanted)
          }
      }

    private def withGate[A](id: ClusterId)(fa: F[A]): F[A] =
      checkoutGate(id).use(_.permit.use(_ => fa))

    private def checkoutGate(id: ClusterId): Resource[F, Semaphore[F]] =
      Resource.make(acquireGate(id))(_ => releaseGate(id))

    private def checkoutExistingGate(id: ClusterId): Resource[F, Option[Semaphore[F]]] =
      Resource.make(
        gates.modify { current =>
          current.get(id) match {
            case Some(entry) =>
              (current.updated(id, entry.copy(waiters = entry.waiters + 1)), Some(entry.semaphore))
            case None =>
              (current, None)
          }
        }
      ) {
        case Some(_) => releaseGate(id)
        case None => Async[F].unit
      }

    private def acquireGate(id: ClusterId): F[Semaphore[F]] =
      gates
        .modify { current =>
          current.get(id) match {
            case Some(entry) =>
              (current.updated(id, entry.copy(waiters = entry.waiters + 1)), Some(entry.semaphore))
            case None =>
              (current, None)
          }
        }
        .flatMap {
          case Some(existing) => existing.pure[F]
          case None =>
            Semaphore[F](1).flatMap { candidate =>
              gates.modify { current =>
                current.get(id) match {
                  case Some(entry) =>
                    (current.updated(id, entry.copy(waiters = entry.waiters + 1)), entry.semaphore)
                  case None =>
                    (current.updated(id, GateEntry(candidate, waiters = 1)), candidate)
                }
              }
            }
        }

    private def releaseGate(id: ClusterId): F[Unit] =
      gates.update { current =>
        current.get(id) match {
          case Some(entry) if entry.waiters > 1 =>
            current.updated(id, entry.copy(waiters = entry.waiters - 1))
          case Some(_) =>
            current - id
          case None =>
            current
        }
      }

    private def create(connection: ClusterConnection, fingerprint: ClientFingerprint): F[Entry[F]] =
      for {
        clientId <- ClientId.next[F](ClientPurpose.Admin, connection.id)
        // Uncancellable from the moment the keystore files exist to the moment the entry is in the
        // map: a cancellation in between would leave a client with a live network thread and a
        // directory of private keys that nothing holds a finalizer for.
        entry <- Async[F].uncancelable { _ =>
          for {
            allocated <- ConnectionProperties
              .resource[F](connection, ClientPurpose.Admin, clientId.value, log)
              .allocated
            (rendered, releaseProperties) = allocated
            entry <- rendered match {
              case Left(error) =>
                releaseProperties.attempt.void >> Async[F]
                  .raiseError[Entry[F]](KafkaClientConfigurationFailure(error))
              case Right(properties) =>
                openClient(connection, clientId, fingerprint, properties, releaseProperties)
            }
          } yield entry
        }
      } yield entry

    private def openClient(
        connection: ClusterConnection,
        clientId: ClientId,
        fingerprint: ClientFingerprint,
        properties: ClientProperties,
        releaseProperties: F[Unit]
    ): F[Entry[F]] =
      state.get.flatMap { beforeFactory =>
        if beforeFactory.closed then releaseProperties.attempt.void >> closedError[Entry[F]]
        else
          for {
            generation <- generations.updateAndGet(_ + 1L)
            allocated <- factory(
              connection,
              clientId,
              ClientTimeouts.forAdmin(properties, connection)
            ).allocated.onError(_ => releaseProperties.attempt.void)
            (client, releaseClient) = allocated
            // Order matters: the client has to stop using the keystore before the keystore is deleted.
            //
            // Masked, because `allocated` hands back bare finalizers that nothing protects any more.
            // `remove` runs this on a caller's fiber, and callers do get cancelled: a `timeout` around
            // `run`, a sibling chunk failing in `parTraverseN`. A cancellation that arrived while the
            // client was closing would otherwise skip the keystore wipe, and the entry is already out
            // of the map by then, so nothing else would ever run it.
            entry = Entry[F](
              client,
              clientId,
              generation,
              fingerprint,
              Async[F].uncancelable(_ => releaseClient.attempt.void >> releaseProperties.attempt.void)
            )
            inserted <- state.modify { current =>
              if current.closed then (current, false)
              else (current.copy(entries = current.entries + (connection.id -> entry)), true)
            }
            result <-
              if inserted then
                // Best-effort: the client is already cached, so a failing log line must not turn the
                // caller's call into a failure that never reached Kafka.
                AdminLogging
                  .bestEffort(log)(
                    _.info(
                      s"admin client ${clientId.value} created for cluster ${connection.id.value} " +
                        s"at ${connection.bootstrapServers.value}"
                    )
                  )
                  .as(entry)
              else
                (abandonPendingCalls(entry.client).attempt >> entry.release).attempt.void >>
                  closedError[Entry[F]]
          } yield result
      }

    // -------------------------------------------------------------- invalidation

    /** Removes the entry only if it is still the generation the caller saw.
      *
      * Without the check, two calls failing simultaneously on one dead client would each remove "the" entry —
      * the second removing the replacement the first had just created.
      */
    private def invalidateGeneration(
        id: ClusterId,
        generation: Long,
        reason: Throwable
    ): F[Unit] =
      remove(id, generation).flatMap {
        case false => Async[F].unit
        case true =>
          AdminLogging.bestEffort(log)(
            _.info(
              s"admin client for cluster ${id.value} (generation $generation) invalidated after " +
                KafkaFutures.unwrap(reason).getClass.getName
            )
          )
      }

    /** Takes the entry out of the map and releases it, as one step that cannot be cancelled half-way.
      *
      * The entry leaves the map first, so `closeAll` cannot find it afterwards. A cancellation in the gap
      * between the two steps would leave a client that nobody closes and keystore files that nobody deletes.
      *
      * The masked region is bounded. With the default factory, the release is the client's own close, capped
      * at [[CloseTimeout]], followed by the deletion of a few files. That close is `blocking`, so it never
      * responded to cancellation anyway. Masking adds no wait. It only stops a cancellation that arrives
      * after the close from skipping the wipe.
      *
      * Pending calls are deliberately *not* abandoned here, unlike in `closeAll`. The client is shared, and
      * an explicit `invalidate` (after a record deletion, for example) must not abort other callers' calls
      * that are still within the close grace period.
      */
    private def remove(id: ClusterId, generation: Long): F[Boolean] =
      Async[F].uncancelable { _ =>
        Deferred[F, Unit].flatMap { done =>
          state
            .modify { current =>
              if current.closed then (current, None)
              else
                current.entries.get(id) match {
                  case Some(entry) if entry.generation == generation =>
                    val next = current.copy(
                      entries = current.entries - id,
                      inFlightReleases = current.inFlightReleases + (entry.generation -> (entry.client, done))
                    )
                    (next, Some(entry))
                  case _ => (current, None)
                }
            }
            .flatMap {
              case Some(entry) => releaseTracked(entry, done).as(true)
              case None => false.pure[F]
            }
        }
      }
  }

}
