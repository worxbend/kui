package kui.serde

import scala.concurrent.duration.*

import cats.Applicative
import cats.effect.syntax.all.*
import cats.effect.{Poll, Ref, Resource, Sync}
import cats.syntax.all.*

import kui.kernel.error.{ApplicationError, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, TopicName}
import kui.serde.builtin.BuiltinSerdes

/** The serdes one cluster has, and the rules that pick between them. */
trait ClusterSerdes[F[_]] {

  /** The serdes this cluster could build when it was acquired, in resolution order: the configured serdes
    * that built, then the built-ins.
    *
    * **A startup snapshot.** A configured serde whose backing service was down when the cluster was built,
    * and has answered since, is not in it. It stays a plain value for source compatibility and for the one
    * log line a registry build writes; anything that decodes a record should ask [[allF]], which is the list
    * as it is now.
    */
  def all: List[Serde[F]]

  /** [[all]] as it is now, rather than as it was at startup.
    *
    * An effect because asking may first give a configured serde that failed to build another chance (see
    * [[ClusterSerdes.resource]]). The default answers with the snapshot, which is right for an implementation
    * that never recovers anything.
    */
  def allF(using Applicative[F]): F[List[Serde[F]]] = all.pure[F]

  /** Pattern, then the cluster default, then `String` — with an explicit choice overriding all three.
    *
    * Never fails for want of a serde. It fails only when the caller named one this cluster does not have, or
    * named one whose backing service is down.
    */
  def resolve(topic: TopicName, target: Target, explicit: Option[SerdeName]): F[Either[KuiError, Serde[F]]]

  /** The picker's rows (MS-009), ordered, with exactly one marked preferred. */
  def suggest(topic: TopicName, target: Target, use: SerdeUse): F[List[SerdeSuggestion]]

  /** The serde this cluster's configuration selects for a topic, when that serde could not work at startup.
    *
    * `Some((name, reason))` means: the operator configured `name` for this topic, `name` failed to build — a
    * schema registry that could not be reached, most often — and [[resolve]] has therefore quietly answered
    * with something else. `None` means resolution's answer is the configured one, or that nothing was
    * configured for this topic at all.
    *
    * It exists because the fall-through is silent by design and the silence is what misleads. Without this, a
    * record written against a registry that is now down renders through the fallback with the note "the
    * payload is not valid UTF-8" — a true statement about a decode nobody asked for, which sends the reader
    * to look at their data instead of at their registry.
    *
    * Like [[all]], this is the startup snapshot; [[unavailableChoiceF]] is the same question asked now.
    */
  def unavailableChoice(topic: TopicName, target: Target): Option[(SerdeName, String)]

  /** [[unavailableChoice]] as it is now: `None` once a configured serde that was down has recovered.
    *
    * The default answers with the snapshot, for an implementation that never recovers anything.
    */
  def unavailableChoiceF(topic: TopicName, target: Target)(using
      Applicative[F]
  ): F[Option[(SerdeName, String)]] =
    unavailableChoice(topic, target).pure[F]

  /** The terminal case. Always present, and the reason no browse can fail on a decode. */
  def fallback: Serde[F]
}

/** A serde that has to be built — and torn down — per cluster.
  *
  * The built-ins are values and need none of this. A Schema-Registry serde owns an HTTP client and two
  * caches, so it is a `Resource`, and it may legitimately fail to build: a registry that is unreachable at
  * startup must not stop the service, it must produce a serde row the picker shows disabled with a reason
  * (ADR-032).
  *
  * That is why `create` returns `Resource[F, Either[String, Serde[F]]]` rather than `Resource[F, Serde[F]]`.
  * A `Left` is "configured, currently unusable, here is what to tell the user" — a state the type system
  * would otherwise force into either an exception or a silent absence, and the silent absence is the one
  * ADR-032 exists to prevent.
  *
  * `create` may be called more than once for one profile: [[ClusterSerdes]] calls it again, after a cooldown,
  * for a serde whose first build was a `Left`. Each call must therefore build afresh rather than hand back
  * state from an earlier attempt.
  */
trait SerdeFactory[F[_]] {
  def name: SerdeName
  def describe: SerdeDescription
  def create(profile: SerdeProfile): Resource[F, Either[String, Serde[F]]]
}

/** Everything the serde layer needs to know about a cluster.
  *
  * **Not `ClusterProfile`.** `ARCHITECTURE.md` §4.4 sketches `forCluster(profile: ClusterProfile)`, and that
  * signature cannot be written: `ClusterProfile` lives in `services/cluster`, `libs` may not depend on a
  * service (rule A5), and the whole point of `libs/serde` is that it is a library the message service uses
  * rather than a piece of the cluster service. This carries the three things resolution actually needs, and
  * the adapter that has a `ClusterProfile` in hand builds it — which is one function in one place, in the one
  * module that legitimately sees both.
  *
  * @param version
  *   the profile version this was built from. The registry keys its open registries on `(cluster, version)`
  *   so that a configuration edit rebuilds them and an unchanged profile does not.
  */
final case class SerdeProfile(
    cluster: ClusterId,
    version: Long,
    rules: SerdeResolution.Rules,
    properties: Map[String, String]
)

object SerdeProfile {

  /** A cluster with no serde configuration at all: the built-ins, and nothing else. */
  def unconfigured(cluster: ClusterId, version: Long): SerdeProfile =
    SerdeProfile(cluster, version, SerdeResolution.Rules.empty, Map.empty)

  given CanEqual[SerdeProfile, SerdeProfile] = CanEqual.derived
}

object ClusterSerdes {

  /** How long a configured serde that failed to build is left alone before it is built again.
    *
    * Thirty seconds, the Schema Registry's own subject-cache TTL: long enough that a registry which is down
    * is asked about twice a minute per cluster rather than once per record, short enough that a registry
    * which came back during a rolling deploy is decoding again before anybody has finished filing a ticket.
    */
  val DefaultRetryAfter: FiniteDuration = 30.seconds

  /** [[resource]] with the [[DefaultRetryAfter]] cooldown. */
  def resource[F[_]: Sync](
      profile: SerdeProfile,
      factories: List[SerdeFactory[F]]
  ): Resource[F, ClusterSerdes[F]] =
    resource[F](profile, factories, DefaultRetryAfter)

  /** The built-ins, plus whatever the factories could build, for one cluster.
    *
    * A factory that fails to build is not an error here. Its serde is left out of `all`, appears in `suggest`
    * marked unavailable with the reason it gave, `resolve` will not choose it implicitly, and asking for it
    * by name returns `KUI-SERDE-UNAVAILABLE`. The alternative — omitting it — leaves a user who configured
    * Avro staring at a picker with no Avro in it and no way to tell a typo from an outage.
    *
    * ==Recovery==
    *
    * Disabled is a state, not a verdict. A registry that was down while KUI started — a rolling deploy of
    * both is the ordinary way that happens — used to leave every Avro, Protobuf and JSON-Schema topic on the
    * fallback until KUI itself was restarted, because the one probe was the only one. Now every effectful
    * member first looks for a configured serde that has been down for at least `retryAfter`, and builds it
    * again:
    *
    *   - **One caller rebuilds.** The first caller to find the cooldown elapsed marks the serde as being
    *     rebuilt, atomically, and waits for its own attempt. Every other caller meanwhile is answered at once
    *     from the current state — the serde is still disabled, with the last reason — and never waits on
    *     somebody else's probe.
    *   - **A rebuild that works is swapped in** and used by the next call. A rebuild that fails again
    *     releases what it built straight away and records the new reason and the time, so the next attempt is
    *     a full cooldown later. A factory that throws is treated the same way, keeping the last reason.
    *   - **A cancelled rebuild never happened.** Its partial allocation is released and the serde goes back
    *     to the state it was claimed from, so the next caller tries again.
    *   - **What was swapped in is owned here.** Releasing this resource releases every rebuilt serde, and a
    *     rebuild that completes after that releases its own allocation instead of publishing it.
    *
    * A serde that built at startup is never rebuilt: once a registry has answered, a later outage is a
    * per-record decode failure with its own note, not a reason to tear the serde down.
    *
    * The common case — nothing disabled — costs every call one `Ref` read and nothing else, which matters
    * because the message service asks once per decoded record.
    *
    * @param retryAfter
    *   the cooldown between attempts at a serde that is down. Zero or negative retries on every call that
    *   finds no rebuild already in flight.
    */
  def resource[F[_]: Sync](
      profile: SerdeProfile,
      factories: List[SerdeFactory[F]],
      retryAfter: FiniteDuration
  ): Resource[F, ClusterSerdes[F]] =
    for {
      startup <- factories.traverse(factory => safeStartup(factory, profile).tupleLeft(factory))
      builtAt <- Resource.eval(Sync[F].monotonic)
      entries = startup.map((factory, built) => Entry.startup(factory, built, builtAt)).toVector
      initial = State[F](entries, BuiltinSerdes.all[F], retryAfter, closed = false)
      state <- Resource.make(Ref.of[F, State[F]](initial))(releaseRebuilt[F])
    } yield new Impl[F](profile, retryAfter, initial.view, state)

  /** Acquires one factory's serde at startup, isolating unexpected exceptions into a safe `Left` reason so a
    * throwing factory degrades to `Slot.Down` instead of failing the cluster's other serdes.
    *
    * Uses `Resource.suspend` + `Resource#attempt` so both synchronous throws from `factory.create(profile)`
    * and raised errors during acquisition are caught while partial inner allocations are still released and
    * fiber cancellation propagates normally.
    */
  private def safeStartup[F[_]: Sync](
      factory: SerdeFactory[F],
      profile: SerdeProfile
  ): Resource[F, Either[String, Serde[F]]] =
    Resource
      .suspend(Sync[F].delay(factory.create(profile)))
      .attempt
      .map {
        case Right(built) => built
        case Left(error) => Left(startupFailureReason(factory.name, error))
      }

  /** A safe user-facing reason when a factory throws instead of returning `Left`.
    *
    * Names only the serde and exception class — never `error.getMessage` — because an unexpected exception
    * from an HTTP client or parser may contain credentials, URLs, or payloads (ADR-023).
    */
  private def startupFailureReason(name: SerdeName, error: Throwable): String =
    s"the '${name.value}' serde failed to initialize (${Deserializers.exceptionName(error)})"

  /** A safe user-facing reason when a serde throws while building picker suggestions.
    *
    * Names only the serde and exception class — never `error.getMessage` — because an unexpected exception
    * from an HTTP client or parser may contain credentials, URLs, or payloads (ADR-023).
    */
  private def suggestFailureReason(name: SerdeName, error: Throwable): String =
    s"the '${name.value}' serde failed to inspect this topic (${Deserializers.exceptionName(error)})"

  private enum SuggestEntry[F[_]] {
    case Available(
        serde: Serde[F],
        description: String,
        schema: Option[SchemaDescription],
        parameters: List[SerdeParameter]
    )
    case Unavailable(suggestion: SerdeSuggestion)
    case Excluded()
  }

  /** What one configured serde is right now. */
  sealed private trait Slot[F[_]]

  private object Slot {

    /** Built and usable.
      *
      * @param release
      *   what releasing this `ClusterSerdes` runs for it. A no-op for a serde built at startup, whose
      *   allocation belongs to the enclosing `Resource`; the allocation itself for a serde swapped in by a
      *   rebuild, which nothing else owns.
      */
    final case class Ready[F[_]](serde: Serde[F], release: F[Unit]) extends Slot[F]

    /** Unusable for `reason`, since the attempt that ended at monotonic time `since`. */
    final case class Down[F[_]](reason: String, since: FiniteDuration) extends Slot[F]

    /** Unusable, and one caller is rebuilding it now. Everybody else is told `reason` and does not wait. */
    final case class Retrying[F[_]](reason: String) extends Slot[F]
  }

  /** One configured serde and its current state. */
  final private case class Entry[F[_]](factory: SerdeFactory[F], slot: Slot[F])

  private object Entry {

    /** The entry for a startup build. Its allocation belongs to the enclosing `Resource`, so a serde that
      * built has nothing of its own to release, and one that did not is due its first rebuild a cooldown
      * after `builtAt`.
      */
    def startup[F[_]: Applicative](
        factory: SerdeFactory[F],
        built: Either[String, Serde[F]],
        builtAt: FiniteDuration
    ): Entry[F] =
      Entry(
        factory,
        built.fold[Slot[F]](
          reason => Slot.Down(reason, builtAt),
          serde => Slot.Ready(serde, Applicative[F].unit)
        )
      )
  }

  /** Everything the effectful members read, precomputed once per state change rather than once per call.
    *
    * State changes are rare — a rebuild every cooldown at most — and calls are per record, so the lists, set
    * and map below are built when the state moves and only read afterwards.
    */
  final private case class View[F[_]](
      all: List[Serde[F]],
      usable: Set[SerdeName],
      unavailable: Map[SerdeName, String],
      disabled: List[SerdeSuggestion],
      nextRetryAt: Option[FiniteDuration]
  )

  private object View {

    def of[F[_]](
        entries: Vector[Entry[F]],
        builtIns: List[Serde[F]],
        retryAfter: FiniteDuration
    ): View[F] = {
      // Configured serdes first, then the built-ins. A serde an operator went to the trouble of configuring is
      // more likely to be the one they want than a primitive that is always there, so it sorts first in the
      // picker. `Fallback` is in neither list: it is where resolution ends, not something a user chooses.
      val all = entries.toList.collect { case Entry(_, Slot.Ready(serde, _)) => serde } ++ builtIns
      val down = entries.toList.flatMap(entry => reasonOf(entry.slot).map(reason => entry.factory -> reason))
      val nextRetryAt =
        entries
          .collect { case Entry(_, Slot.Down(_, since)) => since }
          .minOption
          .map(earliest => if retryAfter <= Duration.Zero then earliest else earliest + retryAfter)
      View(
        all = all,
        // Names that `resolve` may pick, which is not the same as names that exist: a configured serde
        // whose registry is down exists and cannot be picked.
        usable = all.map(_.name).toSet,
        unavailable = down.map((factory, reason) => factory.name -> reason).toMap,
        disabled = down.map((factory, reason) =>
          SerdeSuggestion(
            factory.name,
            factory.describe.description,
            preferred = false,
            schema = None,
            parameters = Nil,
            available = false,
            unavailableReason = Some(reason)
          )
        ),
        nextRetryAt = nextRetryAt
      )
    }

    private def reasonOf[F[_]](slot: Slot[F]): Option[String] =
      slot match {
        case Slot.Ready(_, _) => None
        case Slot.Down(reason, _) => Some(reason)
        case Slot.Retrying(reason) => Some(reason)
      }
  }

  /** The whole mutable part of a `ClusterSerdes`, behind one `Ref` so that every transition is atomic.
    *
    * @param closed
    *   set by the finalizer. A closed state starts no rebuild, and a rebuild that finishes after it releases
    *   its own allocation rather than publishing one nobody will release.
    */
  final private case class State[F[_]](
      entries: Vector[Entry[F]],
      builtIns: List[Serde[F]],
      retryAfter: FiniteDuration,
      closed: Boolean
  ) {

    val view: View[F] = View.of(entries, builtIns, retryAfter)

    def updated(index: Int, slot: Slot[F]): State[F] =
      copy(entries = entries.updated(index, entries(index).copy(slot = slot)))
  }

  /** A configured serde one caller has claimed to rebuild. */
  final private case class Claim[F[_]](index: Int, factory: SerdeFactory[F], previous: Slot.Down[F])

  /** The finalizer: closes the state, then releases every serde a rebuild swapped in, newest first.
    *
    * Every release runs even when an earlier one fails, and the first failure is raised afterwards — a
    * release that throws must not leak the ones after it, and must not be silently forgotten either.
    */
  private def releaseRebuilt[F[_]: Sync](state: Ref[F, State[F]]): F[Unit] =
    state
      .modify(current =>
        (
          current.copy(closed = true),
          current.entries.reverse.collect { case Entry(_, Slot.Ready(_, release)) => release }
        )
      )
      .flatMap(_.traverse(_.attempt))
      .flatMap(outcomes =>
        outcomes.collectFirst { case Left(error) => error }.traverse_(Sync[F].raiseError[Unit])
      )

  final private class Impl[F[_]](
      profile: SerdeProfile,
      retryAfter: FiniteDuration,
      startup: View[F],
      state: Ref[F, State[F]]
  )(using F: Sync[F])
      extends ClusterSerdes[F] {

    val fallback: Serde[F] = FallbackSerde[F]

    val all: List[Serde[F]] = startup.all

    override def allF(using Applicative[F]): F[List[Serde[F]]] = F.map(current)(_.all)

    def unavailableChoice(topic: TopicName, target: Target): Option[(SerdeName, String)] =
      unavailableIn(startup, topic, target)

    override def unavailableChoiceF(topic: TopicName, target: Target)(using
        Applicative[F]
    ): F[Option[(SerdeName, String)]] =
      F.map(current)(unavailableIn(_, topic, target))

    def resolve(
        topic: TopicName,
        target: Target,
        explicit: Option[SerdeName]
    ): F[Either[KuiError, Serde[F]]] =
      F.map(current) { view =>
        // An explicit choice of a serde that exists but cannot work now is its own answer, distinct from a
        // name nobody configured. MSG-029 renders it as a 503 *before* the stream starts, which is the
        // difference between "the schema registry is down" and a page of mojibake.
        explicit.flatMap(name => view.unavailable.get(name).map(name -> _)) match {
          case Some((name, reason)) =>
            Left(InfrastructureError.SerdeUnavailable(name.value, reason))
          case None =>
            SerdeResolution.resolve(profile.rules, view.usable, topic, target, explicit).flatMap { name =>
              view.all
                .find(_.name == name)
                .toRight(ApplicationError.Unsupported(s"the serde '${name.value}' is not available"))
            }
        }
      }

    def suggest(topic: TopicName, target: Target, use: SerdeUse): F[List[SerdeSuggestion]] =
      current.flatMap { view =>
        view.all.traverse(serde => inspectForSuggest(serde, topic, target, use)).map { entries =>
          val available = entries.collect { case SuggestEntry.Available(serde, _, _, _) => serde }
          val preferredName = preferred(available, topic, target)
          val rows = entries.collect {
            case SuggestEntry.Available(serde, description, schema, parameters) =>
              SerdeSuggestion(
                serde.name,
                description,
                preferred = preferredName.contains(serde.name),
                schema = schema,
                parameters = parameters,
                available = true,
                unavailableReason = None
              )
            case SuggestEntry.Unavailable(suggestion) => suggestion
          }
          view.disabled ++ rows
        }
      }

    private def unavailableIn(view: View[F], topic: TopicName, target: Target): Option[(SerdeName, String)] =
      if view.unavailable.isEmpty then None
      else
        SerdeResolution
          .configuredFor(profile.rules, topic, target)
          .flatMap(name => view.unavailable.get(name).map(name -> _))

    /** The serdes as they are now, after rebuilding any configured serde whose cooldown has run out. */
    private def current: F[View[F]] =
      state.get.flatMap { now =>
        if now.closed then F.pure(now.view)
        else
          now.view.nextRetryAt match {
            case None => F.pure(now.view)
            case Some(retryAt) =>
              F.monotonic.flatMap { at =>
                if retryAfter > Duration.Zero && at < retryAt then F.pure(now.view)
                else recovered(at)
              }
          }
      }

    private def recovered(at: FiniteDuration): F[View[F]] =
      F.uncancelable { poll =>
        state.modify(claim(_, at)).flatMap { (view, claims) =>
          if claims.isEmpty then F.pure(view)
          else rebuildAll(poll, claims) >> state.get.map(_.view)
        }
      }

    /** Marks every configured serde whose cooldown has elapsed as being rebuilt, and hands those to the
      * caller. A compare-and-set through `Ref.modify`, so two callers can never claim the same serde.
      */
    private def claim(current: State[F], at: FiniteDuration): (State[F], (View[F], List[Claim[F]])) =
      if current.closed then (current, (current.view, Nil))
      else {
        val due = current.entries.toList.zipWithIndex.collect {
          case (Entry(factory, down @ Slot.Down(_, since)), index) if at - since >= retryAfter =>
            Claim(index, factory, down)
        }
        if due.isEmpty then (current, (current.view, Nil))
        else {
          val next = due.foldLeft(current)((acc, claimed) =>
            acc.updated(claimed.index, Slot.Retrying(claimed.previous.reason))
          )
          (next, (next.view, due))
        }
      }

    private def rebuildAll(poll: Poll[F], remaining: List[Claim[F]]): F[Unit] =
      remaining match {
        case Nil => F.unit
        case head :: tail =>
          rebuildOne(poll, head, remaining) >> rebuildAll(poll, tail)
      }

    /** One attempt at building a claimed serde again while holding the remaining claimed slots.
      *
      * Only the acquire is cancelable. Once `allocated` has returned, the allocation is either published for
      * the finalizer or released here, with no gap in which a cancellation could drop it on the floor. On
      * cancellation, every claim in `remaining` still in `Slot.Retrying` is atomically restored to its
      * previous `Slot.Down` so no slot is wedged.
      */
    private def rebuildOne(poll: Poll[F], claimed: Claim[F], remaining: List[Claim[F]]): F[Unit] =
      poll(F.defer(claimed.factory.create(profile).allocated)).attempt
        .onCancel(restoreRemaining(remaining))
        .flatMap {
          case Right((Right(serde), release)) => install(claimed.index, serde, release)
          case Right((Left(reason), release)) => release.attempt.void >> markDown(claimed.index, reason)
          // A factory is meant to answer `Left`, not throw. One that throws anyway has said nothing new
          // about the service behind it, so the reason the user already has is the honest one to keep.
          case Left(_) => markDown(claimed.index, claimed.previous.reason)
        }

    private def restoreRemaining(remaining: List[Claim[F]]): F[Unit] =
      state.update { now =>
        remaining.foldLeft(now) { (acc, claimed) =>
          acc.entries(claimed.index).slot match {
            case Slot.Retrying(_) => acc.updated(claimed.index, claimed.previous)
            case _ => acc
          }
        }
      }

    private def install(index: Int, serde: Serde[F], release: F[Unit]): F[Unit] =
      state.modify { now =>
        // Closed while this was building: nobody will ever release a published allocation, so this does.
        if now.closed then (now, release.attempt.void)
        else (now.updated(index, Slot.Ready(serde, release)), F.unit)
      }.flatten

    private def markDown(index: Int, reason: String): F[Unit] =
      F.monotonic.flatMap(at => state.update(_.updated(index, Slot.Down(reason, at))))

    /** Exactly one row is marked preferred, or none is.
      *
      * "Or none" matters: two preferred rows is a picker with two highlighted options and no way for the user
      * to tell which one the product actually chose, and marking one arbitrarily when nothing prefers the
      * topic would be a recommendation KUI cannot justify. What resolution would pick is the honest answer,
      * so that is what is marked.
      */
    private def preferred(capable: List[Serde[F]], topic: TopicName, target: Target): Option[SerdeName] =
      SerdeResolution
        .resolve(profile.rules, capable.map(_.name).toSet, topic, target, None)
        .toOption
        .filter(name => capable.exists(_.name == name))

    /** Inspects one serde for the picker, isolating failures into an unavailable row so one broken candidate
      * cannot abort the entire picker while fiber cancellation still propagates normally.
      */
    private def inspectForSuggest(
        serde: Serde[F],
        topic: TopicName,
        target: Target,
        use: SerdeUse
    ): F[SuggestEntry[F]] =
      F.defer {
        use match {
          case SerdeUse.Deserialize => serde.canDeserialize(topic, target)
          case SerdeUse.Serialize => serde.canSerialize(topic, target)
        }
      }.flatMap {
        case false => F.pure(SuggestEntry.Excluded[F](): SuggestEntry[F])
        case true =>
          for {
            schema <- F.defer(serde.schema(topic, target))
            parameters <- F.defer(serde.parameters(topic, target))
            description <- F.delay(serde.describe.description)
          } yield SuggestEntry.Available(serde, description, schema, parameters): SuggestEntry[F]
      }.handleError(error => SuggestEntry.Unavailable(unavailableRow(serde, error)))

    private def unavailableRow(serde: Serde[F], error: Throwable): SerdeSuggestion = {
      val description = Either.catchNonFatal(serde.describe.description).getOrElse("")
      SerdeSuggestion(
        serde.name,
        description,
        preferred = false,
        schema = None,
        parameters = Nil,
        available = false,
        unavailableReason = Some(suggestFailureReason(serde.name, error))
      )
    }
  }
}
