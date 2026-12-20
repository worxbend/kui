package kui.identity.infrastructure

import cats.effect.kernel.{Async, Deferred, Outcome, Ref, Resource}
import cats.effect.std.Supervisor
import cats.effect.syntax.all.*
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.kernel.error.KuiError

/** Single-flight cache and shutdown coordinator shared by OIDC discovery and JWKS fetching.
  *
  * Encapsulates the `closed`-gate shutdown, atomic `Ref` + `Deferred` coalescing, `Supervisor.supervise`, and
  * `Outcome` handling once so callers only supply their cache-planning predicate and result transition.
  */
final private[infrastructure] class OidcSingleFlight[F[_]: Async, S, V] private (
    state: Ref[F, OidcSingleFlight.State[F, S, V]],
    supervisor: Supervisor[F],
    operationLabel: String,
    unreachableError: KuiError,
    logger: StructuredLogger[F]
) {
  import OidcSingleFlight.{Plan, Resolution, Step}

  def resolve(
      plan: (S, Boolean) => Plan[S, V]
  )(fetch: F[Either[KuiError, V]])(
      onComplete: Either[KuiError, V] => F[S => S]
  ): F[Either[KuiError, Resolution[V]]] =
    Async[F].uncancelable { poll =>
      Deferred[F, Either[KuiError, V]].flatMap { candidate =>
        state
          .modify[Step[F, V]] { current =>
            if current.closed then (current, Step.Closed[F, V]())
            else
              plan(current.snapshot, current.inFlight.isDefined) match {
                case Plan.Serve(value) => (current, Step.Serve[F, V](value))
                case Plan.Coalesce(onStart) =>
                  current.inFlight match {
                    case Some(running) => (current, Step.Await[F, V](running))
                    case None =>
                      (
                        current.copy(snapshot = onStart(current.snapshot), inFlight = Some(candidate)),
                        Step.Fetch[F, V](candidate)
                      )
                  }
              }
          }
          .flatMap {
            case Step.Closed() => unreachableError.asLeft[Resolution[V]].pure[F]
            case Step.Serve(value) => Resolution.Cached(value).asRight[KuiError].pure[F]
            case Step.Await(running) => poll(running.get).map(_.map(Resolution.Fresh(_)))
            case Step.Fetch(mine) =>
              startFetch(mine, fetch, onComplete) >>
                poll(mine.get).map(_.map(Resolution.Fresh(_)))
          }
      }
    }

  private def isActiveGate(
      current: OidcSingleFlight.State[F, S, V],
      gate: Deferred[F, Either[KuiError, V]]
  ): Boolean =
    !current.closed && current.inFlight.exists(_ eq gate)

  private def startFetch(
      gate: Deferred[F, Either[KuiError, V]],
      fetch: F[Either[KuiError, V]],
      onComplete: Either[KuiError, V] => F[S => S]
  ): F[Unit] =
    state.get.flatMap { current =>
      if !isActiveGate(current, gate) then gate.complete(unreachableError.asLeft).void
      else
        supervisor
          .supervise(runFetch(gate, fetch, onComplete))
          .void
          .handleErrorWith(error =>
            logUnexpectedError(s"identity: failed to start OIDC $operationLabel", error) >>
              complete(gate, unreachableError.asLeft, onComplete)
          )
    }

  private def runFetch(
      gate: Deferred[F, Either[KuiError, V]],
      fetch: F[Either[KuiError, V]],
      onComplete: Either[KuiError, V] => F[S => S]
  ): F[Unit] =
    Async[F].uncancelable { poll =>
      state.get.flatMap { current =>
        if !isActiveGate(current, gate) then gate.complete(unreachableError.asLeft).void
        else
          poll(Async[F].defer(fetch)).guaranteeCase {
            case Outcome.Succeeded(result) => result.flatMap(complete(gate, _, onComplete))
            case Outcome.Errored(error) =>
              logUnexpectedError(s"identity: OIDC $operationLabel failed unexpectedly", error) >>
                complete(gate, unreachableError.asLeft, onComplete)
            case Outcome.Canceled() => complete(gate, unreachableError.asLeft, onComplete)
          }.void
      }
    }

  private def complete(
      gate: Deferred[F, Either[KuiError, V]],
      result: Either[KuiError, V],
      onComplete: Either[KuiError, V] => F[S => S]
  ): F[Unit] =
    onComplete(result).attempt
      .flatMap {
        case Right(updateSnapshot) =>
          state.update { current =>
            if !isActiveGate(current, gate) then current
            else current.copy(snapshot = updateSnapshot(current.snapshot), inFlight = None)
          }
        case Left(_) =>
          state.update { current =>
            if !isActiveGate(current, gate) then current
            else current.copy(inFlight = None)
          }
      }
      .guarantee(gate.complete(result).void)

  private def logUnexpectedError(message: String, error: Throwable): F[Unit] =
    Async[F].defer(logger.error(error)(message)).handleError(_ => ())
}

private[infrastructure] object OidcSingleFlight {

  final private case class State[F[_], S, V](
      snapshot: S,
      inFlight: Option[Deferred[F, Either[KuiError, V]]],
      closed: Boolean = false
  )

  sealed private trait Step[F[_], V]

  private object Step {
    final case class Closed[F[_], V]() extends Step[F, V]
    final case class Serve[F[_], V](value: V) extends Step[F, V]
    final case class Await[F[_], V](running: Deferred[F, Either[KuiError, V]]) extends Step[F, V]
    final case class Fetch[F[_], V](gate: Deferred[F, Either[KuiError, V]]) extends Step[F, V]
  }

  enum Plan[S, V] {
    case Serve(value: V)
    case Coalesce(onStart: S => S = identity[S])
  }

  enum Resolution[V] {
    def value: V

    case Cached(value: V)
    case Fresh(value: V)
  }

  def resource[F[_]: Async, S, V](
      initial: S,
      supervisor: Supervisor[F],
      operationLabel: String,
      unreachableError: KuiError,
      logger: StructuredLogger[F]
  ): Resource[F, OidcSingleFlight[F, S, V]] =
    for {
      state <- Resource.eval(Ref.of[F, State[F, S, V]](State(initial, None)))
      _ <- Resource.onFinalize {
        state
          .modify(current => (current.copy(inFlight = None, closed = true), current.inFlight))
          .flatMap(_.traverse_(_.complete(Left(unreachableError)).void))
      }
    } yield new OidcSingleFlight[F, S, V](state, supervisor, operationLabel, unreachableError, logger)
}
