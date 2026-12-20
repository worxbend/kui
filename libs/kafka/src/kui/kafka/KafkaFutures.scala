package kui.kafka

import java.util.concurrent.{CompletionException, ExecutionException}

import scala.annotation.tailrec
import scala.util.control.NonFatal

import cats.effect.{Async, Resource}
import cats.syntax.all.*
import org.apache.kafka.common.KafkaFuture

/** The bridge from Kafka's own future to a cats-effect one.
  *
  * Two things go wrong if this is written at a call site, and both are recorded in
  * `research/kafka/admin-capabilities.md` §0.
  *
  * A `KafkaFuture` completes exceptionally with a `CompletionException` or an `ExecutionException` wrapping
  * the error that matters. Code that matches on the thrown type therefore matches the wrapper, misses every
  * specific case, and falls through to a generic branch — which is how "you are not authorized for that
  * topic" becomes "something went wrong".
  *
  * And every completion callback runs on the admin client's single network thread. Anything KUI does there —
  * a metric, a log line, a `flatMap` that happens to block — stalls every other in-flight request on that
  * connection until `request.timeout.ms` fires.
  */
object KafkaFutures {

  /** Issues the request and completes when the future does, with the cause unwrapped and execution back on
    * the effect runtime rather than on Kafka's I/O thread.
    *
    * Cancelling the resulting effect cancels the `KafkaFuture`, so a caller that gave up does not leave a
    * request holding a slot on that single thread.
    */
  def fromFuture[F[_]: Async, A](make: F[KafkaFuture[A]]): F[A] =
    Resource
      .makeCase(make) {
        case (_, Resource.ExitCase.Succeeded) => Async[F].unit
        case (future, Resource.ExitCase.Errored(_) | Resource.ExitCase.Canceled) =>
          cancelIfPending(future)
      }
      .use { future =>
        Async[F].async[A] { callback =>
          Async[F].delay {
            // `whenComplete` returns a new future; the callback is registered on `future` itself,
            // which is the one cancellation has to reach.
            val _ = future.whenComplete { (value, failure) =>
              Option(failure) match {
                case Some(thrown) => callback(Left(unwrap(thrown)))
                case None => callback(Right(value))
              }
            }

            // The finaliser cats-effect runs if the fiber is cancelled while the future is pending.
            Some(cancelIfPending(future))
          }
        }
      }

  /** As `fromFuture`, but a `null` result becomes `None` rather than a `NullPointerException` three frames
    * away.
    *
    * Kafka returns `null` for a missing committed offset and for the controller during a KRaft failover. Both
    * are normal states of a healthy cluster, not errors.
    */
  def fromNullableFuture[F[_]: Async, A](make: F[KafkaFuture[A]]): F[Option[A]] =
    fromFuture(make).map(Option(_))

  /** Acquires a Kafka Admin result carrying one or more `KafkaFuture`s and runs `use`, cancelling every
    * pending future from `pending(result)` if `use` fails or is cancelled.
    *
    * [[fromFuture]] cancels only the single future currently being awaited. Multi-key Admin RPCs allocate up
    * to hundreds of `KafkaFuture`s up front and traverse them with bounded concurrency; without a
    * batch-scoped cancellation bracket, an early non-suppressible failure or fiber cancellation leaves
    * unawaited sibling futures pending on the `AdminClient`'s single I/O thread.
    */
  def withPending[F[_]: Async, R, A](
      acquire: F[R],
      pending: R => Iterable[KafkaFuture[?]]
  )(use: R => F[A]): F[A] =
    Resource
      .makeCase(acquire) {
        case (_, Resource.ExitCase.Succeeded) => Async[F].unit
        case (acquired, Resource.ExitCase.Errored(_) | Resource.ExitCase.Canceled) =>
          cancelPending(pending(acquired))
      }
      .use(use)

  private def cancelIfPending[F[_]: Async](future: KafkaFuture[?]): F[Unit] =
    Async[F].delay(cancelOne(future))

  private def cancelPending[F[_]: Async](futures: => Iterable[KafkaFuture[?]]): F[Unit] =
    Async[F].delay {
      try Option(futures).foreach(_.foreach(cancelOne))
      catch { case NonFatal(_) => () }
    }

  private def cancelOne(future: KafkaFuture[?]): Unit =
    Option(future).foreach { current =>
      try
        if !current.isDone then {
          val _ = current.cancel(true)
        }
      catch {
        case NonFatal(_) => ()
      }
    }

  /** Unwraps `CompletionException` and `ExecutionException`, repeatedly, down to the first cause that is
    * neither.
    *
    * Public because `KafkaErrorMapper` (KAFKA-005) and `AdminInvalidation` both classify the unwrapped
    * throwable, and a classification applied to the wrapper classifies nothing.
    */
  @tailrec
  def unwrap(t: Throwable): Throwable = t match {
    case wrapper @ (_: CompletionException | _: ExecutionException) =>
      Option(wrapper.getCause) match {
        case Some(cause) => unwrap(cause)
        // A wrapper with no cause is all the information there is; returning it beats returning
        // nothing.
        case None => wrapper
      }
    case other => other
  }
}
