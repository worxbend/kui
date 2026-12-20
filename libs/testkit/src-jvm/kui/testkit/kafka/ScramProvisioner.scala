package kui.testkit.kafka

import java.time.Duration

import scala.annotation.tailrec
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*
import scala.util.Try

import cats.effect.syntax.all.*
import cats.effect.{Async, Resource}
import cats.syntax.all.*
import org.apache.kafka.clients.admin.{
  Admin,
  ScramCredentialInfo,
  ScramMechanism,
  UserScramCredentialAlteration,
  UserScramCredentialUpsertion
}
import org.apache.kafka.common.KafkaFuture
import org.apache.kafka.common.errors.{
  AuthenticationException,
  AuthorizationException,
  InvalidRequestException,
  UnsupportedVersionException
}

/** Creates the SCRAM user the SASL fixture authenticates as, on a broker that is already running.
  *
  * ==Why not `kafka-storage.sh format --add-scram`==
  *
  * The other way to get a SCRAM user is to write it into the storage directory before the broker starts,
  * which means overriding the image's entrypoint and formatting the log directory by hand. That couples the
  * fixture to one image's internal layout and breaks on any change to it. `Admin.alterUserScramCredentials`
  * has existed since Kafka 2.7 — below ADR-030's 2.8 floor — is plain Java, and needs no `docker exec`.
  *
  * ==The cost, stated plainly==
  *
  * Creating a user over the network means having a way in before any user exists, so the client listener also
  * offers `PLAIN` with one bootstrap account. That does not weaken what the SASL mode demonstrates. The
  * property being asserted is that **a client presenting no credentials at all is refused**, which is what
  * distinguishes a secured broker from an open one. "Exactly one mechanism is enabled" is a different claim,
  * and not one KUI makes.
  */
object ScramProvisioner {

  /** Bounded, because a broker that has logged `Kafka Server started` may still be a moment away from
    * answering, and a provisioning step that waits forever is indistinguishable from a hung test.
    */
  private val Attempts: Int = 20
  private val RetryDelay: FiniteDuration = 500.millis
  private val MaxCauseDepth: Int = 16
  private[kafka] val CloseTimeout: Duration = Duration.ofSeconds(5)
  private[kafka] val ProvisionTimeout: FiniteDuration = 30.seconds

  def create[F[_]: Async](bootstrap: String, admin: ScramCredentials, user: ScramCredentials): F[Unit] = {
    val properties = Map(
      "bootstrap.servers" -> bootstrap,
      "security.protocol" -> "SASL_PLAINTEXT",
      "sasl.mechanism" -> "PLAIN",
      "request.timeout.ms" -> "10000",
      "default.api.timeout.ms" -> "10000",
      "sasl.jaas.config" ->
        ("org.apache.kafka.common.security.plain.PlainLoginModule required " +
          s"""username="${admin.username}" password="${admin.password}";""")
    )

    val adminResource = Resource.make(
      Async[F].blocking(Admin.create(properties.map((key, value) => key -> (value: Object)).asJava))
    )(closeAdmin[F])

    provisionWith(adminResource, user, Attempts, RetryDelay, ProvisionTimeout)
  }

  private[kafka] def closeAdmin[F[_]: Async](client: Admin): F[Unit] =
    Async[F].blocking(client.close(CloseTimeout))

  private[kafka] def provisionWith[F[_]: Async](
      adminResource: Resource[F, Admin],
      user: ScramCredentials,
      attempts: Int,
      retryDelay: FiniteDuration,
      timeout: FiniteDuration = ProvisionTimeout
  ): F[Unit] = {
    val upsert: UserScramCredentialAlteration = UserScramCredentialUpsertion(
      user.username,
      ScramCredentialInfo(ScramMechanism.SCRAM_SHA_512, 4096),
      user.password
    )

    adminResource
      .use { client =>
        retrying(attempts, retryDelay) {
          Resource
            .makeCase(Async[F].delay(client.alterUserScramCredentials(List(upsert).asJava))) {
              case (_, Resource.ExitCase.Succeeded) => Async[F].unit
              case (result, Resource.ExitCase.Errored(_) | Resource.ExitCase.Canceled) =>
                Async[F].delay {
                  Option(result).foreach { active =>
                    val perUser =
                      Try(Option(active.values()).toList.flatMap(_.values().asScala)).getOrElse(Nil)
                    perUser.foreach(cancelQuietly)
                    Try(Option(active.all())).toOption.flatten.foreach(cancelQuietly)
                  }
                }
            }
            .use(result => awaitVoid(Async[F].delay(result.all())))
        }
      }
      .timeout(timeout)
  }

  private[kafka] def awaitVoid[F[_]: Async](make: F[KafkaFuture[Void]]): F[Unit] =
    Async[F].uncancelable { poll =>
      make.flatMap { future =>
        poll(awaitFuture(future)).onCancel(Async[F].delay(cancelQuietly(future)))
      }
    }

  private def awaitFuture[F[_]: Async](future: KafkaFuture[Void]): F[Unit] =
    Async[F].async[Unit] { callback =>
      Async[F].delay {
        val _ = future.whenComplete { (_, failure) =>
          Option(failure) match {
            case Some(thrown) => callback(Left(thrown))
            case None => callback(Right(()))
          }
        }

        Some(Async[F].delay(cancelQuietly(future)))
      }
    }

  private def cancelQuietly(future: KafkaFuture[?]): Unit =
    Option(future).foreach { current =>
      val _ = Try {
        if !current.isDone then {
          val _ = current.cancel(true)
        }
      }
    }

  /** One retry loop, written out rather than pulled in, because the only thing being retried is "the broker
    * is not quite listening yet" and the only sensible response to the last failure is to let it out.
    * Permanent Kafka auth/protocol/request errors fail fast without sleeping.
    */
  private def retrying[F[_]: Async](attempts: Int, retryDelay: FiniteDuration)(action: F[Unit]): F[Unit] =
    action.handleErrorWith { error =>
      if attempts <= 1 || isPermanentError(error) then Async[F].raiseError(error)
      else Async[F].sleep(retryDelay) *> retrying(attempts - 1, retryDelay)(action)
    }

  private[kafka] def isPermanentError(error: Throwable): Boolean = {
    @tailrec
    def loop(current: Throwable, remaining: Int): Boolean =
      current match {
        case _: AuthenticationException | _: AuthorizationException | _: InvalidRequestException |
            _: UnsupportedVersionException =>
          true
        case _ if remaining <= 0 => false
        case _ =>
          Option(current.getCause) match {
            case Some(cause) if cause ne current => loop(cause, remaining - 1)
            case _ => false
          }
      }

    loop(error, MaxCauseDepth)
  }
}
