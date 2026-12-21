package kui.kafka.auth

import cats.effect.syntax.all.*
import cats.effect.{Async, Outcome, Resource}
import cats.syntax.all.*
import fs2.io.file.Files
import org.typelevel.log4cats.Logger

import kui.kernel.cluster.{ClientProperties, ClusterConnection}
import kui.kernel.error.KuiError

/** Check, materialize, render — the one entry point every client factory in `libs/kafka` uses.
  *
  * It is a `Resource` because the properties are only valid while the materialized files exist. A
  * `ClientProperties` value that outlived its truststore would name a path that is no longer there, and the
  * SSL error a Kafka client then produces names the file rather than the mistake.
  *
  * The order is check, then materialize, then render, and it is deliberate: a deployment that configured AWS
  * MSK IAM without the library fails before a private key has been written to any filesystem.
  */
object ConnectionProperties {

  def resource[F[_]: {Async, Files}](
      connection: ClusterConnection,
      purpose: ClientPurpose,
      clientId: String,
      log: Option[Logger[F]] = None
  ): Resource[F, Either[KuiError, ClientProperties]] =
    Resource
      .eval(checkClasspath(connection))
      .flatMap {
        case Left(error) => Resource.pure[F, Either[KuiError, ClientProperties]](Left(error))
        case Right(()) =>
          Resource.applyFull[F, Either[KuiError, ClientProperties]] { poll =>
            KeyStoreMaterializer.resource[F](connection).allocatedCase.flatMap {
              (materializedResult, releaseMaterialized) =>
                materializedResult match {
                  case Left(error) =>
                    releaseMaterialized(Resource.ExitCase.Succeeded)
                      .as((Left(error), (_: Resource.ExitCase) => Async[F].unit))
                  case Right(materialized) =>
                    renderWith(connection, purpose, clientId, materialized) match {
                      case Left(error) =>
                        releaseMaterialized(Resource.ExitCase.Succeeded)
                          .as((Left(error), (_: Resource.ExitCase) => Async[F].unit))
                      case Right(properties) =>
                        poll(report(connection, materialized, properties, log))
                          .guaranteeCase {
                            case Outcome.Succeeded(_) => Async[F].unit
                            case Outcome.Errored(error) =>
                              releaseMaterialized(Resource.ExitCase.Errored(error))
                            case Outcome.Canceled() =>
                              releaseMaterialized(Resource.ExitCase.Canceled)
                          }
                          .as((Right(properties), releaseMaterialized))
                    }
                }
            }
          }
      }

  /** Every SASL mechanism the connection uses has its classes on this classpath. */
  private def checkClasspath[F[_]: Async](
      connection: ClusterConnection
  ): F[Either[KuiError, Unit]] =
    connection.security.saslMechanism.fold(Async[F].pure(Right(())))(
      CloudHandlers.check[F](connection.id, _)
    )

  private def renderWith(
      connection: ClusterConnection,
      purpose: ClientPurpose,
      clientId: String,
      materialized: Map[ClientPropertyRenderer.StoreRole, String]
  ): Either[KuiError, ClientProperties] =
    ClientPropertyRenderer
      .render(connection, purpose, clientId, materialized)
      .left
      // Every bad field, not the first: this error reaches CFGOP-001's accumulator, and the
      // milestone's exit criteria require a startup message that names all of them at once.
      .map(ClientPropertyRenderer.validationToInvariantViolation)

  /** The two lines an operator needs when a handshake fails, and nothing else.
    *
    * The paths are safe to print — they are directories KUI created — and they are the first thing to look at
    * when a Kafka client reports a truststore it could not read. The warning is here because turning
    * certificate hostname checking off is a decision that should appear in the log of every process that made
    * it, not only in the configuration file of the person who made it.
    */
  private def report[F[_]: Async](
      connection: ClusterConnection,
      materialized: Map[ClientPropertyRenderer.StoreRole, String],
      properties: ClientProperties,
      log: Option[Logger[F]]
  ): F[Unit] =
    log.fold(Async[F].unit) { logger =>
      val materializations = materialized.toList.sortBy(_._1.toString).traverse_ { (role, path) =>
        logger.info(
          s"materialized ${role.toString.toLowerCase(java.util.Locale.ROOT)} for cluster " +
            s"${connection.id.value} at $path"
        )
      }

      val hostnameVerificationDisabled =
        connection.security.tlsConfig.exists(!_.verifyHostname) ||
          properties.get("ssl.endpoint.identification.algorithm").exists(_.unsafeValue.trim.isEmpty)

      val hostnameWarning =
        if hostnameVerificationDisabled then
          logger.warn(s"hostname verification is disabled for cluster ${connection.id.value}")
        else Async[F].unit

      materializations >> hostnameWarning
    }
}
