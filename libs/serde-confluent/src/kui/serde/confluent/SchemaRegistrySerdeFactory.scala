package kui.serde.confluent

import cats.effect.syntax.all.*
import cats.effect.{Async, Outcome, Resource}
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger
import sttp.client4.Backend

import kui.cache.{BoundedCache, CacheMetrics, TypedBoundedCache}
import kui.http.upstream.{UpstreamClient, UpstreamCredentials}
import kui.kernel.ServiceId
import kui.observability.Telemetry
import kui.serde.{Serde, SerdeDescription, SerdeFactory, SerdeName, SerdeProfile}

/** The `SerdeFactory` seam of `libs/serde`, filled in.
  *
  * `ClusterSerdes.SerdeFactory` returns `Resource[F, Either[String, Serde[F]]]`, and that signature is the
  * entire contract this file has to honour. A registry that is unreachable when a cluster is built must not
  * stop the cluster being built: it must produce a `Left` carrying a sentence, so that `ClusterSerdes` shows
  * the picker a disabled `SchemaRegistry` row explaining itself (ADR-032), and so that asking for the serde
  * by name returns `KUI-SERDE-UNAVAILABLE` rather than silently falling through to `Fallback`.
  *
  * ==Why the probe==
  *
  * `create` does not merely build a client; it asks the registry one question and waits for the answer. That
  * is what turns "configured" into "working", and it is the difference between a picker that tells an
  * operator their registry URL has a typo in it and one that looks fine until the first record fails to
  * decode. The cost is one HTTP call per cluster per profile version, bounded by the upstream's own timeout.
  *
  * A `Left` is not final. `ClusterSerdes` calls `create` again for a serde that failed to build, at most once
  * per `ClusterSerdes.DefaultRetryAfter` and only while somebody is asking for serdes, so a registry that was
  * down while KUI started is probed — and, once it answers, used — without a restart. Each call builds a
  * fresh client and fresh caches, so a retry never inherits an open circuit from the attempt before it.
  *
  * ==What the probe asks==
  *
  * The latest version of a subject that is not expected to exist. A registry that is up answers 404, which is
  * a successful call; a registry that is down, misconfigured or rejecting KUI's credentials fails, and the
  * failure is what the disabled row shows. Asking for something absent rather than listing every subject is
  * deliberate: a registry with forty thousand subjects should not be made to enumerate them so that KUI can
  * find out it is awake.
  */
object SchemaRegistrySerdeFactory {

  /** The subject the probe asks about. Nothing may ever register it; the 404 *is* the healthy answer. */
  val ProbeSubject: String = "kui-schema-registry-probe-subject"

  /** @param underlying
    *   the raw HTTP transport. Supplied rather than constructed so that a suite can hand in a stub backend
    *   and exercise the whole assembly - probe, caches, decode - without a socket, exactly as
    *   `SttpServiceClient` does.
    */
  def apply[F[_]: Async](
      config: SchemaRegistryConfig,
      underlying: Backend[F],
      telemetry: Telemetry[F],
      service: ServiceId,
      logger: StructuredLogger[F],
      metrics: CacheMetrics[F]
  ): SerdeFactory[F] =
    SchemaRegistry.credentialsFor[F](config.auth) match {
      case Right(credentials) =>
        withCredentials[F](config, credentials, underlying, telemetry, service, logger, metrics)
      case Left(error) =>
        new SerdeFactory[F] {
          val name: SerdeName = SerdeName.SchemaRegistry
          val describe: SerdeDescription = SchemaRegistrySerde.Description
          def create(profile: SerdeProfile): Resource[F, Either[String, Serde[F]]] =
            Resource.pure(Left(error.message))
        }
    }

  /** Builds a Schema Registry serde factory using a caller-owned [[UpstreamCredentials]] seam (such as OAuth
    * client credentials) instead of static [[SchemaRegistryConfig.auth]].
    */
  def withCredentials[F[_]: Async](
      config: SchemaRegistryConfig,
      credentials: UpstreamCredentials[F],
      underlying: Backend[F],
      telemetry: Telemetry[F],
      service: ServiceId,
      logger: StructuredLogger[F],
      metrics: CacheMetrics[F]
  ): SerdeFactory[F] = new Impl[F](config, credentials, underlying, telemetry, service, logger, metrics)

  final private class Impl[F[_]: Async](
      config: SchemaRegistryConfig,
      credentials: UpstreamCredentials[F],
      underlying: Backend[F],
      telemetry: Telemetry[F],
      service: ServiceId,
      logger: StructuredLogger[F],
      metrics: CacheMetrics[F]
  ) extends SerdeFactory[F] {

    val name: SerdeName = SerdeName.SchemaRegistry

    val describe: SerdeDescription = SchemaRegistrySerde.Description

    def create(profile: SerdeProfile): Resource[F, Either[String, Serde[F]]] =
      assemble(
        acquireRegistry = for {
          upstream <- UpstreamClient.resource[F](config.upstream, underlying, telemetry, service, logger)
          // The first URL only decides how the path is joined; which host a request actually goes to is the
          // resilient backend's decision, because failover may send it to the second address (CL-008).
          direct = SchemaRegistry.httpWithCredentials[F](upstream.backend, config.urls.head, credentials)
          cached <- CachingSchemaRegistry.resource[F](direct, config, profile.cluster, metrics)
        } yield cached,
        acquireParsed = BoundedCache.makeEither[F, java.lang.Integer, String, ParsedSchema](
          "serde.registry.parsed",
          profile.cluster,
          config.schemaCacheSize,
          ttl = None,
          metrics
        )
      )
  }

  /** Probes the registry before allocating the parsed-schema cache, releasing the upstream client and
    * registry caches immediately when the probe returns `Left`, errors, or is cancelled so a failed startup
    * build never leaks resources for the lifetime of `ClusterSerdes`.
    */
  private[confluent] def assemble[F[_]: Async](
      acquireRegistry: Resource[F, SchemaRegistry[F]],
      acquireParsed: Resource[F, TypedBoundedCache[F, java.lang.Integer, String, ParsedSchema]]
  ): Resource[F, Either[String, Serde[F]]] =
    Resource.applyFull[F, Either[String, Serde[F]]] { poll =>
      acquireRegistry.allocatedCase.flatMap { (cached, releaseRegistry) =>
        poll(probe(cached))
          .guaranteeCase {
            case Outcome.Succeeded(_) => Async[F].unit
            case Outcome.Errored(error) => releaseRegistry(Resource.ExitCase.Errored(error))
            case Outcome.Canceled() => releaseRegistry(Resource.ExitCase.Canceled)
          }
          .flatMap {
            case Left(reason) =>
              releaseRegistry(Resource.ExitCase.Succeeded)
                .as((Left(reason), (_: Resource.ExitCase) => Async[F].unit))
            case Right(()) =>
              acquireParsed.allocatedCase
                .guaranteeCase {
                  case Outcome.Succeeded(_) => Async[F].unit
                  case Outcome.Errored(error) => releaseRegistry(Resource.ExitCase.Errored(error))
                  case Outcome.Canceled() => releaseRegistry(Resource.ExitCase.Canceled)
                }
                .map { (parsed, releaseParsed) =>
                  val releaseAll: Resource.ExitCase => F[Unit] =
                    exitCase => releaseParsed(exitCase).guarantee(releaseRegistry(exitCase))
                  (Right(SchemaRegistrySerde[F](cached, parsed)), releaseAll)
                }
          }
      }
    }

  /** `Right` when the registry answered anything at all, `Left` with a sentence when it did not.
    *
    * A 404 for a subject nobody registered is an answer and therefore a success — `latestForSubject` returns
    * `Right(None)` for it. Only a transport failure, a timeout, an authentication rejection or a 5xx becomes
    * a `Left`, and the sentence is the `KuiError`'s own display message, which is already written for a
    * person and already free of credentials and stack traces.
    *
    * It is used *unadorned*. This used to prefix it with "the schema registry could not be reached: ", which
    * produced "the schema registry could not be reached: schema-registry could not be reached" on the two
    * screens that show it, and would have been wrong outright for the failures that are not unreachability.
    * Both call sites — the picker's disabled row and the note on a record — already say which serde this is
    * about, so the reason only has to say what went wrong.
    */
  private def probe[F[_]: Async](registry: SchemaRegistry[F]): F[Either[String, Unit]] =
    registry
      .latestForSubject(ProbeSubject)
      .map(_.void.leftMap(_.message))
}
