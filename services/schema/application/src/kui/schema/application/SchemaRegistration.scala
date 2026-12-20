package kui.schema.application

import cats.effect.kernel.Temporal
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.kernel.error.KuiError
import kui.kernel.{ClusterId, Subject}
import kui.schema.domain.*
import kui.security.Principal
import kui.security.audit.{AuditSink, MutationKind}

/** Registering a schema under a subject: the only thing KUI does that adds to a registry's contents.
  *
  * ==Why this is an endpoint of this service and not a fold in the gateway==
  *
  * Everything a registration needs is here. The registry client with its breaker, its bulkhead and its
  * credentials is this service's; the read-only flag is on this service's own cluster profile; the schema
  * text has to be validated against a bound before it is forwarded, and the bound is this service's. A
  * gateway fold would have to be given all four, and the gateway does not decode service request bodies at
  * all (`NameSource.RequestBody`) — it proxies them. `SchemaMutationEndpoints` is already in
  * `ServiceContracts.byService`, so publishing the write here gives the gateway its public route with no
  * gateway change.
  *
  * ==The four refusals, in the order they are decided==
  *
  *   1. an unknown cluster is a 404, because the caller followed a link to something that is not there;
  *   1. a **read-only** cluster is `KUI-READ-ONLY`, decided before the registry is contacted, so an
  *      operator's proxy never logs a write KUI was always going to refuse (ADR-047 §2);
  *   1. an empty or oversized document is `KUI-VALIDATION`, decided here rather than by the registry;
  *   1. a cluster with no registry is `KUI-UNSUPPORTED` naming the configuration key.
  *
  * The order is the list's and not the code's convenience, and it was the other way round until wave 5: the
  * document was validated first, so an oversized schema aimed at a cluster KUI has never heard of answered
  * `400` rather than `404`, and one aimed at a read-only cluster answered `400` rather than `405`. Neither
  * broke a rule — nothing leaves the process on either path, so ADR-047 §2 held — but "the schema you pasted
  * is too big" is the wrong first sentence for a link that points at nothing, and it is the sentence an
  * operator would have acted on. `SchemaRegistrationSuite` names both combinations.
  *
  * The permission half — `SCHEMA:CREATE` over the subject — is declared on the endpoint and enforced by
  * `SecuredRoutes`' guard and by the gateway, which is the same path both compatibility writes take. It is
  * deliberately not re-decided here: two spellings of one rule is how the two enforcement points come to
  * disagree.
  *
  * Every attempt crosses a structured audit finalizer, including cancellation and raised errors. Only schema
  * IDs and version numbers enter that record; the schema definition is never audit data.
  */
trait RegisterSchemaUseCase[F[_]] {

  def register(
      principal: Principal,
      cluster: ClusterId,
      subject: Subject,
      proposed: ProposedSchema
  ): F[Either[KuiError, RegisteredVersion]]
}

object RegisterSchemaUseCase {

  /** The largest schema document KUI will forward to a registry.
    *
    * The compatibility check's bound, deliberately the same value and read from the same place: a document
    * KUI will check and refuse to register, or the other way round, is a difference an operator would find by
    * hitting it. See [[CompatibilityCheckUseCase.MaxDefinitionBytes]] for why the bound exists at all.
    */
  val MaxDefinitionBytes: Int = CompatibilityCheckUseCase.MaxDefinitionBytes

  def make[F[_]: Temporal](
      registries: ClusterRegistries[F],
      audit: AuditSink[F],
      logger: StructuredLogger[F]
  ): RegisterSchemaUseCase[F] = {
    val guard = SchemaMutationGuard.make[F](registries, audit, logger)

    new RegisterSchemaUseCase[F] {

      def register(
          principal: Principal,
          cluster: ClusterId,
          subject: Subject,
          proposed: ProposedSchema
      ): F[Either[KuiError, RegisteredVersion]] =
        guard.guard[RegisteredVersion](
          SchemaMutationGuard.Spec[F, RegisteredVersion](
            principal = principal,
            cluster = cluster,
            kind = MutationKind.RegisterSchema,
            resource = subject.value,
            defaultAfter = None,
            afterOnSuccess = registered =>
              Some(
                s"schemaId=${registered.id.value};version=${registered.version.fold("unknown")(_.value.toString)}"
              ),
            errorReason = SchemaMutationGuard.ErrorReasonFormat.CodeOnly,
            cancelReason = "the registration was cancelled; the registry may have applied it",
            validate = () => CompatibilityCheckUseCase.validateDefinition(proposed, "the schema", "register"),
            onOutcome = Some(outcome => logOutcome(cluster, subject, principal, outcome))
          )
        )(_.register(subject, proposed))

      private def logOutcome(
          cluster: ClusterId,
          subject: Subject,
          principal: Principal,
          outcome: Either[KuiError, RegisteredVersion]
      ): F[Unit] =
        Temporal[F].unit.flatMap { _ =>
          val safeSubject = SchemaLogSanitizer.sanitize(subject.value)
          outcome match {
            case Right(registered) =>
              logger.info(context(cluster, subject, principal))(
                s"registered schema id ${registered.id.value} under $safeSubject" +
                  registered.version.fold(
                    ", and the registry did not say which version it became"
                  )(version => s" as version ${version.value}")
              )
            case Left(error) =>
              logger.warn(context(cluster, subject, principal))(
                s"the registration was refused: ${error.code.wire}"
              )
          }
        }

      private def context(
          cluster: ClusterId,
          subject: Subject,
          principal: Principal
      ): Map[String, String] =
        Map(
          "service.name" -> SchemaService.Id.value,
          "cluster.id" -> cluster.value,
          "operation" -> Operation,
          "resource" -> SchemaLogSanitizer.sanitize(subject.value),
          "principal" -> SchemaLogSanitizer.sanitize(principal.name.value)
        )
    }
  }

  /** The operation name, in the one place the use case and its log lines read it from.
    *
    * It is the same string as `SchemaMutationEndpoints.RegisterVersionOperation`, and the api module's suite
    * — the only module that can see a contract and an application type at once — is what asserts that,
    * exactly as it does for the two compatibility writes.
    */
  val Operation: String = "schema.subject.version.register"
}
