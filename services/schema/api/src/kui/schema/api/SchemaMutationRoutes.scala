package kui.schema.api

import cats.effect.kernel.Async
import cats.syntax.all.*
import sttp.tapir.server.ServerEndpoint

import kui.http.principal.SecuredRoutes
import kui.kernel.ClusterId
import kui.kernel.error.KuiError
import kui.schema.application.*
import kui.schema.contract.SchemaMutationEndpoints
import kui.schema.contract.dto.*
import kui.schema.domain.SchemaReference
import kui.security.Principal
import kui.security.rbac.{Action, Resource, ResourceAccess}

/** The four bodied routes: two that set a compatibility level, one that registers a schema, and one that only
  * asks a question.
  *
  * ==Why all four use `withBody`==
  *
  * ADR-020 binds the gateway's signed principal to one call by hashing the method, the path **and the body**.
  * Tapir's security stage runs before the body is decoded and cannot see those bytes, so a bodied route
  * verified there refuses every call as `request_mismatch` — which is what happened the first time the
  * consumer service's reset wizard ran against a real cluster. `SecuredRoutes.withBody` verifies one stage
  * later and reconstructs the signed bytes by re-encoding the decoded input with the same codec the gateway
  * encoded it with (ADR-020 Amendment 1).
  *
  * That applies to the compatibility *check* as much as to the three writes, even though the check changes
  * nothing: it is a property of the request shape, not of what the request does.
  *
  * ==Read-only and audit are not decided here==
  *
  * `SetCompatibilityUseCase` and `RegisterSchemaUseCase` both own read-only enforcement and structured audit
  * recording (`MutationKind.SetGlobalCompatibility`, `MutationKind.SetSubjectCompatibility`, and
  * `MutationKind.RegisterSchema`). Each resolves the cluster and refuses a read-only one with `KUI-READ-ONLY`
  * **before contacting the registry**, and records every attempt through `AuditSink` regardless of outcome
  * (with the compatibility writes also recording the level that was in force before the change). A read-only
  * check written out in this file would be a second copy of the rule, and the copy that can disagree.
  *
  * The check route is not guarded and is not audited, deliberately: it registers nothing, and refusing a
  * read-only operator an answer to "would this schema be accepted" would send them to ask the registry
  * directly, which is worse for everyone than answering.
  */
object SchemaMutationRoutes {

  def apply[F[_]: Async](
      set: SetCompatibilityUseCase[F],
      register: RegisterSchemaUseCase[F],
      check: CompatibilityCheckUseCase[F],
      secured: SchemaApi.Securing[F]
  ): List[ServerEndpoint[Any, F]] =
    List(
      setGlobal(set, secured),
      setForSubject(set, secured),
      registerVersion(register, secured),
      checkCompatibility(check, secured)
    )

  private val CheckCompatibilityOperation: String = "schema.compatibility.check"

  /** The registration. The principal reaches the use case, unlike the check's, because it is an audited
    * mutation and both its structured audit record and its operational log line name who asked for it.
    */
  private def registerVersion[F[_]: Async](
      register: RegisterSchemaUseCase[F],
      secured: SchemaApi.Securing[F]
  ): ServerEndpoint[Any, F] =
    secured.withBody(SchemaMutationEndpoints.registerVersion)((_, _, _, request) =>
      SecuredRoutes.bodyBytes(request)
    ) { principal => (_, cluster, subject, request) =>
      SchemaMapping.finishValidation(
        (
          SchemaMapping.validateSubject(subject),
          SchemaMapping.validateRegisterRequest(request)
        ).tupled
      ) match {
        case Left(error) => error.asLeft[RegisteredVersionDto].pure[F]
        case Right((validSubject, proposed)) =>
          authorizeReferences(
            secured,
            principal,
            cluster,
            SchemaMutationEndpoints.RegisterVersionOperation,
            proposed.references
          ).flatMap {
            case Left(refusal) => refusal.asLeft[RegisteredVersionDto].pure[F]
            case Right(_) =>
              register
                .register(principal, cluster, validSubject, proposed)
                .map(_.map(SchemaMapping.registered))
          }
      }
    }

  private def setGlobal[F[_]: Async](
      set: SetCompatibilityUseCase[F],
      secured: SchemaApi.Securing[F]
  ): ServerEndpoint[Any, F] =
    secured.withBody(SchemaMutationEndpoints.setGlobalCompatibility)((_, _, request) =>
      SecuredRoutes.bodyBytes(request)
    ) { principal => (_, cluster, request) =>
      SchemaMapping.level(request.level) match {
        case Left(error) => error.asLeft[CompatibilityDto].pure[F]
        case Right(level) =>
          set.setGlobal(principal, cluster, level).map(_.map(SchemaMapping.global))
      }
    }

  private def setForSubject[F[_]: Async](
      set: SetCompatibilityUseCase[F],
      secured: SchemaApi.Securing[F]
  ): ServerEndpoint[Any, F] =
    secured.withBody(SchemaMutationEndpoints.setSubjectCompatibility)((_, _, _, request) =>
      SecuredRoutes.bodyBytes(request)
    ) { principal => (_, cluster, subject, request) =>
      SchemaMapping.finishValidation(
        (
          SchemaMapping.validateSubject(subject),
          SchemaMapping.validateLevel(request.level)
        ).tupled
      ) match {
        case Left(error) => error.asLeft[CompatibilityDto].pure[F]
        case Right((validSubject, level)) =>
          set
            .setForSubject(principal, cluster, validSubject, level)
            .map(_.map(SchemaMapping.subjectCompatibility))
      }
    }

  private def checkCompatibility[F[_]: Async](
      check: CompatibilityCheckUseCase[F],
      secured: SchemaApi.Securing[F]
  ): ServerEndpoint[Any, F] =
    secured.withBody(SchemaMutationEndpoints.checkCompatibility)((_, _, _, request) =>
      SecuredRoutes.bodyBytes(request)
    ) { principal => (cluster, subject, rawVersion, request) =>
      SchemaMapping.finishValidation(
        (
          SchemaMapping.validateSubject(subject),
          SchemaMapping.validateVersion(rawVersion),
          SchemaMapping.validateCompatibilityRequest(request)
        ).tupled
      ) match {
        case Left(error) => error.asLeft[CompatibilityCheckDto].pure[F]
        case Right((validSubject, version, proposed)) =>
          authorizeReferences(
            secured,
            principal,
            cluster,
            CheckCompatibilityOperation,
            proposed.references
          ).flatMap {
            case Left(refusal) => refusal.asLeft[CompatibilityCheckDto].pure[F]
            case Right(_) =>
              check
                .check(cluster, validSubject, version, proposed)
                .map(_.map(SchemaMapping.verdict))
          }
      }
    }

  private def authorizeReferences[F[_]: Async](
      secured: SchemaApi.Securing[F],
      principal: Principal,
      cluster: ClusterId,
      operation: String,
      references: List[SchemaReference]
  ): F[Either[KuiError, Unit]] =
    if references.isEmpty then ().asRight[KuiError].pure[F]
    else
      secured.authorizeResources(
        principal,
        cluster,
        operation,
        references
          .map(_.subject)
          .distinct
          .map(ref => ResourceAccess.named(Resource.Schema, ref.value, Action.SchemaView))
      )
}
