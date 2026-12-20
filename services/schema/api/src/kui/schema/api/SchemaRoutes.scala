package kui.schema.api

import cats.effect.kernel.Async
import cats.syntax.all.*
import sttp.tapir.server.ServerEndpoint

import kui.contracts.paging.PageDto
import kui.schema.application.*
import kui.schema.contract.SchemaEndpoints
import kui.schema.contract.dto.*
import kui.security.rbac.{Action, Resource, ResourceAccess}

/** The five read endpoints, bound to use cases.
  *
  * One rule shapes every route in this file:
  *
  *   - a request naming a cluster KUI has never heard of **fails** with `404 KUI-CLUSTER-NOT-FOUND`;
  *   - a request naming a real cluster with no registry **fails** with `KUI-UNSUPPORTED`, which the browser
  *     has already been told about through the capability document and should never have called;
  *   - a request naming a real cluster whose registry did not answer **fails** with the upstream's own error,
  *     which the gateway turns into a degraded section rather than a broken page.
  *
  * The third case is not softened into an empty list, and that is deliberate. An empty subject list is a
  * claim that the registry holds no subjects — a claim that would send an operator looking for a deleted
  * schema rather than at a registry that is down.
  *
  * ==Nothing here decides anything==
  *
  * The three-way decision about clusters and registries lives in `RegistryQuery.on`, in the application
  * layer, and every use case goes through it. This module renames fields and nothing else.
  */
object SchemaRoutes {

  def apply[F[_]: Async](
      subjects: SubjectListUseCase[F],
      versions: SubjectVersionsUseCase[F],
      schema: SchemaVersionUseCase[F],
      compatibility: CompatibilityReadUseCase[F],
      secured: SchemaApi.Securing[F]
  ): List[ServerEndpoint[Any, F]] =
    // The order is the contract's own. It used to be described here as load bearing — a router trying the
    // subject routes first answering `/schemas/compatibility` with a lookup of a subject named
    // "compatibility" — and wave 5 measured that and it is not so: `/schemas/compatibility` is one segment
    // under `/schemas` and every subject route is two or more, so Tapir cannot confuse them and swapping
    // these lines changes nothing any case can see. The order is kept because it mirrors the contract's,
    // which is worth something on its own, and it is no longer claimed to be a rule.
    List(
      globalCompatibility(compatibility, secured),
      subjectList(subjects, secured),
      subjectCompatibility(compatibility, secured),
      subjectVersions(versions, secured),
      subjectSchema(schema, secured)
    )

  private def subjectList[F[_]: Async](
      subjects: SubjectListUseCase[F],
      secured: SchemaApi.Securing[F]
  ): ServerEndpoint[Any, F] =
    secured(SchemaEndpoints.subjects) { principal => (cluster, params) =>
      subjects
        .list(principal, cluster, SchemaMapping.query(params))
        .map(_.map(page => PageDto.of(page)(SchemaMapping.summary)))
    }

  private def subjectVersions[F[_]: Async](
      versions: SubjectVersionsUseCase[F],
      secured: SchemaApi.Securing[F]
  ): ServerEndpoint[Any, F] =
    secured(SchemaEndpoints.versions) { _ => (cluster, subject) =>
      SchemaMapping.subject(subject) match {
        case Left(error) => error.asLeft[SubjectVersionsDto].pure[F]
        case Right(validSubject) =>
          versions.versions(cluster, validSubject).map(_.map(SchemaMapping.versions(validSubject, _)))
      }
    }

  private def subjectSchema[F[_]: Async](
      schema: SchemaVersionUseCase[F],
      secured: SchemaApi.Securing[F]
  ): ServerEndpoint[Any, F] =
    secured(SchemaEndpoints.schema) { _ => (cluster, subject, rawVersion) =>
      SchemaMapping.finishValidation(
        (
          SchemaMapping.validateSubject(subject),
          SchemaMapping.validateVersion(rawVersion)
        ).tupled
      ) match {
        case Left(error) => error.asLeft[SchemaDto].pure[F]
        case Right((validSubject, version)) =>
          schema.schema(cluster, validSubject, version).map(_.map(SchemaMapping.schema))
      }
    }

  private val GlobalCompatibilityOperation: String = "schema.compatibility.global"

  private val GlobalCompatibilityAccess: List[ResourceAccess] = List(
    ResourceAccess
      .anyNamed(Resource.Schema, Action.SchemaView)
      .copy(fallback =
        Some(
          ResourceAccess
            .unnamed(Resource.Schema, Action.SchemaModifyGlobalCompatibility)
            .copy(fallback =
              Some(
                ResourceAccess
                  .anyNamed(Resource.Schema, Action.SchemaModifyGlobalCompatibility)
                  .copy(fallback = Some(ResourceAccess.unnamed(Resource.Schema, Action.SchemaView)))
              )
            )
        )
      )
  )

  private def globalCompatibility[F[_]: Async](
      compatibility: CompatibilityReadUseCase[F],
      secured: SchemaApi.Securing[F]
  ): ServerEndpoint[Any, F] =
    secured(SchemaEndpoints.globalCompatibility) { principal => cluster =>
      secured
        .authorizeResources(principal, cluster, GlobalCompatibilityOperation, GlobalCompatibilityAccess)
        .flatMap {
          case Left(refusal) => refusal.asLeft[CompatibilityDto].pure[F]
          case Right(_) => compatibility.global(cluster).map(_.map(SchemaMapping.global))
        }
    }

  private def subjectCompatibility[F[_]: Async](
      compatibility: CompatibilityReadUseCase[F],
      secured: SchemaApi.Securing[F]
  ): ServerEndpoint[Any, F] =
    secured(SchemaEndpoints.subjectCompatibility) { _ => (cluster, subject) =>
      SchemaMapping.subject(subject) match {
        case Left(error) => error.asLeft[CompatibilityDto].pure[F]
        case Right(validSubject) =>
          compatibility.forSubject(cluster, validSubject).map(_.map(SchemaMapping.subjectCompatibility))
      }
    }
}
