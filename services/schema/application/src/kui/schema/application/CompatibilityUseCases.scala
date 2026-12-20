package kui.schema.application

import java.nio.charset.StandardCharsets

import cats.effect.kernel.Temporal
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.kernel.error.{ApplicationError, FieldError, KuiError}
import kui.kernel.{ClusterId, Subject}
import kui.schema.domain.*
import kui.security.Principal
import kui.security.audit.{AuditSink, MutationKind}

/** Would the registry accept this schema for this subject?
  *
  * A read that carries a body, and deliberately not a mutation: nothing is registered, nothing is stored, and
  * running it twice does the same thing as running it once. It refuses nothing on a read-only cluster either
  * — "may I look at whether this would work" is exactly the question a read-only KUI should still answer, and
  * refusing it would push an operator to try the change on the registry directly, which is the opposite of
  * what read-only mode is for.
  *
  * The check runs inside the registry (see [[SchemaRegistryPort.checkCompatibility]]). KUI does not implement
  * Avro, JSON-Schema or Protobuf compatibility rules and must not: the verdict that matters is the one the
  * registry will give when the schema is actually registered, and a second implementation would eventually
  * disagree with it in the direction that loses data.
  */
trait CompatibilityCheckUseCase[F[_]] {

  def check(
      cluster: ClusterId,
      subject: Subject,
      version: VersionSelector,
      proposed: ProposedSchema
  ): F[Either[KuiError, CompatibilityVerdict]]
}

object CompatibilityCheckUseCase {

  /** The largest schema document KUI will forward to a registry.
    *
    * One megabyte is far beyond any real schema — the largest in the reference corpora are tens of kilobytes
    * — and the bound exists because this endpoint takes text from a browser and hands it to an upstream. An
    * unbounded body is a way to make KUI's memory somebody else's decision.
    */
  val MaxDefinitionBytes: Int = 1024 * 1024

  /** Validates a schema definition before forwarding it to a registry.
    *
    * Shared between compatibility checks and schema registrations so both enforce the exact same empty-text
    * and [[MaxDefinitionBytes]] rules.
    */
  private[application] def validateDefinition(
      proposed: ProposedSchema,
      subjectLabel: String,
      actionVerb: String
  ): Option[KuiError] =
    if proposed.definition.trim.isEmpty then
      Some(
        ApplicationError.Invalid(
          s"$subjectLabel is empty; paste the schema text to $actionVerb it",
          List(FieldError.of("definition", "must not be blank"))
        )
      )
    else if proposed.definition.length > MaxDefinitionBytes / 3 then {
      val byteLength = proposed.definition.getBytes(StandardCharsets.UTF_8).length
      if byteLength > MaxDefinitionBytes then
        Some(
          ApplicationError.Invalid(
            s"$subjectLabel is $byteLength bytes, and the limit is $MaxDefinitionBytes",
            List(FieldError.of("definition", s"must be at most $MaxDefinitionBytes bytes"))
          )
        )
      else None
    } else None

  def make[F[_]: Temporal](registries: ClusterRegistries[F]): CompatibilityCheckUseCase[F] =
    new CompatibilityCheckUseCase[F] {

      def check(
          cluster: ClusterId,
          subject: Subject,
          version: VersionSelector,
          proposed: ProposedSchema
      ): F[Either[KuiError, CompatibilityVerdict]] =
        registries.profile(cluster).flatMap {
          case None => RegistryAccess.unknownCluster(cluster).asLeft[CompatibilityVerdict].pure[F]
          case Some(_) =>
            validateDefinition(proposed, "the proposed schema", "check") match {
              case Some(error) => error.asLeft[CompatibilityVerdict].pure[F]
              case None =>
                registries.registry(cluster).flatMap {
                  case None => RegistryAccess.notConfigured(cluster).asLeft[CompatibilityVerdict].pure[F]
                  case Some(port) =>
                    port
                      .checkCompatibility(subject, version, proposed)
                      .map(_.flatMap(RegistryQuery.orNotFound("subject", subject.value)))
                }
            }
        }
    }
}

/** Setting a compatibility level, globally or on one subject.
  *
  * This is the service's only mutation, and it obeys the same three rules every other mutation in KUI does
  * (ADR-047): a read-only cluster is refused **before** the registry is contacted, every attempt is recorded
  * whether it succeeded, failed, was refused or was cancelled, and the record names the person the gateway
  * signed rather than a constant this file chose.
  *
  * The `before` value in the audit record is the level that was in force when the change was made, read for
  * that purpose. It costs one extra request and it is what turns the record from "somebody set BACKWARD" into
  * "somebody replaced FULL_TRANSITIVE with BACKWARD", which is the sentence an incident review needs. When it
  * cannot be read the record says so rather than omitting the field, because a blank `before` and an unknown
  * `before` mean different things.
  */
trait SetCompatibilityUseCase[F[_]] {

  def setGlobal(
      principal: Principal,
      cluster: ClusterId,
      level: CompatibilityLevel
  ): F[Either[KuiError, CompatibilityLevel]]

  def setForSubject(
      principal: Principal,
      cluster: ClusterId,
      subject: Subject,
      level: CompatibilityLevel
  ): F[Either[KuiError, SubjectCompatibility]]
}

object SetCompatibilityUseCase {

  /** What the audit record's `before` says when the previous level could not be read. */
  val UnknownBefore: String = "unknown (the registry did not answer)"

  def make[F[_]: Temporal](
      registries: ClusterRegistries[F],
      audit: AuditSink[F],
      logger: StructuredLogger[F]
  ): SetCompatibilityUseCase[F] = {
    val guard = SchemaMutationGuard.make[F](registries, audit, logger)

    new SetCompatibilityUseCase[F] {

      def setGlobal(
          principal: Principal,
          cluster: ClusterId,
          level: CompatibilityLevel
      ): F[Either[KuiError, CompatibilityLevel]] =
        guarded(
          principal,
          cluster,
          MutationKind.SetGlobalCompatibility,
          "global",
          level,
          prepare = port => port.globalCompatibility.map(_.toOption.map(_.wire).orElse(Some(UnknownBefore)))
        )(port => port.setGlobalCompatibility(level).map(_.map(_ => level)))

      def setForSubject(
          principal: Principal,
          cluster: ClusterId,
          subject: Subject,
          level: CompatibilityLevel
      ): F[Either[KuiError, SubjectCompatibility]] =
        guarded(
          principal,
          cluster,
          MutationKind.SetSubjectCompatibility,
          subject.value,
          level,
          // A subject that had no level of its own says so, rather than reporting the global level it
          // was following as though the operator had replaced a setting that was never there.
          prepare = port =>
            port
              .subjectCompatibility(subject)
              .map(
                _.toOption
                  .map(_.fold("inherited from the global level")(_.wire))
                  .orElse(Some(UnknownBefore))
              )
        )(port =>
          // The answer is `own`, always: a subject that has just been given a level has one, whatever
          // it inherited a moment ago. That is the fact the screen must show, because the operator has
          // changed which setting governs this subject as well as what it says.
          port.setSubjectCompatibility(subject, level).map(_.map(_ => SubjectCompatibility.own(level)))
        )

      /** Delegates read-only refusal, strict post-dispatch cancellation scoping, and audit writing to
        * [[SchemaMutationGuard]].
        */
      private def guarded[A](
          principal: Principal,
          cluster: ClusterId,
          kind: MutationKind,
          resource: String,
          level: CompatibilityLevel,
          prepare: SchemaRegistryPort[F] => F[Option[String]]
      )(
          dispatch: SchemaRegistryPort[F] => F[Either[KuiError, A]]
      ): F[Either[KuiError, A]] = {
        val after = Some(level.wire)
        guard.guard[A](
          SchemaMutationGuard.Spec[F, A](
            principal = principal,
            cluster = cluster,
            kind = kind,
            resource = resource,
            defaultAfter = after,
            afterOnSuccess = _ => after,
            errorReason = SchemaMutationGuard.ErrorReasonFormat.CodeAndMessage,
            cancelReason = "the operation was cancelled after the request was sent",
            prepare = Some(prepare)
          )
        )(dispatch)
      }
    }
  }
}
