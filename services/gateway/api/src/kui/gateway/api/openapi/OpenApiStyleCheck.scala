package kui.gateway.api.openapi

import java.util.Locale

import scala.annotation.tailrec
import scala.collection.immutable.ListMap

import sttp.apispec.openapi.{
  OpenAPI,
  Operation,
  PathItem,
  Reference,
  Response,
  ResponsesCodeKey,
  ResponsesDefaultKey,
  ResponsesRangeKey
}
import sttp.apispec.{Schema, SchemaLike}

/** One way the merged document falls short of what KUI promises an integrator. */
enum StyleViolation {
  case MissingOperationId(path: String, method: String)
  case MissingSummary(operationId: String)
  case MissingTag(operationId: String)
  case DuplicateOperationId(operationId: String)
  case NonKebabPath(path: String)
  case ErrorResponseIsNotTheEnvelope(operationId: String, status: Int)

  def message: String = this match {
    case MissingOperationId(path, method) =>
      s"$method $path has no operation id of the form <service>.<operation>; add " +
        ".name(\"cluster.listTopics\") to the endpoint"
    case MissingSummary(id) => s"'$id' has no summary; add .summary(\"...\") to the endpoint"
    case MissingTag(id) => s"'$id' has no tag, so the docs cannot group it under its service"
    case DuplicateOperationId(id) => s"the operation id '$id' appears more than once"
    case NonKebabPath(path) => s"'$path' is not lowercase kebab-case"
    case ErrorResponseIsNotTheEnvelope(id, status) =>
      s"'$id' answers $status with something other than the ErrorEnvelope every KUI error uses (ADR-034)"
  }
}

object StyleViolation {
  given CanEqual[StyleViolation, StyleViolation] = CanEqual.derived
}

/** The house rules for the published API, checked on the merged document in CI (ADR-003).
  *
  * They are not aesthetic. Each one is a promise an integrator relies on and cannot check for themselves: an
  * operation id is the method name a generated client gets, a summary is the only prose most people read, a
  * tag is what puts an endpoint in the right section, a consistent path style is what makes a URL guessable,
  * and one error shape is what lets a client write error handling once instead of per endpoint.
  *
  * Checked here rather than in review because a review catches the endpoint someone thought about, and the
  * problem is always the one nobody did.
  */
object OpenApiStyleCheck {

  val EnvelopeSchema: String = "ErrorEnvelope"

  private val EnvelopeSchemaRef: String = s"#/components/schemas/$EnvelopeSchema"
  private val ResponseRefPrefix: String = "#/components/responses/"

  /** Path segments may be lowercase letters, digits and dashes; `{parameters}` are exempt, since their names
    * are Scala identifiers and are camelCase by convention throughout Tapir.
    */
  private val KebabSegment = "^[a-z0-9]+(-[a-z0-9]+)*$".r

  def check(doc: OpenAPI): List[StyleViolation] = {
    val operations: List[(String, String, Operation)] =
      doc.paths.pathItems.toList.flatMap((path, item) => methodsOf(path, item))
    val componentResponses: ListMap[String, Either[Reference, Response]] =
      doc.components.map(_.responses).getOrElse(ListMap.empty)

    val ids: List[String] = operations.flatMap(_._3.operationId)
    val duplicates: List[String] =
      ids.groupBy(identity).collect { case (id, more) if more.sizeIs > 1 => id }.toList.sorted

    val perPath = doc.paths.pathItems.keys.toList.filterNot(isKebab).map(StyleViolation.NonKebabPath.apply)

    val perOperation =
      operations.flatMap(entry => violations(entry._1, entry._2, entry._3, componentResponses))

    (perPath ++ perOperation ++ duplicates.map(StyleViolation.DuplicateOperationId.apply)).distinct
  }

  /** `PathItem` exposes one `Option[Operation]` per HTTP method rather than a map, so every standard verb is
    * enumerated once here and shared across the OpenAPI checkers and projections.
    */
  private[openapi] def operationsOf(item: PathItem): List[(String, Operation)] =
    List(
      "get" -> item.get,
      "put" -> item.put,
      "post" -> item.post,
      "delete" -> item.delete,
      "options" -> item.options,
      "head" -> item.head,
      "patch" -> item.patch,
      "trace" -> item.trace
    ).collect { case (method, Some(operation)) => (method, operation) }

  private def methodsOf(
      path: String,
      item: PathItem
  ): List[(String, String, Operation)] =
    operationsOf(item).map { case (method, operation) => (path, method.toUpperCase(Locale.ROOT), operation) }

  /** What a KUI operation id looks like: the service, a dot, then the operation.
    *
    * The shape is checked and not merely the presence, because Tapir *always* produces an operation id --
    * when an endpoint has no `.name` it synthesises one from the path, such as `getInternalV1Ping`. That
    * synthesised id is stable only as long as the path never changes, so a client generated against it
    * silently loses a method the day someone renames a path segment. Requiring the dotted form is what makes
    * "every operation has an id" mean "somebody chose one".
    */
  private val OperationId = "^[a-z][a-zA-Z0-9]*(\\.[a-z][a-zA-Z0-9]*)+$".r

  private def violations(
      path: String,
      method: String,
      operation: Operation,
      componentResponses: ListMap[String, Either[Reference, Response]]
  ): List[StyleViolation] =
    operation.operationId.filter(OperationId.matches) match {
      case None => List(StyleViolation.MissingOperationId(path, method))
      case Some(id) =>
        List(
          Option.when(operation.summary.forall(_.isBlank))(StyleViolation.MissingSummary(id)),
          Option.when(operation.tags.isEmpty)(StyleViolation.MissingTag(id))
        ).flatten ++ errorShape(id, operation, componentResponses)
    }

  /** Every 4xx and 5xx must answer with the one envelope (ADR-034).
    *
    * The check is on the *reference* rather than on the schema's contents: an inline copy of the same fields
    * would pass a structural comparison and would still give a generated client a second, separate error type
    * to handle. Inspecting the typed `Response` AST rather than `toString` also rejects prose mentions of
    * `ErrorEnvelope` in descriptions and substring collisions with unrelated schema names.
    */
  private def errorShape(
      id: String,
      operation: Operation,
      componentResponses: ListMap[String, Either[Reference, Response]]
  ): List[StyleViolation] = {
    val explicit = operation.responses.responses.toList.collect {
      case (ResponsesCodeKey(code), response) if code >= 400 =>
        (code, usesEnvelope(response, componentResponses))
      case (ResponsesRangeKey(range), response) if range >= 4 =>
        (range * 100, usesEnvelope(response, componentResponses))
    }

    val default = operation.responses.responses.toList.collectFirst { case (ResponsesDefaultKey, response) =>
      usesEnvelope(response, componentResponses)
    }

    val wrongExplicit =
      explicit.collect { case (code, false) => StyleViolation.ErrorResponseIsNotTheEnvelope(id, code) }

    // Every KUI endpoint is built from `KuiEndpoint.base`, whose error output is the envelope with no
    // status attached, so it lands under `default`. An operation with neither an envelope `default` nor a
    // single explicit envelope response documents no error shape at all, which leaves a client to guess.
    val missingAny =
      Option.when(default.contains(false) || (default.isEmpty && explicit.isEmpty))(
        StyleViolation.ErrorResponseIsNotTheEnvelope(id, DefaultResponse)
      )

    wrongExplicit ++ missingAny
  }

  /** The status reported for a missing or non-envelope `default` response. Zero, because `default` is not a
    * status: it is what an OpenAPI document says for "any other outcome".
    */
  val DefaultResponse: Int = 0

  private def usesEnvelope(
      response: Either[Reference, Response],
      componentResponses: ListMap[String, Either[Reference, Response]]
  ): Boolean =
    resolveResponse(response, componentResponses, Set.empty).exists(resolved =>
      resolved.content.nonEmpty &&
        resolved.content.values.forall(media => media.schema.exists(isEnvelopeReference))
    )

  @tailrec
  private def resolveResponse(
      response: Either[Reference, Response],
      componentResponses: ListMap[String, Either[Reference, Response]],
      visited: Set[String]
  ): Option[Response] =
    response match {
      case Right(resolved) => Some(resolved)
      case Left(Reference(ref, _, _)) if ref.startsWith(ResponseRefPrefix) =>
        val name = ref.stripPrefix(ResponseRefPrefix)
        if name.isEmpty || visited.contains(name) then None
        else
          componentResponses.get(name) match {
            case Some(target) => resolveResponse(target, componentResponses, visited + name)
            case None => None
          }
      case Left(_) => None
    }

  private def isEnvelopeReference(schema: SchemaLike): Boolean =
    schema match {
      case declared: Schema => declared.$ref.contains(EnvelopeSchemaRef)
      case _ => false
    }

  private def isKebab(path: String): Boolean =
    path
      .split('/')
      .filter(_.nonEmpty)
      .filterNot(segment => segment.startsWith("{") && segment.endsWith("}"))
      .forall(KebabSegment.matches)

  /** The violations as one message, for a build failure that explains itself. */
  def report(violations: List[StyleViolation]): String =
    violations.map(violation => s"  - ${violation.message}").mkString("\n")
}
