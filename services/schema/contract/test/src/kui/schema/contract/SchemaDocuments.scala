package kui.schema.contract

import io.circe.Json
import io.circe.syntax.*

import kui.kernel.Subject
import kui.schema.contract.dto.*

/** The canonical instances every golden document in `services/schema/contract` is rendered from.
  *
  * One set of values, encoded by the suite and decoded back by it, so that the golden files and the
  * round-trip assertions cannot describe two different documents.
  */
object SchemaDocuments {

  val ordersSubject: Subject = Subject.unsafe("orders-value")
  val addressSubject: Subject = Subject.unsafe("address-value")

  val reference: SchemaReferenceDto = SchemaReferenceDto(
    name = "Address",
    subject = addressSubject,
    version = 2
  )

  val compatibility: CompatibilityDto = CompatibilityDto(
    level = "BACKWARD_TRANSITIVE",
    inheritedFromGlobal = true
  )

  val subjectSummaryEnriched: SubjectSummaryDto = SubjectSummaryDto(
    subject = ordersSubject,
    format = Some("AVRO"),
    versionCount = Some(3),
    compatibility = Some(compatibility)
  )

  val subjectSummaryUnenriched: SubjectSummaryDto = SubjectSummaryDto(
    subject = ordersSubject,
    format = None,
    versionCount = None,
    compatibility = None
  )

  val subjectVersions: SubjectVersionsDto = SubjectVersionsDto(
    subject = ordersSubject,
    versions = List(1, 2, 3)
  )

  val schemaVersion: SchemaDto = SchemaDto(
    subject = ordersSubject,
    version = 3,
    id = 42,
    schemaType = "AVRO",
    definition = """{"type":"record","name":"Order","fields":[{"name":"id","type":"string"}]}""",
    references = List(reference)
  )

  val setCompatibilityRequest: SetCompatibilityRequest = SetCompatibilityRequest(
    level = "FULL_TRANSITIVE"
  )

  val registeredVersion: RegisteredVersionDto = RegisteredVersionDto(
    subject = ordersSubject,
    id = 42,
    version = Some(4)
  )

  val registeredVersionUnknown: RegisteredVersionDto = RegisteredVersionDto(
    subject = ordersSubject,
    id = 42,
    version = None
  )

  val compatibilityCheckCompatible: CompatibilityCheckDto = CompatibilityCheckDto(
    compatible = true,
    messages = Nil
  )

  val compatibilityCheckIncompatible: CompatibilityCheckDto = CompatibilityCheckDto(
    compatible = false,
    messages = List("READER_FIELD_MISSING_DEFAULT_VALUE: field 'currency' has no default")
  )

  /** Every committed document, by the file name it is committed under. */
  val all: List[(String, Json)] = List(
    "compatibility-check-compatible.json" -> compatibilityCheckCompatible.asJson,
    "compatibility-check-incompatible.json" -> compatibilityCheckIncompatible.asJson,
    "compatibility.json" -> compatibility.asJson,
    "registered-version-unknown.json" -> registeredVersionUnknown.asJson,
    "registered-version.json" -> registeredVersion.asJson,
    "schema-version.json" -> schemaVersion.asJson,
    "set-compatibility-request.json" -> setCompatibilityRequest.asJson,
    "subject-summary-enriched.json" -> subjectSummaryEnriched.asJson,
    "subject-summary-unenriched.json" -> subjectSummaryUnenriched.asJson,
    "subject-versions.json" -> subjectVersions.asJson
  )
}
