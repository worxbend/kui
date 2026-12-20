package kui.alerts.application

import munit.FunSuite

import kui.security.audit.MutationKind

/** Verifies parity between the alerts service's acknowledgement operation and KUI's shared [[MutationKind]]
  * vocabulary.
  */
final class MutationKindGapSuite extends FunSuite {

  test("MutationKind covers the alerts acknowledgement operation with exact spelling parity") {
    val alerts = MutationKind.values.filter(_.operation.startsWith("alerts.")).toList

    assertEquals(alerts, List(MutationKind.AcknowledgeAlert))
    assertEquals(MutationKind.AcknowledgeAlert.operation, AcknowledgementRecord.Operation)
  }

  test("the operation name is spelled the way a MutationKind operation is spelled") {
    assertEquals(AcknowledgementRecord.Operation, "alerts.event.acknowledge")
    assert(MutationKind.values.forall(kind => kind.operation == kind.operation.toLowerCase))
    assert(AcknowledgementRecord.Operation == AcknowledgementRecord.Operation.toLowerCase)
  }
}
