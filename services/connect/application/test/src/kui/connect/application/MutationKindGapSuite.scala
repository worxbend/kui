package kui.connect.application

import munit.FunSuite

import kui.connect.domain.ConnectorOperation
import kui.security.audit.MutationKind

/** Verifies parity between the connect service's connector operations and KUI's shared [[MutationKind]]
  * vocabulary.
  */
final class MutationKindGapSuite extends FunSuite {

  test("MutationKind covers every connect operation with exact spelling parity") {
    val connect = MutationKind.values.filter(_.operation.startsWith("connect.")).toList

    assertEquals(
      connect,
      List(MutationKind.PauseConnector, MutationKind.ResumeConnector, MutationKind.RestartConnector)
    )
    assertEquals(
      ConnectorOperation.values.map(ConnectorOperationRecord.mutationKindOf).toList,
      connect
    )
    ConnectorOperation.values.foreach { op =>
      assertEquals(ConnectorOperationRecord.mutationKindOf(op).operation, op.operation)
    }
  }

  test("the operation names are spelled the way a MutationKind operation is spelled") {
    assertEquals(
      ConnectorOperation.values.map(_.operation).toList,
      List("connect.connector.pause", "connect.connector.resume", "connect.connector.restart")
    )
    assert(MutationKind.values.forall(kind => kind.operation == kind.operation.toLowerCase))
    assert(ConnectorOperation.values.forall(op => op.operation == op.operation.toLowerCase))
  }
}
