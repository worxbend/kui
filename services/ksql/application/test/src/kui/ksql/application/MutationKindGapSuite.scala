package kui.ksql.application

import munit.FunSuite

import kui.security.audit.MutationKind

/** Verifies parity between the ksql service's statement operation and KUI's shared [[MutationKind]]
  * vocabulary.
  */
final class MutationKindGapSuite extends FunSuite {

  test("MutationKind covers the ksql statement operation with exact spelling parity") {
    val ksql = MutationKind.values.filter(_.operation.startsWith("ksql.")).toList

    assertEquals(ksql, List(MutationKind.RunKsqlStatement))
    assertEquals(MutationKind.RunKsqlStatement.operation, KsqlPlanToken.Operation)
  }

  test("the operation name is spelled the way a MutationKind operation is spelled") {
    assertEquals(KsqlPlanToken.Operation, "ksql.statement")
    assertEquals(KsqlPlanToken.Operation, KsqlPlanToken.Operation.toLowerCase)
    assert(MutationKind.values.forall(kind => kind.operation == kind.operation.toLowerCase))
  }
}
