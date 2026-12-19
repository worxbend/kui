package kui.contracts

import munit.FunSuite
import sttp.tapir.{DecodeResult, EndpointIO, EndpointInput}

import kui.security.SignedPrincipal

/** Unit tests for [[KuiEndpoint]] mutation markers, CSRF/principal header wiring, and blank-principal
  * decoding.
  */
final class KuiEndpointSuite extends FunSuite {

  private def collectHeaders(input: EndpointInput[?]): List[EndpointIO.Header[?]] = input match {
    case h: EndpointIO.Header[?] => List(h)
    case EndpointInput.Pair(left, right, _, _) => collectHeaders(left) ++ collectHeaders(right)
    case EndpointIO.Pair(left, right, _, _) => collectHeaders(left) ++ collectHeaders(right)
    case EndpointInput.MappedPair(wrapped, _) => collectHeaders(wrapped)
    case EndpointIO.MappedPair(wrapped, _) => collectHeaders(wrapped)
    case _ => Nil
  }

  test("isMutation distinguishes base/internal endpoints from mutation endpoints and stores MutationMarker") {
    assertEquals(KuiEndpoint.isMutation(KuiEndpoint.base), false)
    assertEquals(KuiEndpoint.isMutation(KuiEndpoint.internal), false)
    assertEquals(KuiEndpoint.base.attribute(KuiEndpoint.MutationKey), None)
    assertEquals(KuiEndpoint.internal.attribute(KuiEndpoint.MutationKey), None)

    val destructive = KuiEndpoint.mutation("topic.delete", destructive = true)
    assertEquals(KuiEndpoint.isMutation(destructive), true)
    assertEquals(
      destructive.attribute(KuiEndpoint.MutationKey),
      Some(KuiEndpoint.MutationMarker("topic.delete", destructive = true))
    )

    val nonDestructive = KuiEndpoint.mutation("topic.config.alter", destructive = false)
    assertEquals(KuiEndpoint.isMutation(nonDestructive), true)
    assertEquals(
      nonDestructive.attribute(KuiEndpoint.MutationKey),
      Some(KuiEndpoint.MutationMarker("topic.config.alter", destructive = false))
    )
  }

  test("mutation endpoints require both the PrincipalHeader security input and the CSRF input header") {
    val ep = KuiEndpoint.mutation("topic.create", destructive = false)
    val securityHeaderNames = collectHeaders(ep.securityInput).map(_.name)
    val inputHeaderNames = collectHeaders(ep.input).map(_.name)

    assertEquals(securityHeaderNames, List(KuiEndpoint.PrincipalHeader))
    assertEquals(inputHeaderNames, List(HttpHeaders.Csrf))
  }

  test("PrincipalHeader codec rejects empty and blank header values as DecodeResult.Missing") {
    val principalHeader = collectHeaders(KuiEndpoint.internal.securityInput)
      .find(_.name == KuiEndpoint.PrincipalHeader)
      .getOrElse(fail(s"missing ${KuiEndpoint.PrincipalHeader} header on KuiEndpoint.internal"))

    val codec = principalHeader.codec
    assertEquals(codec.decode(Nil), DecodeResult.Missing)
    assertEquals(codec.decode(List("")), DecodeResult.Missing)
    assertEquals(codec.decode(List("   ")), DecodeResult.Missing)
    assertEquals(codec.decode(List("\t\n")), DecodeResult.Missing)
    assertEquals[Any, Any](
      codec.decode(List("signed-jwt-token")),
      DecodeResult.Value(SignedPrincipal.unsafe("signed-jwt-token"))
    )
  }

  test("mutation note helpers produce distinct operator-facing prefixes") {
    assert(KuiEndpoint.planNote("reset").contains("changes nothing"))
    assert(KuiEndpoint.writeNote("alter").contains("changes state"))
    assert(KuiEndpoint.destructiveNote("delete").contains("cannot be undone"))
    assertEquals(
      KuiEndpoint.mutationNote("delete", destructive = true),
      KuiEndpoint.destructiveNote("delete")
    )
    assertEquals(KuiEndpoint.mutationNote("reset", destructive = false), KuiEndpoint.planNote("reset"))
  }
}
