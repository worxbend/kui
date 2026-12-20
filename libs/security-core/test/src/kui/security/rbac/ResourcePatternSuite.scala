package kui.security.rbac

import munit.FunSuite

import kui.kernel.{ClusterId, RoleName, UserName}
import kui.security.{Principal, PrincipalKind}

/** Direct coverage of [[ResourcePattern]] compilation, ReDoS heuristics, equality, and
  * [[DenialReason.describe]].
  */
final class ResourcePatternSuite extends FunSuite {

  test("ResourcePattern.compile accepts valid regexes with full-match semantics") {
    val compiled = ResourcePattern.compile("orders-[0-9]+").fold(err => fail(err), identity)
    assertEquals(compiled.raw, "orders-[0-9]+")
    assert(compiled.matches("orders-42"))
    assert(!compiled.matches("my-orders-42"))
    assert(!compiled.matches("orders-42-dlq"))

    assert(ResourcePattern.Everything.matches(""))
    assert(ResourcePattern.Everything.matches("anything-at-all"))
  }

  test("ResourcePattern.compile returns Left naming the invalid regex") {
    List("[unclosed", "(abc", "*invalid").foreach { raw =>
      ResourcePattern.compile(raw) match {
        case Left(message) =>
          assert(message.contains(raw), s"expected error to mention '$raw', got: $message")
          assert(message.contains("not a valid regular expression"), message)
        case Right(pattern) =>
          fail(s"expected compile failure for '$raw', got $pattern")
      }
    }
  }

  test("ResourcePattern.backtrackingWarnings flags nested quantifiers and stays quiet on safe patterns") {
    List(
      "(a+)+",
      "(a*)*",
      "(orders.+)+",
      "(a+){2,}",
      "(a|a)*",
      "(?:a|a)*",
      "(a|a|b)+",
      "(a|aa)*",
      "(a|.)*",
      "((a+))+",
      "((a)+)+",
      "((a|a))+",
      "(a+b?)+",
      "(a+a)+",
      "([a-z]+_?)+",
      "(a{1,5})+",
      "(a{2,})+",
      "(a+){1,5}",
      "(a+){3}",
      "(a+?)+",
      "(a\\\\+)+"
    ).foreach { risky =>
      val warnings = ResourcePattern.backtrackingWarnings(risky)
      assert(warnings.nonEmpty, s"expected backtracking warning for '$risky'")
      assert(warnings.head.contains(risky), warnings.head)
      assert(warnings.head.contains("nests one quantifier inside another"), warnings.head)
    }

    List(
      ".*",
      "orders-.*",
      "[a-z0-9-]+",
      "payments",
      "(orders|payments)-[0-9]+",
      "(orders|payments)+",
      "(foo\\+)+",
      "(a\\*)+",
      "([a-z+])+",
      "([a-z*+{])+",
      "([]a+])+",
      "(a+)?",
      "(a+){0,1}",
      "(a+){1}",
      "([a-z]{3})+",
      "(a\\|a)+",
      "([a|a])+",
      "(\\.|a)*",
      "(foo\\Q+\\E)+"
    ).foreach { safe =>
      assertEquals(ResourcePattern.backtrackingWarnings(safe), Nil, clue = safe)
    }
  }

  test("ResourcePattern equals, hashCode, and toString are based on the raw source text") {
    val a1 = ResourcePattern.compile("orders-.*").fold(err => fail(err), identity)
    val a2 = ResourcePattern.compile("orders-.*").fold(err => fail(err), identity)
    val b = ResourcePattern.compile("payments-.*").fold(err => fail(err), identity)

    assertEquals(a1, a2)
    assertEquals(a1.hashCode, a2.hashCode)
    assertNotEquals(a1, b)
    assert(!a1.equals("orders-.*"))
    assertEquals(a1.toString, "ResourcePattern(orders-.*)")
  }

  test("DenialReason.describe renders every denial variant deterministically with sorted actions") {
    val prod = ClusterId.unsafe("prod-eu")

    assertEquals(
      DenialReason.NoClusterAccess(prod).describe,
      "no role grants access to cluster prod-eu"
    )

    assertEquals(
      DenialReason.ReadOnlyCluster(prod, Set(Action.TopicEdit, Action.TopicDelete)).describe,
      "cluster prod-eu is read-only, so DELETE, EDIT is not accepted"
    )

    assertEquals(
      DenialReason
        .MissingActions(Resource.Topic, Some("orders"), Set(Action.TopicEdit, Action.TopicDelete))
        .describe,
      "DELETE, EDIT on TOPIC orders is not granted"
    )

    assertEquals(
      DenialReason.MissingActions(Resource.Audit, None, Set(Action.AuditView)).describe,
      "VIEW on AUDIT is not granted"
    )
  }

  test("ResourcePattern.matches fails closed instead of throwing StackOverflowError on deep alternations") {
    val pattern = ResourcePattern.compile("(a|b)*c").fold(err => fail(err), identity)
    val longNonMatching = "a" * 20000

    assertEquals(pattern.matches(longNonMatching), false)
    assertEquals(pattern.matches("abac"), true)

    val cluster = ClusterId.unsafe("prod-eu")
    val roleName = RoleName.unsafe("ops")
    val role = Role(
      name = roleName,
      clusters = Set(cluster),
      subjects = List(Subject(Provider.Oauth, SubjectKind.Group, "(a|b)*c", isRegex = true)),
      permissions =
        List(RbacPolicy.permission(Resource.ConsumerGroup, Some(pattern), Set(Action.ConsumerGroupView)))
    )
    val attrs = Map(Provider.Oauth -> IdentityAttributes(Map(SubjectKind.Group -> Set(longNonMatching))))
    assertEquals(role.admits(attrs), false)

    val policy = RbacPolicy(roles = List(role), defaultRole = None)
    val principal = Principal(UserName.unsafe("ada"), Set(roleName), PrincipalKind.Session)
    val request = AccessRequest(
      cluster,
      "group.get",
      ResourceAccess.named(Resource.ConsumerGroup, longNonMatching, Action.ConsumerGroupView)
    )
    assertEquals(
      Rbac.decide(policy, principal, ClusterFlags.Writable, request),
      Decision.Denied(
        DenialReason.MissingActions(
          Resource.ConsumerGroup,
          Some(longNonMatching),
          Set(Action.ConsumerGroupView)
        )
      )
    )
  }
}
