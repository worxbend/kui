package kui.security.audit

import java.time.Instant
import java.util.Locale

import cats.Id
import munit.FunSuite

import kui.kernel.{ClusterId, RoleName, UserName}
import kui.security.{Principal, PrincipalKind}

/** Direct coverage of audit vocabulary, principal rendering, authentication record factories, and noop sinks.
  */
final class AuditVocabularySuite extends FunSuite {

  private val at: Instant = Instant.parse("2026-09-03T10:11:12Z")

  test(
    "AuditPrincipal.render distinguishes anonymous from authenticated principals and kindOf matches wire"
  ) {
    assertEquals(AuditPrincipal.render(Principal.Anonymous), "anonymous (authentication is not enabled)")
    assertEquals(AuditPrincipal.kindOf(Principal.Anonymous), "anonymous")

    val customAnon = Principal(UserName.unsafe("guest"), Set.empty, PrincipalKind.Anonymous)
    assertEquals(AuditPrincipal.render(customAnon), "guest (authentication is not enabled)")
    assertEquals(AuditPrincipal.kindOf(customAnon), PrincipalKind.Anonymous.wire)

    List(PrincipalKind.Session, PrincipalKind.Bearer, PrincipalKind.System).foreach { kind =>
      val p = Principal(UserName.unsafe("ada"), Set(RoleName.unsafe("admin")), kind)
      assertEquals(AuditPrincipal.render(p), "ada", clue = kind.wire)
      assertEquals(AuditPrincipal.kindOf(p), kind.wire, clue = kind.wire)
    }
  }

  test("MutationKind operations are non-empty, lowercase, and globally unique") {
    val ops = MutationKind.values.toList.map(_.operation)
    assertEquals(ops.distinct.size, ops.size)
    ops.foreach { op =>
      assert(op.nonEmpty)
      assertEquals(op, op.toLowerCase(Locale.ROOT))
    }
    assertEquals(MutationKind.AcknowledgeAlert.operation, "alerts.event.acknowledge")
    assertEquals(MutationKind.PauseConnector.operation, "connect.connector.pause")
    assertEquals(MutationKind.ResumeConnector.operation, "connect.connector.resume")
    assertEquals(MutationKind.RestartConnector.operation, "connect.connector.restart")
    assertEquals(MutationKind.RunKsqlStatement.operation, "ksql.statement")
  }

  test("MutationOutcome labels are distinct and match the documented wire vocabulary") {
    assertEquals(MutationOutcome.Succeeded.label, "succeeded")
    assertEquals(MutationOutcome.Failed.label, "failed")
    assertEquals(MutationOutcome.Refused.label, "refused")
    assertEquals(MutationOutcome.Unknown.label, "unknown")
    val labels = MutationOutcome.values.toList.map(_.label)
    assertEquals(labels.distinct.size, labels.size)
  }

  test("AuthenticationEvent operations are distinct and share the auth. namespace") {
    val ops = AuthenticationEvent.values.toList.map(_.operation)
    assertEquals(ops.distinct.size, ops.size)
    ops.foreach { op =>
      assert(op.startsWith("auth."), s"expected 'auth.' prefix, got '$op'")
    }
    assertEquals(AuthenticationEvent.Login.operation, "auth.login")
    assertEquals(AuthenticationEvent.OidcCallback.operation, "auth.oidc.callback")
    assertEquals(AuthenticationEvent.Logout.operation, "auth.logout")
    assertEquals(AuthenticationEvent.PasswordChange.operation, "auth.password.change")
    assertEquals(AuthenticationEvent.AccessDenied.operation, "auth.access.denied")
  }

  test("AuthenticationRecord.refused and succeeded populate principal, subject, and outcome consistently") {
    val refused = AuthenticationRecord.refused(at, AuthenticationEvent.Login, "root")
    assertEquals(refused.at, at)
    assertEquals(refused.event, AuthenticationEvent.Login)
    assertEquals(refused.subject, "root")
    assertEquals(refused.principal, Principal.Anonymous)
    assertEquals(refused.outcome, MutationOutcome.Refused)
    assertEquals(refused.detail, Map.empty[String, String])

    val refusedWithDetail = AuthenticationRecord.refused(
      at,
      AuthenticationEvent.AccessDenied,
      "ada",
      Map("operation" -> "deleteTopic")
    )
    assertEquals(refusedWithDetail.detail, Map("operation" -> "deleteTopic"))

    val principal = Principal(UserName.unsafe("ada"), Set(RoleName.unsafe("operator")), PrincipalKind.Session)
    val succeeded = AuthenticationRecord.succeeded(
      at,
      AuthenticationEvent.OidcCallback,
      principal,
      Map("provider" -> "oidc")
    )
    assertEquals(succeeded.at, at)
    assertEquals(succeeded.event, AuthenticationEvent.OidcCallback)
    assertEquals(succeeded.subject, "ada")
    assertEquals(succeeded.principal, principal)
    assertEquals(succeeded.outcome, MutationOutcome.Succeeded)
    assertEquals(succeeded.detail, Map("provider" -> "oidc"))
  }

  test("AuditSink.noop and AuthAuditSink.noop accept records cleanly") {
    val mutation = MutationRecord(
      at = at,
      principal = Principal.Anonymous,
      cluster = ClusterId.unsafe("prod"),
      kind = MutationKind.DeleteTopic,
      resource = "orders",
      before = Some("present"),
      after = None,
      outcome = MutationOutcome.Succeeded,
      detail = Map("partitions" -> "3")
    )
    val auth = AuthenticationRecord.refused(at, AuthenticationEvent.Login, "root")

    assertEquals(AuditSink.noop[Id].record(mutation), ())
    assertEquals(AuthAuditSink.noop[Id].record(auth), ())
  }
}
