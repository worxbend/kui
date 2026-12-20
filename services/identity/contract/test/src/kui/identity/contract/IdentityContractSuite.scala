package kui.identity.contract

import io.circe.parser
import io.circe.syntax.*
import munit.ScalaCheckSuite
import org.scalacheck.Prop.forAll
import org.scalacheck.{Arbitrary, Gen}
import sttp.tapir.{FieldName, Schema, SchemaType, Validator}

import kui.contracts.rbac.EndpointAuthorization
import kui.identity.contract.dto.*

/** That what this service encodes is what a browser decodes, and that no endpoint is published without saying
  * what it needs permission for.
  *
  * The suite is cross-compiled and runs on the JVM and in a JavaScript engine, which is the point: the two
  * halves of every one of these shapes are compiled from this source, and the assertion that matters is that
  * both platforms agree about the discriminator, the field names and the optional fields.
  */
final class IdentityContractSuite extends ScalaCheckSuite {

  private def roundTrip[A: io.circe.Codec](value: A): A =
    parser.decode[A](value.asJson.noSpaces).fold(error => fail(error.getMessage), identity)

  test("the settings document round-trips, with and without a provider") {
    val withProvider = AuthSettingsDto("oidc", Some("Example SSO"), rbacEnabled = true)
    val without = AuthSettingsDto("disabled", None, rbacEnabled = false)

    assertEquals(roundTrip(withProvider), withProvider)
    assertEquals(roundTrip(without), without)
  }

  test("the settings document's field names are the ones a browser reads") {
    val json = AuthSettingsDto("form", None, rbacEnabled = true).asJson.noSpaces

    assert(json.contains("\"authType\":\"form\""), json)
    assert(json.contains("\"rbacEnabled\":true"), json)
  }

  test("a login response round-trips through both of its shapes, discriminated by status") {
    val signedIn: LoginResponse =
      LoginResponse.SignedIn(IdentityPrincipalDto("ada", List("operators"), "session"))
    val change: LoginResponse = LoginResponse.PasswordChangeRequired("a-challenge")

    assertEquals(roundTrip(signedIn), signedIn)
    assertEquals(roundTrip(change), change)
    assert(signedIn.asJson.noSpaces.contains(s"\"status\":\"${LoginResponse.SignedInStatus}\""))
    assert(change.asJson.noSpaces.contains(s"\"status\":\"${LoginResponse.PasswordChangeStatus}\""))
  }

  test("a login response with a status nobody knows is a decode failure, not a silent success") {
    val unknown = """{"status":"maybe","principal":{"name":"ada","roles":[],"kind":"session"}}"""

    assert(parser.decode[LoginResponse](unknown).isLeft, unknown)
  }

  test("a signed-in response carries no challenge, and a required change carries no principal") {
    // The two shapes are exclusive on purpose: a caller must not be able to read a principal off a
    // response that deliberately granted none.
    val change = (LoginResponse.PasswordChangeRequired("a-challenge"): LoginResponse).asJson.noSpaces
    val signedIn =
      (LoginResponse.SignedIn(IdentityPrincipalDto("ada", Nil, "session")): LoginResponse).asJson.noSpaces

    assert(!change.contains("principal"), change)
    assert(!signedIn.contains("challenge"), signedIn)
  }

  test("a grant round-trips, including the unnamed resources whose value is absent") {
    val named = GrantDto(List("local"), "TOPIC", Some(".*"), List("VIEW", "MESSAGES_READ"))
    val unnamed = GrantDto(List("*"), "AUDIT", None, List("VIEW"))

    assertEquals(roundTrip(named), named)
    assertEquals(roundTrip(unnamed), unnamed)
    assertEquals(roundTrip(PermissionsResponse(List(named, unnamed))).permissions.size, 2)
  }

  // Strings are drawn from the whole of Unicode, not just identifiers: a password or a challenge is opaque
  // text, and a codec that mangled an escape, a quote or a non-ASCII character would refuse a real user.
  private val text: Gen[String] =
    Gen.oneOf(Gen.alphaNumStr, Gen.asciiPrintableStr, Gen.stringOf(Arbitrary.arbitrary[Char]))

  private val texts: Gen[List[String]] = Gen.listOf(text)

  private val principals: Gen[IdentityPrincipalDto] =
    for {
      name <- text
      roles <- texts
      kind <- text
    } yield IdentityPrincipalDto(name, roles, kind)

  private val grants: Gen[GrantDto] =
    for {
      clusters <- texts
      resource <- text
      value <- Gen.option(text)
      actions <- texts
      defaultRole <- Gen.oneOf(true, false)
    } yield GrantDto(clusters, resource, value, actions, defaultRole)

  private val loginResponses: Gen[LoginResponse] =
    Gen.oneOf(
      principals.map(LoginResponse.SignedIn.apply),
      text.map(LoginResponse.PasswordChangeRequired.apply)
    )

  property("any settings document round-trips") {
    forAll(text, Gen.option(text), Gen.oneOf(true, false)) { (authType, label, rbac) =>
      val dto = AuthSettingsDto(authType, label, rbac)
      assertEquals(roundTrip(dto), dto)
    }
  }

  property("any login request round-trips") {
    forAll(text, text) { (username, password) =>
      val dto = LoginRequest(username, password)
      assertEquals(roundTrip(dto), dto)
    }
  }

  property("any principal round-trips, keeping the order of its roles") {
    forAll(principals)(dto => assertEquals(roundTrip(dto), dto))
  }

  property("any login response round-trips through whichever shape it has") {
    forAll(loginResponses)(dto => assertEquals(roundTrip(dto), dto))
  }

  property("any change-password request round-trips") {
    forAll(text, text) { (challenge, newPassword) =>
      val dto = ChangePasswordRequest(challenge, newPassword)
      assertEquals(roundTrip(dto), dto)
    }
  }

  property("any grant round-trips, the default-role flag included") {
    forAll(grants)(dto => assertEquals(roundTrip(dto), dto))
  }

  property("any permissions response round-trips") {
    forAll(Gen.listOf(grants)) { list =>
      val dto = PermissionsResponse(list)
      assertEquals(roundTrip(dto), dto)
    }
  }

  property("any OIDC start response round-trips") {
    forAll(text, text) { (url, state) =>
      val dto = OidcStartResponse(url, state)
      assertEquals(roundTrip(dto), dto)
    }
  }

  property("any OIDC callback request round-trips") {
    forAll(text, text) { (code, state) =>
      val dto = OidcCallbackRequest(code, state)
      assertEquals(roundTrip(dto), dto)
    }
  }

  property("a grant from a producer that predates defaultRole decodes as not a default-role grant") {
    forAll(grants) { grant =>
      val legacy = grant.asJson.mapObject(_.remove("defaultRole")).noSpaces

      assert(!legacy.contains("defaultRole"), legacy)
      assertEquals(parser.decode[GrantDto](legacy), Right(grant.copy(defaultRole = false)))
    }
  }

  test("every published endpoint declares what it needs permission for") {
    // The same rule every other service's contract suite applies. An endpoint added next year with no
    // declaration is a build failure here rather than a hole nobody notices.
    val undeclared = IdentityEndpoints.all.filter(endpoint => EndpointAuthorization.of(endpoint).isEmpty)

    assertEquals(undeclared.flatMap(_.info.name), Nil)
  }

  test("every published endpoint has a name, and the names are unique") {
    val names = IdentityEndpoints.all.flatMap(_.info.name)

    assertEquals(names.size, IdentityEndpoints.all.size)
    assertEquals(names.distinct.size, names.size)
  }

  test("every path starts at the identity segment and never at the public prefix") {
    // `/api/v1` belongs to the gateway. A service that declared it would be publishing a second public
    // surface, which is the drift the architecture forbids.
    val paths = IdentityEndpoints.all.map(_.show)

    assert(paths.forall(_.contains(IdentityEndpoints.Segment)), paths.toString)
    assert(paths.forall(!_.contains("/api/")), paths.toString)
  }

  test("sensitive wire DTOs redact passwords, challenges, and OAuth codes/states in toString") {
    val login = LoginRequest("ada", "super-secret-password")
    val changeRequired: LoginResponse = LoginResponse.PasswordChangeRequired("secret-challenge-token")
    val signedIn: LoginResponse = LoginResponse.SignedIn(IdentityPrincipalDto("ada", List("ops"), "session"))
    val changePassword = ChangePasswordRequest("secret-challenge-token", "new-secret-password")
    val oidcStart =
      OidcStartResponse("https://idp.example/auth?state=secret-csrf-state&nonce=n1", "secret-csrf-state")
    val oidcCallback = OidcCallbackRequest("secret-auth-code", "secret-csrf-state")

    assert(!login.toString.contains("super-secret-password"), login.toString)
    assert(login.toString.contains("ada"), login.toString)
    assert(login.toString.contains("***"), login.toString)

    assert(!changeRequired.toString.contains("secret-challenge-token"), changeRequired.toString)
    assert(changeRequired.toString.contains("***"), changeRequired.toString)
    assert(signedIn.toString.contains("ada"), signedIn.toString)

    assert(!changePassword.toString.contains("secret-challenge-token"), changePassword.toString)
    assert(!changePassword.toString.contains("new-secret-password"), changePassword.toString)
    assert(changePassword.toString.contains("***"), changePassword.toString)

    assert(!oidcStart.toString.contains("secret-csrf-state"), oidcStart.toString)
    assert(!oidcStart.toString.contains("nonce=n1"), oidcStart.toString)
    assert(oidcStart.toString.contains("***"), oidcStart.toString)

    assert(!oidcCallback.toString.contains("secret-auth-code"), oidcCallback.toString)
    assert(!oidcCallback.toString.contains("secret-csrf-state"), oidcCallback.toString)
    assert(oidcCallback.toString.contains("***"), oidcCallback.toString)
  }

  test("Schema[LoginResponse] declares a status discriminator and required status enum on every variant") {
    val schema = summon[Schema[LoginResponse]]
    val coproduct = schema.schemaType match {
      case cp: SchemaType.SCoproduct[LoginResponse] => cp
      case other => fail(s"expected SCoproduct for LoginResponse, got $other")
    }

    val discriminator = coproduct.discriminator.getOrElse(fail("expected SDiscriminator on LoginResponse"))
    assertEquals(discriminator.name, FieldName("status"))

    val expectedByStatus = Map(
      LoginResponse.SignedInStatus -> Schema.SName("kui.identity.contract.dto.LoginResponse.SignedIn"),
      LoginResponse.PasswordChangeStatus -> Schema.SName(
        "kui.identity.contract.dto.LoginResponse.PasswordChangeRequired"
      )
    )
    assertEquals(discriminator.mapping.map((k, ref) => k -> ref.name), expectedByStatus)

    val subtypeByName = coproduct.subtypes.flatMap(s => s.name.map(_ -> s)).toMap
    expectedByStatus.foreach { (wireStatus, sname) =>
      val sub = subtypeByName.getOrElse(sname, fail(s"missing subtype $sname"))
      val product = sub.schemaType match {
        case p: SchemaType.SProduct[?] => p
        case other => fail(s"expected SProduct for $sname, got $other")
      }
      val statusField = product.fields
        .find(_.name == FieldName("status"))
        .getOrElse(fail(s"missing 'status' field on $sname"))
      assert(!statusField.schema.isOptional, s"'status' must be required on $sname")
      val enumValues = statusField.schema.validator match {
        case Validator.Enumeration(values, _, _) => values.map(_.toString)
        case other => fail(s"expected Enumeration validator for 'status' on $sname, got $other")
      }
      assertEquals(enumValues, List(wireStatus))
    }

    val signedIn: LoginResponse = LoginResponse.SignedIn(IdentityPrincipalDto("ada", List("ops"), "session"))
    val change: LoginResponse = LoginResponse.PasswordChangeRequired("challenge-token")
    assertEquals(
      coproduct.subtypeSchema(signedIn).flatMap(_.schema.name),
      Some(Schema.SName("kui.identity.contract.dto.LoginResponse.SignedIn"))
    )
    assertEquals(
      coproduct.subtypeSchema(change).flatMap(_.schema.name),
      Some(Schema.SName("kui.identity.contract.dto.LoginResponse.PasswordChangeRequired"))
    )
  }
}
