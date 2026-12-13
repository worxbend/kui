package kui.cluster.api

import java.nio.charset.StandardCharsets

import cats.effect.IO
import io.circe.Json
import io.circe.parser.parse
import io.circe.syntax.*
import munit.CatsEffectSuite
import sttp.client4.*
import sttp.model.Uri

import kui.cluster.contract.dto.{MessageBrowserSettingsDto, UiAppearanceDto}
import kui.contracts.{HttpHeaders, KuiEndpoint}
import kui.kernel.error.ErrorCode
import kui.security.RequestDigests

/** Boundary validation and round-trip tests for principal-scoped UI and message browser settings routes. */
final class UiSettingsRoutesSuite extends CatsEffectSuite {

  private val cluster = ClusterFixtures.profile(id = ClusterTestServer.Cluster)
  private val uiPath = s"/internal/v1/clusters/${cluster.id.value}/settings/ui"
  private val messagesPath = s"/internal/v1/clusters/${cluster.id.value}/settings/messages"

  private def put(server: ClusterTestServer, path: String, body: Json): IO[Response[String]] = {
    val payload = body.noSpaces
    val digest = RequestDigests.of("PUT", path, payload.getBytes(StandardCharsets.UTF_8))

    ClusterTestServer.token(digest = digest).flatMap { token =>
      basicRequest
        .put(Uri.unsafeParse(s"http://cluster$path"))
        .header(KuiEndpoint.PrincipalHeader, token.value)
        .header(HttpHeaders.Csrf, "a-csrf-token")
        .header("Content-Type", "application/json")
        .body(payload)
        .response(asStringAlways)
        .send(server.backend)
    }
  }

  private def code(response: Response[String]): Option[String] =
    parse(response.body).toOption.flatMap(_.hcursor.get[String]("code").toOption)

  test("putUiSettingsAcceptsValidAppearance") {
    val dto = UiAppearanceDto(theme = "dark", accent = "teal", density = "compact")

    ClusterTestServer.resource(profiles = List(cluster)).use(put(_, uiPath, dto.asJson)).map { response =>
      assertEquals(response.code.code, 200, response.body)
      assertEquals(parse(response.body).flatMap(_.as[UiAppearanceDto]), Right(dto))
    }
  }

  test("putUiSettingsAccumulatesEveryInvalidFieldWithDerivedAllowedValues") {
    val invalid = UiAppearanceDto(theme = "neon", accent = "magenta", density = "cramped")

    ClusterTestServer.resource(profiles = List(cluster)).use(put(_, uiPath, invalid.asJson)).map { response =>
      assertEquals(response.code.code, 400, response.body)
      assertEquals(code(response), Some(ErrorCode.Validation.wire))
      assert(response.body.contains("must be one of auto, light, dark"), response.body)
      assert(response.body.contains("must be one of blue, teal, green, amber"), response.body)
      assert(response.body.contains("must be one of comfortable, compact"), response.body)
    }
  }

  test("putMessageBrowserSettingsAcceptsValidSettings") {
    val dto = MessageBrowserSettingsDto(pageSize = 250, mode = "infinite")

    ClusterTestServer.resource(profiles = List(cluster)).use(put(_, messagesPath, dto.asJson)).map {
      response =>
        assertEquals(response.code.code, 200, response.body)
        assertEquals(parse(response.body).flatMap(_.as[MessageBrowserSettingsDto]), Right(dto))
    }
  }

  test("putMessageBrowserSettingsAccumulatesInvalidPageSizeAndMode") {
    val invalid = MessageBrowserSettingsDto(pageSize = 0, mode = "scroll")

    ClusterTestServer.resource(profiles = List(cluster)).use(put(_, messagesPath, invalid.asJson)).map {
      response =>
        assertEquals(response.code.code, 400, response.body)
        assertEquals(code(response), Some(ErrorCode.Validation.wire))
        assert(response.body.contains("pageSize"), response.body)
        assert(response.body.contains("must be one of pages, infinite"), response.body)
    }
  }
}
