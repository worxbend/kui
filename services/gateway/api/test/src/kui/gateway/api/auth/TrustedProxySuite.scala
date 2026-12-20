package kui.gateway.api.auth

import cats.syntax.all.*
import io.circe.parser.decode

import kui.config.AuthConfig
import kui.gateway.api.GatewayTestServer
import kui.gateway.contract.dto.AuthMeResponse
import kui.testkit.KuiIOSuite

final class TrustedProxySuite extends KuiIOSuite {
  test("forwarded chain stops at the first untrusted hop and ignores spoofed prefixes") {
    assertEquals(
      ClientAddress
        .resolve("127.0.0.1", List("203.0.113.9, 198.51.100.2, 10.0.0.1"), Set("127.0.0.1", "10.0.0.1")),
      "198.51.100.2"
    )
    assertEquals(ClientAddress.resolve("198.51.100.2", List("203.0.113.9"), Set("127.0.0.1")), "198.51.100.2")
  }

  test("malformed, duplicate and hostname forwarding headers fall back to the socket") {
    List(
      List("example.com"),
      List("198.51.100.2,"),
      List("1.2.3.4", "5.6.7.8"),
      List("999.1.1.1"),
      List("[::1]:8080")
    ).foreach { headers =>
      assertEquals(ClientAddress.resolve("127.0.0.1", headers, Set("127.0.0.1")), "127.0.0.1")
    }
    assertEquals(
      ClientAddress.resolve("::1", List("2001:db8::1"), Set("0:0:0:0:0:0:0:1")),
      "2001:db8:0:0:0:0:0:1"
    )
    // A malformed hop encountered before any untrusted IP is reached still falls back to the socket.
    assertEquals(
      ClientAddress
        .resolve("127.0.0.1", List("198.51.100.2, bad-hop, 10.0.0.1"), Set("127.0.0.1", "10.0.0.1")),
      "127.0.0.1"
    )
  }

  test("spoofed non-IP prefixes and overlong prefixes do not force fallback to the trusted proxy IP") {
    val trusted = Set("127.0.0.1", "10.0.0.1")

    List(
      "x, 203.0.113.5",
      "x, 203.0.113.5, 10.0.0.1",
      ", 203.0.113.5",
      "example.com, [::1]:8080, 203.0.113.5, 10.0.0.1",
      (List.fill(40)("192.0.2.1") :+ "203.0.113.5").mkString(", "),
      (List.fill(40)("spoofed") ++ List("203.0.113.5", "10.0.0.1")).mkString(", ")
    ).foreach { header =>
      assertEquals(ClientAddress.resolve("127.0.0.1", List(header), trusted), "203.0.113.5", header)
    }

    // All-trusted chains remain bounded at 32 hops from the right.
    val exactly32Trusted = ("10.0.0.2" :: List.fill(31)("10.0.0.1")).mkString(", ")
    val tooManyTrusted = ("10.0.0.2" :: List.fill(32)("10.0.0.1")).mkString(", ")
    val trustedThree = Set("127.0.0.1", "10.0.0.1", "10.0.0.2")
    assertEquals(ClientAddress.resolve("127.0.0.1", List(exactly32Trusted), trustedThree), "10.0.0.2")
    assertEquals(ClientAddress.resolve("127.0.0.1", List(tooManyTrusted), trustedThree), "127.0.0.1")
  }

  test("a spoofed X-Forwarded-For prefix cannot collapse a client into the proxy's rate-limit bucket") {
    val auth = AuthConfig.Default.copy(trustedProxies = Set("127.0.0.1", "::1"))
    GatewayTestServer.resource(auth = auth).use { server =>
      for {
        me <- server.get("/api/v1/auth/me")
        headers = Map(
          "Cookie" -> me.header("Set-Cookie").get.takeWhile(_ != ';'),
          SessionMiddleware.CsrfHeaderName -> decode[AuthMeResponse](me.body).toOption.get.csrfToken
        )
        attempt = (xff: String) =>
          server.postJson(
            "/api/v1/auth/password",
            """{"challenge":"x","newPassword":"long-password"}""",
            headers + ("X-Forwarded-For" -> xff)
          )
        spent <- (1 to 10).toList.traverse(_ => attempt("spoofed-prefix, 203.0.113.77"))
        blocked <- attempt("different-garbage, 203.0.113.77")
        otherClient <- attempt("203.0.113.88")
      } yield {
        assert(spent.forall(_.code.code == 501), spent.map(_.code.code).toString)
        assertEquals(blocked.code.code, 429, blocked.body)
        assertEquals(otherClient.code.code, 501, otherClient.body)
      }
    }
  }

  test("an IPv6 client is budgeted by the /64 it controls and an IPv4 client by its address") {
    // One IPv6 host picks its own interface identifier inside a /64 it was delegated, so a budget per full
    // address is a budget per request to anyone who rotates the low 64 bits.
    assertEquals(ClientAddress.bucket("2001:db8:1:2:aaaa::1"), "2001:db8:1:2:0:0:0:0/64")
    assertEquals(
      ClientAddress.bucket("2001:db8:1:2:aaaa::1"),
      ClientAddress.bucket("2001:db8:1:2:ffff:ffff:ffff:fffe"),
      "two addresses in one /64 must share a bucket"
    )
    assertNotEquals(
      ClientAddress.bucket("2001:db8:1:2::1"),
      ClientAddress.bucket("2001:db8:1:3::1"),
      "two different /64s must not share a bucket"
    )
    // Uncompressed and compressed spellings of one network are one bucket.
    assertEquals(ClientAddress.bucket("2001:0db8:0001:0002:0:0:0:9"), ClientAddress.bucket("2001:db8:1:2::9"))

    assertEquals(ClientAddress.bucket("198.51.100.7"), "198.51.100.7")
    assertNotEquals(ClientAddress.bucket("198.51.100.7"), ClientAddress.bucket("198.51.100.8"))
    // An IPv4-mapped address is the IPv4 client it maps, not a second, wider bucket for it.
    assertEquals(ClientAddress.bucket("::ffff:198.51.100.7"), "198.51.100.7")
    assertEquals(
      ClientAddress.bucket(ClientAddress.resolve("::ffff:198.51.100.7", Nil, Set.empty)),
      "198.51.100.7"
    )
    // Nothing that is not an IP literal is parsed (and so nothing can cause a lookup); it is its own key.
    assertEquals(ClientAddress.bucket("unknown"), "unknown")
    assertEquals(ClientAddress.bucket("example.com"), "example.com")
  }

  test("rotating the low 64 bits of an IPv6 address does not buy a fresh password budget") {
    // End to end over the real limiter, through a trusted proxy, against the same budget the case below
    // spends: ten from one address in a /64, the eleventh from another address in that /64, and one from a
    // different /64 that still has its own allowance.
    val auth = AuthConfig.Default.copy(trustedProxies = Set("127.0.0.1", "::1"))
    GatewayTestServer.resource(auth = auth).use { server =>
      for {
        me <- server.get("/api/v1/auth/me")
        headers = Map(
          "Cookie" -> me.header("Set-Cookie").get.takeWhile(_ != ';'),
          SessionMiddleware.CsrfHeaderName -> decode[AuthMeResponse](me.body).toOption.get.csrfToken
        )
        attempt = (address: String) =>
          server.postJson(
            "/api/v1/auth/password",
            """{"challenge":"x","newPassword":"long-password"}""",
            headers + ("X-Forwarded-For" -> address)
          )
        spent <- (1 to 10).toList.traverse(index => attempt(s"2001:db8:7:7::$index"))
        rotated <- attempt("2001:db8:7:7:dead:beef:0:1")
        elsewhere <- attempt("2001:db8:7:8::1")
      } yield {
        assert(spent.forall(_.code.code == 501), spent.map(_.code.code).toString)
        assertEquals(rotated.code.code, 429, rotated.body)
        assertEquals(elsewhere.code.code, 501, elsewhere.body)
      }
    }
  }

  List(false, true).foreach { trusted =>
    test(
      s"forwarded clients have separate password budgets only through an explicit trusted proxy: $trusted"
    ) {
      val auth = AuthConfig.Default.copy(trustedProxies =
        if trusted then Set("127.0.0.1", "::1") else Set.empty
      )
      GatewayTestServer.resource(auth = auth).use { server =>
        for {
          me <- server.get("/api/v1/auth/me")
          headers = Map(
            "Cookie" -> me.header("Set-Cookie").get.takeWhile(_ != ';'),
            SessionMiddleware.CsrfHeaderName -> decode[AuthMeResponse](me.body).toOption.get.csrfToken
          )
          responses <- (1 to 11).toList.traverse { index =>
            val address = if index <= 10 then "198.51.100.1" else "198.51.100.2"
            server.postJson(
              "/api/v1/auth/password",
              """{"challenge":"x","newPassword":"long-password"}""",
              headers + ("X-Forwarded-For" -> address)
            )
          }
        } yield {
          assert(responses.take(10).forall(_.code.code == 501))
          assertEquals(responses.last.code.code, if trusted then 501 else 429)
        }
      }
    }
  }
}
