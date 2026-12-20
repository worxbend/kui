package kui.config

import java.net.InetAddress

import org.scalacheck.Gen
import org.scalacheck.Prop.forAllNoShrink

import kui.testkit.KuiSuite

/** That an operator cannot point KUI at an address it must not call.
  *
  * `ARCHITECTURE.md` §14 is the rule; the reason is server-side request forgery. KUI fetches addresses
  * supplied in configuration, so a URL such as `http://169.254.169.254/` — the address a cloud instance uses
  * to hand out its own credentials — would turn a configuration field into a way of reading a private network
  * through KUI's own network position.
  */
final class UrlPolicySuite extends KuiSuite {

  private def accepted(raw: String, policy: UrlPolicy): Boolean =
    SafeUrl.from(raw, policy).isRight

  private val privateAddresses = List(
    "http://169.254.169.254/latest/meta-data/",
    "http://[::1]/",
    "http://10.0.0.1/",
    "http://192.168.1.1/",
    "http://172.16.0.1/",
    "http://127.0.0.1:8080/",
    "http://localhost:8080/"
  )

  privateAddresses.foreach { url =>
    test(s"Strict refuses $url and Dev accepts it") {
      assert(!accepted(url, UrlPolicy.Strict), s"$url was accepted under the strict policy")
      assert(accepted(url, UrlPolicy.Dev), s"$url was refused under the dev policy")
    }
  }

  test("a public host is accepted under both policies") {
    assert(accepted("https://registry.example.com:8081", UrlPolicy.Strict))
    assert(accepted("https://registry.example.com:8081", UrlPolicy.Dev))
  }

  /** The same two addresses as above, written the ways an attacker would write them.
    *
    * `2130706433` is `127.0.0.1` in plain decimal, `0x7f000001` the same number in hexadecimal and
    * `017700000001` in octal; `127.1` is the short form the C library has always accepted. The `::ffff:`
    * prefix is an IPv4-mapped IPv6 address, which every resolver unwraps back to the IPv4 address inside it.
    * Each of these reaches exactly the same host as the spelling above, so a check that refuses one and
    * accepts another is not a check at all.
    */
  private val disguisedAddresses = List(
    "http://2130706433:8080/",
    "http://0x7f000001:8080/",
    "http://017700000001:8080/",
    "http://127.1:8080/",
    "http://[::ffff:127.0.0.1]:8080/",
    "http://[::ffff:169.254.169.254]/latest/meta-data/",
    "http://2852039166/latest/meta-data/", // 169.254.169.254 in decimal
    "http://0xa000001/", // 10.0.0.1 in hexadecimal
    "http://[::ffff:0a00:0001]/" // 10.0.0.1 mapped into IPv6
  )

  disguisedAddresses.foreach { url =>
    test(s"Strict refuses $url, which is a loopback or metadata address in disguise") {
      assert(!accepted(url, UrlPolicy.Strict), s"$url was accepted under the strict policy")
    }
  }

  /** Spellings that the strict policy accepted until the host was normalized before it was classified.
    *
    * The first two are `127.0.0.1` with zero padding, which `strtoul` skips but a length bound on the padded
    * text did not: the part was "not a number", so the host was a name, so it was public. The rest are IPv6
    * literals with a zone id, which `URI.getHost` returns inside the brackets; the zone made
    * `InetAddress.getByName` look up a network interface that does not exist, the lookup failure read as "not
    * a literal", and the check failed open. `fd00:ec2::254` is the AWS IPv6 instance-metadata address. The
    * last three are the loopback domain spelled as a fully qualified name and a name under it (RFC 6761).
    */
  private val normalizationBypasses = List(
    "http://0x00000000000007f000001/",
    "http://000000000000000177.0.0.1/",
    "http://0x0000000000000a9fea9fe/latest/meta-data/", // 169.254.169.254
    "http://[fe80::1%25eth0]/",
    "http://[fd00:ec2::254%25x]/latest/meta-data/",
    "http://[::ffff:a9fe:a9fe%25eth0]/latest/meta-data/",
    "http://[fe80::1%eth0]:8080/",
    "http://[::1%25lo]/",
    "http://localhost./",
    "http://kui.localhost/",
    "http://2130706433./"
  )

  normalizationBypasses.foreach { url =>
    test(s"Strict refuses $url, and Dev still accepts it") {
      assert(!accepted(url, UrlPolicy.Strict), s"$url was accepted under the strict policy")
      assert(accepted(url, UrlPolicy.Dev), s"$url was refused under the dev policy")
    }
  }

  test("a zone id is read without consulting this machine's network interfaces") {
    // The address is the same whichever interface the zone names, and whether or not it exists here: a
    // configuration file must validate identically on every machine.
    val expected = SafeUrl.literalAddress("[fe80::1]")
    assert(expected.exists(_.isLinkLocalAddress), s"fe80::1 did not parse: $expected")
    List("[fe80::1%25eth0]", "[fe80::1%25no-such-interface-on-any-host]", "[fe80::1%eth0]", "[fe80::1%251]")
      .foreach(host => assertEquals(SafeUrl.literalAddress(host), expected, host))
  }

  test("a bracketed host that is not an IPv6 literal is not parsed as one, and is never resolved") {
    List(
      "[1:2:3:4:5:6:7:8:9]",
      "[zz::1]",
      "[example.com]",
      "[]",
      "[dead:beef]",
      "[1:2:3]",
      "[127.0.0.1:8080]",
      "[:::]",
      "[1::2::3]",
      "[1:2:3:4:5:6:7:8::]",
      "[1:2:3:4:5:6::192.0.2.1]",
      "[192.0.2.1::]",
      "[::ffff:010.0.0.1]",
      "dead:beef",
      "1:2:3",
      "127.0.0.1:8080",
      ":::"
    ).foreach { host =>
      assertEquals(SafeUrl.literalAddress(host), None, host)
    }
  }

  test("IpLiteral.canonical parses strict decimal IPv4 and RFC 4291 IPv6 without DNS") {
    assertEquals(IpLiteral.canonical("0.0.0.0"), Some("0.0.0.0"))
    assertEquals(IpLiteral.canonical("127.0.0.1"), Some("127.0.0.1"))
    assertEquals(IpLiteral.canonical("255.255.255.255"), Some("255.255.255.255"))
    assertEquals(IpLiteral.canonical("::"), Some("0:0:0:0:0:0:0:0"))
    assertEquals(IpLiteral.canonical("::1"), Some("0:0:0:0:0:0:0:1"))
    assertEquals(IpLiteral.canonical("2001:db8::1"), Some("2001:db8:0:0:0:0:0:1"))
    assertEquals(IpLiteral.canonical("2001:0db8:0000:0000:0000:0000:0000:0001"), Some("2001:db8:0:0:0:0:0:1"))
    assertEquals(IpLiteral.canonical("1:2:3:4:5:6:7::"), Some("1:2:3:4:5:6:7:0"))
    assertEquals(IpLiteral.canonical("::2:3:4:5:6:7:8"), Some("0:2:3:4:5:6:7:8"))
    assertEquals(IpLiteral.canonical("64:ff9b::192.0.2.1"), Some("64:ff9b:0:0:0:0:c000:201"))
    assertEquals(IpLiteral.canonical("::ffff:192.0.2.1"), Some("192.0.2.1"))
    assertEquals(IpLiteral.canonical("::ffff:c000:0201"), Some("192.0.2.1"))
    assertEquals(IpLiteral.canonical("0:0:0:0:0:ffff:127.0.0.1"), Some("127.0.0.1"))

    List(
      "",
      "dead:beef",
      "1:2:3",
      "127.0.0.1:8080",
      ":::",
      "[1:2:3:4:5:6:7:8:9]",
      "1:2:3:4:5:6:7:8:9",
      ":1",
      "1:",
      "::1:",
      ":1::",
      "1::2::3",
      "12345::1",
      "1:2:3:4:5:6:7:8::",
      "1:2:3:4:5:6::192.0.2.1",
      "192.0.2.1::",
      "::ffff:010.0.0.1",
      "::ffff:256.0.0.1",
      "010.0.0.1",
      "10.00.0.1",
      "10.0.0.01",
      "127.1",
      "2130706433",
      "0x7f000001",
      "fe80::1%eth0",
      "[::1]"
    ).foreach { malformed =>
      assertEquals(IpLiteral.canonical(malformed), None, malformed)
    }
  }

  test("a zone id makes even a global IPv6 address non-public") {
    // RFC 4007 §6: a zone only has meaning for an address of non-global scope. A zoned literal is therefore
    // something on a local link, whatever its digits say, and the strict policy fails closed on it.
    val zoned = "https://[2606:2800:220:1:248:1893:25c8:1946%25eth0]/"
    assert(!accepted(zoned, UrlPolicy.Strict), s"$zoned was accepted under the strict policy")
    assert(accepted(zoned, UrlPolicy.Dev), s"$zoned was refused under the dev policy")
  }

  test("a public address written in an unusual form is still accepted") {
    // The disguise check must not swallow ordinary public addresses, in any spelling.
    assert(accepted("https://93.184.216.34/", UrlPolicy.Strict))
    assert(accepted("https://[2606:2800:220:1:248:1893:25c8:1946]/", UrlPolicy.Strict))
    assert(accepted("https://[2001:4860:4860::8888]/", UrlPolicy.Strict))
    // 93.184.216.34 again, padded: dropping the padding must not turn a public address into a refusal.
    assert(accepted("https://0x000000000000005db8d822/", UrlPolicy.Strict))
    assert(accepted("https://00000000000135556154042/", UrlPolicy.Strict))
    assert(accepted("https://example.com./", UrlPolicy.Strict))
  }

  private val rfc6890SpecialAddresses = List(
    "http://0.0.0.1/", // 0.0.0.0/8 this network
    "http://192.0.0.1/", // 192.0.0.0/24 IETF protocol assignments
    "http://192.0.2.1/", // 192.0.2.0/24 TEST-NET-1
    "http://198.18.0.1/", // 198.18.0.0/15 benchmarking
    "http://198.19.255.254/", // 198.18.0.0/15 benchmarking
    "http://198.51.100.1/", // 198.51.100.0/24 TEST-NET-2
    "http://203.0.113.1/", // 203.0.113.0/24 TEST-NET-3
    "http://240.0.0.1/", // 240.0.0.0/4 reserved
    "http://255.255.255.255/", // broadcast
    "http://[64:ff9b::169.254.169.254]/latest/meta-data/", // NAT64 well-known
    "http://[64:ff9b:1::1]/", // NAT64 local-use
    "http://[::169.254.169.254]/", // IPv4-compatible ::/96
    "http://[::ffff:0:169.254.169.254]/", // IPv4-translated ::ffff:0:0:0/96
    "http://[2002:a9fe:a9fe::1]/", // 6to4 2002::/16
    "http://[2001::1]/", // Teredo 2001::/32
    "http://[100::1]/", // Discard 100::/64
    "http://[2001:db8::1]/", // Documentation 2001:db8::/32
    "http://0.example.test/", // textual 0. prefix
    "http://240.example.test/", // textual 240.-255. prefix
    "http://255.example.test/"
  )

  rfc6890SpecialAddresses.foreach { url =>
    test(s"Strict refuses RFC 6890 non-globally-reachable $url and Dev accepts it") {
      assert(!accepted(url, UrlPolicy.Strict), s"$url was accepted under Strict")
      assert(accepted(url, UrlPolicy.Dev), s"$url was refused under Dev")
    }
  }

  test("allowsAddress requires allowLoopback for 0.0.0.0/8 and IPv4-embedding IPv6 loopback addresses") {
    val loopbackOnly = UrlPolicy.Strict.copy(allowLoopback = true)
    val privateOnly = UrlPolicy.Strict.copy(allowPrivate = true)
    val loopbackEmbedded = List(
      InetAddress.getByName("0.0.0.1"),
      InetAddress.getByName("::127.0.0.1"),
      InetAddress.getByName("::0.0.0.2"),
      InetAddress.getByName("::ffff:0:127.0.0.1"),
      InetAddress.getByName("::ffff:0:0.0.0.1"),
      InetAddress.getByName("64:ff9b::127.0.0.1"),
      InetAddress.getByName("64:ff9b::0.0.0.1"),
      InetAddress.getByName("2002:7f00:0001::1"),
      InetAddress.getByName("2002:0000:0001::1")
    )

    loopbackEmbedded.foreach { address =>
      assert(!UrlPolicy.allowsAddress(address, UrlPolicy.Strict), s"Strict allowed $address")
      assert(!UrlPolicy.allowsAddress(address, privateOnly), s"allowPrivate alone allowed $address")
      assert(UrlPolicy.allowsAddress(address, loopbackOnly), s"allowLoopback refused $address")
      assert(UrlPolicy.allowsAddress(address, UrlPolicy.Dev), s"Dev refused $address")
    }

    val nonPublicNonLoopback = List(
      InetAddress.getByName("192.0.0.1"),
      InetAddress.getByName("198.18.0.1"),
      InetAddress.getByName("240.0.0.1"),
      InetAddress.getByName("255.255.255.255"),
      InetAddress.getByName("64:ff9b::169.254.169.254"),
      InetAddress.getByName("64:ff9b:1::1"),
      InetAddress.getByName("::169.254.169.254"),
      InetAddress.getByName("::ffff:0:169.254.169.254"),
      InetAddress.getByName("2002:a9fe:a9fe::1"),
      InetAddress.getByName("2001::1"),
      InetAddress.getByName("100::1"),
      InetAddress.getByName("2001:db8::1")
    )

    nonPublicNonLoopback.foreach { address =>
      assert(!UrlPolicy.allowsAddress(address, UrlPolicy.Strict), s"Strict allowed $address")
      assert(!UrlPolicy.allowsAddress(address, loopbackOnly), s"allowLoopback alone allowed $address")
      assert(UrlPolicy.allowsAddress(address, privateOnly), s"allowPrivate refused $address")
    }

    assert(UrlPolicy.allowsAddress(InetAddress.getByName("93.184.216.34"), UrlPolicy.Strict))
    assert(UrlPolicy.allowsAddress(InetAddress.getByName("2001:4860:4860::8888"), UrlPolicy.Strict))
  }

  test("SafeUrl errors and redactUserInfo never echo URL credentials") {
    val secret = "s3cret-p@ss-99"
    val urlsWithCredentials = List(
      s"ftp://alice:$secret@example.com/file",
      s"http://alice:$secret@bad host/path",
      s"http://alice:$secret@:8080/path",
      s"http://alice:$secret@127.0.0.1:8080/path",
      s"https://alice:$secret@example.com/path"
    )
    urlsWithCredentials.foreach { raw =>
      val redacted = SafeUrl.redactUserInfo(raw)
      assert(!redacted.contains(secret), s"redactUserInfo leaked secret: $redacted")
      assert(redacted.contains("://***@"), s"expected redacted marker in $redacted")
      SafeUrl.from(raw, UrlPolicy.Strict) match {
        case Right(_) => fail(s"accepted URL with credentials: $raw")
        case Left(error) =>
          assert(!error.message.contains(secret), s"SafeUrl error leaked secret: ${error.message}")
      }
    }
    assertEquals(
      SafeUrl.redactUserInfo("https://example.com/a@b?x=1@2#c@d"),
      "https://example.com/a@b?x=1@2#c@d"
    )
    assertEquals(
      SafeUrl.redactUserInfo("https://example.com:8443/a@b"),
      "https://example.com:8443/a@b"
    )
    assertEquals(
      SafeUrl.redactUserInfo("https://example.com:8443?x=1@2#c@d"),
      "https://example.com:8443?x=1@2#c@d"
    )
    assertEquals(
      SafeUrl.redactUserInfo("https://[::1]:8443/a@b"),
      "https://[::1]:8443/a@b"
    )
    assertEquals(
      SafeUrl.redactUserInfo("https://[2001:db8::1]/a@b"),
      "https://[2001:db8::1]/a@b"
    )
    assertEquals(SafeUrl.redactUserInfo("alice@example.com"), "alice@example.com")
  }

  test("SafeUrl errors and redactUserInfo redact passwords containing '/', '?', or '#'") {
    val cases = List(
      ("abc/def-canary", "https://admin:abc/def-canary@registry.example.com:8081"),
      ("abc?def-canary", "https://admin:abc?def-canary@registry.example.com:8081"),
      ("abc#def-canary", "https://admin:abc#def-canary@registry.example.com:8081"),
      ("/slash-first-canary", "https://admin:/slash-first-canary@registry.example.com:8081"),
      ("?query-first-canary", "https://admin:?query-first-canary@registry.example.com:8081"),
      ("#frag-first-canary", "https://admin:#frag-first-canary@registry.example.com:8081"),
      ("123abc/def-canary", "https://admin:123abc/def-canary@registry.example.com:8081"),
      ("p@ss/word-canary", "https://admin:p@ss/word-canary@registry.example.com:8081"),
      ("anon/pass-canary", "https://:anon/pass-canary@registry.example.com:8081"),
      ("badhost/pass-canary", "http://alice:badhost/pass-canary@bad host/path")
    )

    cases.foreach { (secret, raw) =>
      val redacted = SafeUrl.redactUserInfo(raw)
      assert(!redacted.contains(secret), s"redactUserInfo leaked secret for $raw: $redacted")
      assert(!redacted.contains("canary"), s"redactUserInfo leaked secret tail for $raw: $redacted")
      assert(redacted.contains("://***@"), s"expected redacted marker in $redacted")

      List(UrlPolicy.Strict, UrlPolicy.Dev).foreach { policy =>
        SafeUrl.from(raw, policy) match {
          case Right(_) => fail(s"accepted malformed credentialed URL $raw under $policy")
          case Left(error) =>
            assert(!error.message.contains(secret), s"SafeUrl error leaked secret: ${error.message}")
            assert(!error.message.contains("canary"), s"SafeUrl error leaked tail: ${error.message}")
        }
      }
    }
  }

  test("a host name that merely starts with a private prefix is not mistaken for one") {
    // `fdn.example.com` starts with the letters of the IPv6 unique-local prefix, and `100.example`
    // with the carrier-grade one. Both are ordinary public names.
    assert(accepted("https://fdn.example.com", UrlPolicy.Strict))
    assert(accepted("https://100.example.com", UrlPolicy.Strict))
  }

  test("a scheme other than http or https is refused under every policy") {
    // Dev relaxes which *addresses* may be called, never which schemes. `ARCHITECTURE.md` §14
    // allows http and https and nothing else, and a policy that relaxed it for developers would
    // leave the production path as the one nobody ever exercises.
    List("ftp://x/", "file:///etc/passwd", "jar:file:///x", "gopher://x/").foreach { url =>
      assert(!accepted(url, UrlPolicy.Strict), s"$url was accepted under the strict policy")
      assert(!accepted(url, UrlPolicy.Dev), s"$url was accepted under the dev policy")
    }
  }

  test("credentials in the URL are refused under every policy") {
    assert(!accepted("http://user:pass@example.com/", UrlPolicy.Strict))
    assert(!accepted("http://user:pass@example.com/", UrlPolicy.Dev))
    assert(!accepted("http://user@example.com/", UrlPolicy.Dev))
  }

  test("a URL with no host is refused") {
    assert(!accepted("http:///path", UrlPolicy.Dev))
    assert(!accepted("not-a-url", UrlPolicy.Dev))
  }

  test("TCP port bounds and empty port suffixes are validated under every policy") {
    List(
      "https://example.com/token",
      "https://example.com:1/token",
      "https://example.com:443/token",
      "https://example.com:65535/token"
    ).foreach { valid =>
      assert(accepted(valid, UrlPolicy.Strict), s"$valid was refused under Strict")
      assert(accepted(valid, UrlPolicy.Dev), s"$valid was refused under Dev")
    }

    assert(accepted("http://[::1]:65535/token", UrlPolicy.Dev))
    assert(accepted("http://[::1]/token", UrlPolicy.Dev))

    List(
      "https://example.com:0/token",
      "https://example.com:65536/token",
      "https://example.com:99999/token",
      "https://example.com:/token",
      "http://127.0.0.1:0/token",
      "http://[::1]:/token",
      "http://[::1]:65536/token"
    ).foreach { invalid =>
      List(UrlPolicy.Strict, UrlPolicy.Dev).foreach { policy =>
        SafeUrl.from(invalid, policy) match {
          case Right(_) => fail(s"expected $invalid to be refused under $policy")
          case Left(error: kui.kernel.ValidationError.Format) =>
            assertEquals(error.field, "url")
            assertEquals(error.expected, "a URL with a valid TCP port (1-65535)")
          case Left(other) => fail(s"expected Format error for $invalid, got $other")
        }
      }
    }
  }

  test("the failure message names the field and does not echo an empty expectation") {
    SafeUrl.from("ftp://x/", UrlPolicy.Strict) match {
      case Right(_) => fail("ftp was accepted")
      case Left(error) =>
        assertEquals(error.fieldName, "url")
        assert(error.message.contains("http or https"), error.message)
    }
  }

  /** The values that must not relax the policy, and the one that must.
    *
    * There was no switch at all before this: `UrlPolicy.Strict` was the default in the loader and no
    * composition root passed anything else, so a developer running the gateway and a service as two local
    * processes, or a deployment with an OTLP collector on `http://localhost:4317`, simply could not start --
    * while both the operations guide and the design note claimed a development relaxation existed.
    */
  test("only the exact value true relaxes the policy") {
    assertEquals(UrlPolicy.fromEnv(Map(UrlPolicy.AllowPrivateUpstreams -> "true")), UrlPolicy.Dev)
    assertEquals(UrlPolicy.fromEnv(Map(UrlPolicy.AllowPrivateUpstreams -> " TRUE ")), UrlPolicy.Dev)

    List("", "1", "yes", "false", "ture", "on").foreach { value =>
      assertEquals(
        UrlPolicy.fromEnv(Map(UrlPolicy.AllowPrivateUpstreams -> value)),
        UrlPolicy.Strict,
        s"'$value' relaxed the policy"
      )
    }
  }

  test("an environment that does not mention the variable gets the strict policy") {
    assertEquals(UrlPolicy.fromEnv(Map.empty), UrlPolicy.Strict)
    assertEquals(UrlPolicy.fromEnv(Map("PATH" -> "/usr/bin")), UrlPolicy.Strict)
  }

  private val hosts: Gen[String] =
    Gen.oneOf(
      "example.com",
      "registry.internal",
      "10.0.0.1",
      "localhost",
      "169.254.169.254",
      "2130706433",
      "0x7f000001",
      "[::ffff:169.254.169.254]",
      "0x00000000000007f000001",
      "000000000000000177.0.0.1",
      "[fe80::1%25eth0]",
      "[fd00:ec2::254%25x]"
    )

  private val userInfos: Gen[String] = Gen.oneOf("", "u@", "u:p@")

  private val schemes: Gen[String] = Gen.oneOf("http", "https", "ftp", "file")

  property("no accepted URL carries credentials, under either policy") {
    forAllNoShrink(schemes, userInfos, hosts, Gen.oneOf(UrlPolicy.Strict, UrlPolicy.Dev)) {
      (scheme, userInfo, host, policy) =>
        val raw = s"$scheme://$userInfo$host/path"
        SafeUrl.from(raw, policy).isLeft || userInfo.isEmpty
    }
  }

  property("no accepted URL under the strict policy is a loopback or private address") {
    forAllNoShrink(schemes, hosts) { (scheme, host) =>
      val raw = s"$scheme://$host/path"
      val isPrivate = host != "example.com" && host != "registry.internal"
      SafeUrl.from(raw, UrlPolicy.Strict).isLeft || !isPrivate
    }
  }

  // The properties below draw addresses from whole ranges and write each one the many ways a resolver reads
  // it. The fixed list above could only ever find the spellings somebody had already thought of; the two
  // normalization bypasses were exactly the ones nobody had.

  private val octet: Gen[Int] = Gen.choose(0, 255)

  /** One address from every IPv4 range the strict policy must refuse, as its four bytes. */
  private val nonPublicIpv4: Gen[List[Int]] =
    Gen.oneOf(
      Gen.listOfN(3, octet).map(0 :: _), // this network, 0.0.0.0/8
      Gen.listOfN(3, octet).map(127 :: _), // loopback, 127.0.0.0/8
      Gen.listOfN(3, octet).map(10 :: _), // RFC 1918, 10.0.0.0/8
      Gen.zip(Gen.choose(16, 31), octet, octet).map((b, c, d) => List(172, b, c, d)), // RFC 1918, /12
      Gen.listOfN(2, octet).map(192 :: 168 :: _), // RFC 1918, 192.168.0.0/16
      octet.map(d => List(192, 0, 0, d)), // IETF protocol assignments, 192.0.0.0/24
      Gen.zip(Gen.choose(18, 19), octet, octet).map((b, c, d) => List(198, b, c, d)), // benchmarking, /15
      Gen.listOfN(2, octet).map(169 :: 254 :: _), // link-local and cloud metadata, 169.254.0.0/16
      Gen.zip(Gen.choose(64, 127), octet, octet).map((b, c, d) => List(100, b, c, d)), // CGNAT, 100.64/10
      Gen.zip(Gen.choose(240, 255), octet, octet, octet).map((a, b, c, d) => List(a, b, c, d)) // reserved /4
    )

  /** One address no range check covers: every first octet that is not loopback, private, link-local,
    * carrier-grade NAT, benchmarking, documentation, multicast or reserved.
    */
  private val publicIpv4: Gen[List[Int]] =
    Gen
      .oneOf((1 to 223).filterNot(Set(10, 100, 127, 169, 172, 192, 198, 203)))
      .flatMap(first => Gen.listOfN(3, octet).map(first :: _))

  private def sequence[A](gens: List[Gen[A]]): Gen[List[A]] =
    gens.foldRight(Gen.const(List.empty[A]))((gen, rest) => gen.flatMap(head => rest.map(head :: _)))

  /** One `inet_aton` part: decimal, or hexadecimal or octal behind any amount of zero padding. */
  private def inetAtonPart(value: Long): Gen[String] =
    Gen.zip(Gen.choose(0, 24), Gen.oneOf("0x", "0X")).flatMap { (padding, hexPrefix) =>
      val zeros = "0" * padding
      Gen.oneOf(
        value.toString,
        s"$hexPrefix$zeros${java.lang.Long.toHexString(value)}",
        s"0$zeros${java.lang.Long.toOctalString(value)}"
      )
    }

  /** `bytes` as `inet_aton` reads them: one to four parts, the last one carrying every remaining byte. */
  private def inetAton(bytes: List[Int]): Gen[String] =
    Gen.choose(1, 4).flatMap { count =>
      val leading = bytes.take(count - 1).map(_.toLong)
      val trailing = bytes.drop(count - 1).foldLeft(0L)((packed, byte) => (packed << 8) | byte.toLong)
      sequence((leading :+ trailing).map(inetAtonPart)).map(_.mkString("."))
    }

  private def ipv6Group(value: Int, padded: Boolean): String =
    if padded then f"$value%04x" else Integer.toHexString(value)

  /** An IPv6 zone id: none, the RFC 6874 spelling (`%25`) or the raw one, named or numeric. */
  private val zones: Gen[String] = Gen.oneOf("", "%25eth0", "%25x", "%eth0", "%251")

  /** `bytes` as an IPv4-mapped IPv6 literal, in dotted or hexadecimal form, with or without a zone id. */
  private def mappedIpv6(bytes: List[Int]): Gen[String] =
    for {
      prefix <- Gen.oneOf("::ffff:", "0:0:0:0:0:ffff:", "0000:0000:0000:0000:0000:ffff:")
      dotted <- Gen.oneOf(true, false)
      padded <- Gen.oneOf(true, false)
      zone <- zones
    } yield {
      val tail =
        if dotted then bytes.mkString(".")
        else
          bytes
            .grouped(2)
            .map(pair => ipv6Group(pair.foldLeft(0)((acc, b) => (acc << 8) | b), padded))
            .mkString(":")
      s"[$prefix$tail$zone]"
    }

  private val nonPublicIpv4Hosts: Gen[String] =
    nonPublicIpv4.flatMap(bytes => Gen.oneOf(inetAton(bytes), mappedIpv6(bytes)))

  /** One address from each IPv6 range the strict policy must refuse, written in full or compressed, with or
    * without a zone id: unique-local `fc00::/7` (which holds AWS's `fd00:ec2::254`), link-local `fe80::/10`
    * and multicast `ff00::/8`.
    */
  private val nonPublicIpv6Hosts: Gen[String] =
    for {
      head <- Gen.oneOf(Gen.choose(0xfc00, 0xfdff), Gen.choose(0xfe80, 0xfebf), Gen.choose(0xff00, 0xffff))
      rest <- Gen.listOfN(7, Gen.choose(0, 0xffff))
      padded <- Gen.oneOf(true, false)
      compressed <- Gen.oneOf(true, false)
      zone <- zones
    } yield {
      val literal =
        if compressed then s"${ipv6Group(head, padded)}::${ipv6Group(rest.last, padded)}"
        else (head :: rest).map(ipv6Group(_, padded)).mkString(":")
      s"[$literal$zone]"
    }

  property("the strict policy refuses every non-public IPv4 address, in every inet_aton spelling") {
    forAllNoShrink(nonPublicIpv4Hosts, Gen.oneOf("http", "https")) { (host, scheme) =>
      val raw = s"$scheme://$host/"
      assert(!accepted(raw, UrlPolicy.Strict), s"$raw was accepted under the strict policy")
    }
  }

  property("the strict policy refuses unique-local, link-local and multicast IPv6, zoned or not") {
    forAllNoShrink(nonPublicIpv6Hosts) { host =>
      val raw = s"http://$host/"
      assert(!accepted(raw, UrlPolicy.Strict), s"$raw was accepted under the strict policy")
      assert(accepted(raw, UrlPolicy.Dev), s"$raw was refused under the dev policy")
    }
  }

  property("every inet_aton or IPv4-mapped spelling of an address is read as that address") {
    // The refusal properties above cannot see the parser on its own: `java.net.URI` already turns most
    // multi-part spellings into a URL with no host. This one holds the parser to `inet_aton` directly.
    forAllNoShrink(Gen.oneOf(nonPublicIpv4, publicIpv4)) { bytes =>
      val expected = Some(InetAddress.getByAddress(bytes.map(_.toByte).toArray))
      forAllNoShrink(Gen.oneOf(inetAton(bytes), mappedIpv6(bytes))) { host =>
        assertEquals(SafeUrl.literalAddress(host), expected, host)
      }
    }
  }

  property("the strict policy refuses NAT64, 6to4, IPv4-compatible and IPv4-translated IPv6 for any IPv4") {
    val embeddedIpv6: Gen[String] =
      Gen.oneOf(nonPublicIpv4, publicIpv4).flatMap { bytes =>
        val dotted = bytes.mkString(".")
        val hexHigh = f"${(bytes(0) << 8) | bytes(1)}%04x"
        val hexLow = f"${(bytes(2) << 8) | bytes(3)}%04x"
        Gen.oneOf(
          s"[64:ff9b::$dotted]",
          s"[::$dotted]",
          s"[::ffff:0:$dotted]",
          s"[2002:$hexHigh:$hexLow::1]"
        )
      }

    forAllNoShrink(embeddedIpv6) { host =>
      val raw = s"http://$host/"
      assert(!accepted(raw, UrlPolicy.Strict), s"$raw was accepted under Strict")
      assert(accepted(raw, UrlPolicy.Dev), s"$raw was refused under Dev")
    }
  }

  property("a public IPv4 address stays accepted in every single-part spelling, however it is padded") {
    // Single-part, because those are the spellings `java.net.URI` keeps as a host; dropping the padding
    // before the length bound must not turn any of them into a refusal.
    forAllNoShrink(publicIpv4.flatMap { bytes =>
      inetAtonPart(bytes.foldLeft(0L)((packed, byte) => (packed << 8) | byte.toLong))
    }) { host =>
      val raw = s"https://$host/"
      assert(accepted(raw, UrlPolicy.Strict), s"$raw was refused under the strict policy")
    }
  }

  test("carrier-grade NAT and 172.16/12 textual checks respect exact 4-label boundaries") {
    List(
      "https://172.16.example.test/",
      "https://172.31.example.test/",
      "https://100.64.example.test/",
      "https://100.127.example.test/"
    ).foreach { refused =>
      assert(!accepted(refused, UrlPolicy.Strict), s"$refused was accepted under Strict")
      assert(accepted(refused, UrlPolicy.Dev), s"$refused was refused under Dev")
    }

    List(
      "https://172.15.example.test/",
      "https://172.32.example.test/",
      "https://172.16.example/",
      "https://172.16.a.b.c/",
      "https://172.abc.example.test/",
      "https://100.63.example.test/",
      "https://100.128.example.test/",
      "https://100.64.example/",
      "https://100.64.a.b.c/"
    ).foreach { allowed =>
      assert(accepted(allowed, UrlPolicy.Strict), s"$allowed was refused under Strict")
    }
  }

  test("inet_aton literal parser handles boundaries, zero padding, and malformed inputs") {
    assertEquals(SafeUrl.literalAddress("0"), Some(InetAddress.getByAddress(Array[Byte](0, 0, 0, 0))))
    assertEquals(SafeUrl.literalAddress("00"), Some(InetAddress.getByAddress(Array[Byte](0, 0, 0, 0))))
    assertEquals(SafeUrl.literalAddress("0x0"), Some(InetAddress.getByAddress(Array[Byte](0, 0, 0, 0))))
    assertEquals(
      SafeUrl.literalAddress("0x0000000000000000"),
      Some(InetAddress.getByAddress(Array[Byte](0, 0, 0, 0)))
    )
    assertEquals(
      SafeUrl.literalAddress("4294967295"),
      Some(InetAddress.getByAddress(Array[Byte](-1, -1, -1, -1)))
    )
    assertEquals(
      SafeUrl.literalAddress("0xffffffff"),
      Some(InetAddress.getByAddress(Array[Byte](-1, -1, -1, -1)))
    )
    assertEquals(
      SafeUrl.literalAddress("127.256"),
      Some(InetAddress.getByAddress(Array[Byte](127, 0, 1, 0)))
    )
    assertEquals(
      SafeUrl.literalAddress("127.0.65535"),
      Some(InetAddress.getByAddress(Array[Byte](127, 0, -1, -1)))
    )
    assertEquals(
      SafeUrl.literalAddress("0177.0.0.1"),
      Some(InetAddress.getByAddress(Array[Byte](127, 0, 0, 1)))
    )

    List(
      "",
      "example.com",
      ".127.0.0.1",
      "+127.0.0.1",
      "-1.0.0.1",
      "127..0.1",
      "127.0.0.1.2",
      "127.1..",
      "1.2.3.4..",
      "08.0.0.1",
      "0x.0.0.1",
      "0x1g.0.0.1",
      "0x100000000",
      "4294967296",
      "256.1"
    ).foreach { nonLiteral =>
      assertEquals(SafeUrl.literalAddress(nonLiteral), None, nonLiteral)
    }
  }

  test("mixed UrlPolicy flags enforce allowLoopback and allowPrivate independently") {
    val loopbackOnly = UrlPolicy.Strict.copy(allowLoopback = true)
    val privateOnly = UrlPolicy.Strict.copy(allowPrivate = true)

    assert(accepted("http://127.0.0.1:8080/", loopbackOnly))
    assert(!accepted("http://10.0.0.1:8080/", loopbackOnly))

    assert(!accepted("http://127.0.0.1:8080/", privateOnly))
    assert(accepted("http://10.0.0.1:8080/", privateOnly))
  }

  property("IpLiteral.canonical round-trips every dotted-quad IPv4 including high-bit octets") {
    forAllNoShrink(octet, octet, octet, octet) { (a, b, c, d) =>
      val literal = s"$a.$b.$c.$d"
      assertEquals(IpLiteral.canonical(literal), Some(literal))
      assertEquals(
        IpLiteral.parseIpv4Bytes(literal).map(_.toList),
        Some(List(a.toByte, b.toByte, c.toByte, d.toByte))
      )
    }
  }

  property("IpLiteral.parseIpv6Bytes matches InetAddress bytes across compressed and IPv4-tail forms") {
    val ipv6Forms: Gen[String] =
      for {
        groups <- Gen.listOfN(8, Gen.choose(0, 0xffff))
        v4 <- Gen.listOfN(4, octet)
        form <- Gen.oneOf(
          groups.map(g => f"$g%04x").mkString(":"),
          s"${f"${groups(0)}%x"}::${f"${groups(7)}%x"}",
          s"::${f"${groups(6)}%x"}:${f"${groups(7)}%x"}",
          s"${f"${groups(0)}%x"}:${f"${groups(1)}%x"}::",
          s"::ffff:${v4.mkString(".")}",
          s"64:ff9b::${v4.mkString(".")}",
          s"${groups.take(6).map(g => f"$g%x").mkString(":")}:${v4.mkString(".")}"
        )
      } yield form

    forAllNoShrink(ipv6Forms) { literal =>
      val expected = InetAddress.getByName(literal).getAddress.toList
      val parsed = IpLiteral.parseAddress(literal).map(_.getAddress.toList)
      assertEquals(parsed, Some(expected), literal)
    }
  }
}
