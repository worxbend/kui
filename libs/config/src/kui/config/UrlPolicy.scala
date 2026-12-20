package kui.config

import java.net.{InetAddress, URI}
import java.util.Locale

import scala.annotation.tailrec
import scala.util.Try

import kui.kernel.ValidationError

/** What a URL is allowed to look like before KUI will call it.
  *
  * KUI calls addresses that an operator typed into a configuration file: a schema registry, a Kafka Connect
  * cluster, an OTLP collector. That makes every one of them a server-side request forgery risk — the classic
  * attack is to point KUI at `http://169.254.169.254/`, the address a cloud instance uses to hand out its own
  * credentials, and read the answer back through KUI. `ARCHITECTURE.md` §14 therefore restricts outbound
  * URLs, and this type is that restriction as data so the same rule can be applied strictly in production and
  * loosely in development.
  *
  * @param allowLoopback
  *   whether `localhost`, `127.0.0.1` and `[::1]` are acceptable hosts
  * @param allowPrivate
  *   whether addresses that are not routable on the public internet — the private ranges (`10.0.0.0/8`,
  *   `172.16.0.0/12`, `192.168.0.0/16`), link-local addresses (`169.254.0.0/16`, `fe80::/10`) and the cloud
  *   metadata addresses that live inside them — are acceptable
  * @param allowedSchemes
  *   the URL schemes that may be used, lowercase
  */
final case class UrlPolicy(allowLoopback: Boolean, allowPrivate: Boolean, allowedSchemes: Set[String])

object UrlPolicy {

  /** The scheme allow-list, which is the same under every policy.
    *
    * `ARCHITECTURE.md` §14 says `http` and `https` only, with no exception for development: a `file://` or
    * `ftp://` upstream is never a legitimate KUI configuration, and relaxing it for developers would mean the
    * strict path is the one nobody exercises.
    */
  val HttpSchemes: Set[String] = Set("http", "https")

  /** The production default: public HTTP(S) addresses only. */
  val Strict: UrlPolicy = UrlPolicy(allowLoopback = false, allowPrivate = false, HttpSchemes)

  /** Development and tests, where every upstream is a container on `localhost` or on a private Docker
    * network.
    */
  val Dev: UrlPolicy = UrlPolicy(allowLoopback = true, allowPrivate = true, HttpSchemes)

  /** The environment variable that relaxes the address rule, and nothing else.
    *
    * It is an environment variable rather than a configuration key on purpose, in the same style as
    * `KUI_ALLOW_UNSIGNED`: a security relaxation should be deliberate, visible in the process's environment
    * where an operator or an auditor can see it in one place, and impossible to arrive by accident inside a
    * large YAML file that somebody copied.
    */
  val AllowPrivateUpstreams: String = "KUI_ALLOW_PRIVATE_UPSTREAMS"

  /** [[Dev]] when `KUI_ALLOW_PRIVATE_UPSTREAMS` is exactly `true`, [[Strict]] otherwise.
    *
    * Without this there was no switch at all: every composition root called the loader with the default, so a
    * loopback or private-network upstream could not be configured anywhere -- not for two local processes
    * talking to each other, not for an OTLP collector running as a sidecar on `http://localhost:4317`, and
    * not for a Kubernetes ClusterIP such as `http://10.96.4.7:8080`. The documentation described a
    * development relaxation that did not exist.
    *
    * Anything other than `true` -- unset, empty, `1`, `yes`, a typo -- leaves the strict policy in place,
    * because a security control must not be switched off by a value nobody meant as an affirmative.
    */
  def fromEnv(env: Map[String, String]): UrlPolicy =
    if env.get(AllowPrivateUpstreams).exists(_.trim.equalsIgnoreCase("true")) then Dev else Strict

  /** Check the numeric address the transport will actually dial, without performing DNS. Configuration-time
    * name validation is not an SSRF boundary: DNS can change after it.
    */
  def allowsAddress(address: InetAddress, policy: UrlPolicy): Boolean =
    if SafeUrl.isLoopbackAddress(address) then policy.allowLoopback
    else !SafeUrl.addressIsNotPubliclyRoutable(address) || policy.allowPrivate

  given CanEqual[UrlPolicy, UrlPolicy] = CanEqual.derived
}

/** A URL string that has been checked against a [[UrlPolicy]].
  *
  * It is an opaque type over `String` so that the check cannot be skipped: the only way to obtain one is
  * [[SafeUrl.from]], and every function that takes a `SafeUrl` therefore knows the policy was applied.
  * Nothing is normalised or rewritten — the value is the operator's own text, so that what appears in a log
  * or an error message is what they wrote.
  */
opaque type SafeUrl = String

object SafeUrl {

  private val Field: String = "url"

  /** Names that always mean "this machine", whatever the DNS says.
    *
    * IPv6 spellings (`::1`, `::`) are not listed: every bracketed host is parsed as an address literal, so
    * those are recognised by value, in all of their spellings, instead of by text. Every name *under*
    * `localhost` is loopback as well (see [[isLoopbackName]]).
    */
  private val LoopbackNames: Set[String] = Set("localhost", "127.0.0.1", "0.0.0.0")

  /** The domain RFC 6761 §6.3 reserves for loopback. systemd-resolved and glibc's `nss-myhostname` answer
    * `anything.localhost` with `127.0.0.1` and `::1` without asking DNS, so a name under it is this machine.
    */
  private val LoopbackDomainSuffix: String = ".localhost"

  /** The most significant digits one `inet_aton` part can have: the longest 32-bit value in any of its three
    * radixes is octal `37777777777`.
    */
  private val MaxSignificantDigits: Int = 11

  /** Checks `raw` against `policy`.
    *
    * The failure is a kernel `ValidationError` rather than a bespoke type because the caller is always either
    * the configuration loader (which turns it into one line of a startup error) or the upstream client
    * factory (which turns it into a `KUI-VALIDATION` response). Both already know how to render one.
    */
  def from(raw: String, policy: UrlPolicy): Either[ValidationError, SafeUrl] =
    for {
      uri <- parse(raw)
      _ <- schemeIsAllowed(uri, raw, policy)
      _ <- noUserInfo(uri)
      host <- hostOf(uri, raw)
      _ <- portIsValid(uri, raw)
      _ <- hostIsAllowed(host, raw, policy)
    } yield raw

  /** Builds a `SafeUrl` without checking. Reserved for tests and for literals in this repository that are
    * known-good; production code paths go through [[from]].
    */
  def unsafe(raw: String): SafeUrl = raw

  extension (u: SafeUrl) def value: String = u

  given Ordering[SafeUrl] = Ordering.String
  given CanEqual[SafeUrl, SafeUrl] = CanEqual.derived

  /** Matches authority userinfo (`user@` or `user:pass@`, including passwords containing `@`) between `://`
    * and the end of the authority component (`/`, `?`, `#`, or end of string). Because `/` is excluded, this
    * cannot span across schemes or backtrack quadratically.
    */
  private val AuthorityUserInfo = "://[^/?#]+@".r

  /** Redacts any URL authority userinfo segment (`user:pass@` right after `://`) with `***@` so misconfigured
    * URLs carrying credentials never leak plaintext passwords into startup diagnostics, logs, or API error
    * responses. Also redacts split-authority credential patterns where an unencoded `/`, `?`, or `#` inside a
    * password caused `URI` parsing to split the authority before `@`, while preserving benign URLs with `@`
    * in path, query, or fragment (including explicit numeric ports such as `https://example.com:8443/a@b`).
    */
  private[kui] def redactUserInfo(raw: String): String =
    if raw.indexOf("://") < 0 then raw
    else AuthorityUserInfo.replaceAllIn(redactSplitAuthorityUserInfo(raw), "://***@")

  private def redactSplitAuthorityUserInfo(raw: String): String =
    if raw.indexOf("://") < 0 || raw.indexOf('@') < 0 then raw
    else {
      val len = raw.length

      @tailrec
      def scanAuthority(i: Int, colonIdx: Int, sawBracket: Boolean): (Int, Int) =
        if i >= len then (colonIdx, -1)
        else {
          val c = raw.charAt(i)
          if c == '/' || c == '?' || c == '#' then (if sawBracket then -1 else colonIdx, i)
          else if Character.isWhitespace(c) then (-1, -1)
          else if c == ':' && colonIdx < 0 then scanAuthority(i + 1, i, sawBracket)
          else if (c == '[' || c == ']') && colonIdx < 0 then
            scanAuthority(i + 1, colonIdx, sawBracket = true)
          else scanAuthority(i + 1, colonIdx, sawBracket)
        }

      @tailrec
      def tokenEndFrom(i: Int): Int =
        if i >= len || Character.isWhitespace(raw.charAt(i)) then i
        else tokenEndFrom(i + 1)

      @tailrec
      def lastAtInRange(from: Int, toExclusive: Int): Int =
        if toExclusive <= from then -1
        else if raw.charAt(toExclusive - 1) == '@' then toExclusive - 1
        else lastAtInRange(from, toExclusive - 1)

      @tailrec
      def isAsciiDigits(i: Int, end: Int): Boolean =
        if i >= end then true
        else {
          val c = raw.charAt(i)
          if c >= '0' && c <= '9' then isAsciiDigits(i + 1, end) else false
        }

      val out = new java.lang.StringBuilder(len)

      @tailrec
      def loop(searchFrom: Int, copiedFrom: Int): String = {
        val schemeSep = raw.indexOf("://", searchFrom)
        if schemeSep < 0 then
          if copiedFrom == 0 then raw
          else {
            val _ = out.append(raw, copiedFrom, len)
            out.toString
          }
        else {
          val authStart = schemeSep + 3
          scanAuthority(authStart, -1, sawBracket = false) match {
            case (colonIdx, delimIdx)
                if delimIdx >= 0 && colonIdx >= authStart &&
                  !(delimIdx > colonIdx + 1 && isAsciiDigits(colonIdx + 1, delimIdx)) =>
              val tokenEnd = tokenEndFrom(delimIdx)
              val atIdx = lastAtInRange(delimIdx, tokenEnd)
              if atIdx >= delimIdx then {
                val _ = out.append(raw, copiedFrom, authStart).append("***@")
                loop(atIdx + 1, atIdx + 1)
              } else loop(tokenEnd, copiedFrom)
            case _ =>
              loop(authStart, copiedFrom)
          }
        }
      }

      loop(0, 0)
    }

  private def parse(raw: String): Either[ValidationError, URI] =
    Try(new URI(raw)).toEither.left.map(_ =>
      ValidationError.Format(Field, "an absolute http or https URL", redactUserInfo(raw))
    )

  private def schemeIsAllowed(
      uri: URI,
      raw: String,
      policy: UrlPolicy
  ): Either[ValidationError, Unit] =
    Option(uri.getScheme).map(_.toLowerCase(Locale.ROOT)) match {
      case Some(scheme) if policy.allowedSchemes.contains(scheme) => Right(())
      case _ =>
        val expected = policy.allowedSchemes.toList.sorted.mkString(" or ")
        Left(ValidationError.Format(Field, expected, redactUserInfo(raw)))
    }

  private def noUserInfo(uri: URI): Either[ValidationError, Unit] =
    if Option(uri.getUserInfo).isEmpty && Option(uri.getRawUserInfo).isEmpty then Right(())
    else
      Left(
        ValidationError.Invariant(
          Field,
          "a URL must not carry a username or password; put credentials in their own configuration " +
            "keys so they can be redacted"
        )
      )

  private def hostOf(uri: URI, raw: String): Either[ValidationError, String] =
    Option(uri.getHost).filter(_.nonEmpty) match {
      case Some(host) => Right(host.toLowerCase(Locale.ROOT))
      case None => Left(ValidationError.Format(Field, "a URL with a host name", redactUserInfo(raw)))
    }

  /** Checks that `uri` either omits the port (`-1`) or carries a valid TCP port in `1..65535`, and does not
    * end its authority with an empty port separator (`:`).
    */
  private[config] def isValidPort(uri: URI): Boolean = {
    val port = uri.getPort
    val inRange = port == -1 || (port >= 1 && port <= 65535)
    val emptyPortSuffix = Option(uri.getRawAuthority).exists(_.endsWith(":"))
    inRange && !emptyPortSuffix
  }

  private def portIsValid(uri: URI, raw: String): Either[ValidationError, Unit] =
    if isValidPort(uri) then Right(())
    else
      Left(
        ValidationError.Format(
          Field,
          "a URL with a valid TCP port (1-65535)",
          redactUserInfo(raw)
        )
      )

  private def hostIsAllowed(
      host: String,
      raw: String,
      policy: UrlPolicy
  ): Either[ValidationError, Unit] =
    if policy.allowLoopback && policy.allowPrivate then Right(())
    else
      classify(host) match {
        case HostClass.Loopback if !policy.allowLoopback =>
          val safe = redactUserInfo(raw)
          Left(
            ValidationError.Invariant(
              Field,
              s"'$safe' points at this machine; a loopback address is only allowed in development"
            )
          )
        case HostClass.NotPubliclyRoutable if !policy.allowPrivate =>
          val safe = redactUserInfo(raw)
          Left(
            ValidationError.Invariant(
              Field,
              s"'$safe' is a private, link-local or cloud-metadata address; those are refused so that " +
                "a mistyped or hostile URL cannot make KUI read a network's internal endpoints"
            )
          )
        case _ => Right(())
      }

  /** Where a URL's host leads, decided without DNS and without consulting this machine's interfaces. */
  private enum HostClass derives CanEqual {
    case Loopback, NotPubliclyRoutable, Public
  }

  /** A URL host reduced to the part that decides where a connection goes.
    *
    * `URI.getHost` keeps an IPv6 literal's brackets and its zone id: `[fe80::1%25eth0]`. Neither one selects
    * the address, and classifying the text as the URI spelled it let both through: no prefix check ever
    * matched a string that starts with `[`, and the zone id made `InetAddress.getByName` look up a network
    * interface, fail, and report "not a literal" -- so the check failed open, with an answer that depended on
    * which interfaces the validating machine happened to have.
    */
  private enum NormalizedHost {

    /** An IPv6 literal without its brackets or zone id; `zoned` records whether the URL carried one. */
    case Ipv6(literal: String, zoned: Boolean)

    /** A name or an IPv4 literal, without the trailing dot that makes a name fully qualified: `localhost.`
      * and `2130706433.` are the same hosts as `localhost` and `2130706433` to every resolver that accepts
      * them.
      */
    case Name(name: String)
  }

  /** Anything bracketed, or carrying a colon -- which no host name may contain -- is an IPv6 literal. The
    * zone id is cut at its `%`, which covers both the RFC 6874 spelling (`%25eth0`) and the raw one
    * (`%eth0`).
    */
  private def normalize(host: String): NormalizedHost =
    if host.startsWith("[") || host.contains(':') then {
      val literal = host.stripPrefix("[").stripSuffix("]")
      literal.indexOf('%') match {
        case -1 => NormalizedHost.Ipv6(literal, zoned = false)
        case zoneAt => NormalizedHost.Ipv6(literal.take(zoneAt), zoned = true)
      }
    } else NormalizedHost.Name(host.stripSuffix("."))

  /** Loopback first, then everything that is not routable on the public internet.
    *
    * Two layers for names, because neither alone is enough. The textual prefixes catch a host *name* that
    * happens to be spelled like a private address, and they never depend on DNS, so a configuration file
    * validates the same way on every machine. The numeric layer catches the spellings of the same address
    * that no prefix match can see: `2130706433`, `0x7f000001`, `017700000001`, `0x00000000007f000001` and
    * `[::ffff:169.254.169.254]` all reach exactly the same host as `127.0.0.1` and `169.254.169.254`, and the
    * operating system's resolver accepts every one of them. Only address *literals* are parsed here -- a name
    * is never resolved.
    *
    * An IPv6 host fails closed. One that does not parse as a literal is refused unless private addresses are
    * allowed, and so is one that carries a zone id: a zone only has meaning for an address of non-global
    * scope (RFC 4007 §6), so a zoned literal names something on a local link whatever its digits say.
    */
  private def classify(host: String): HostClass =
    normalize(host) match {
      case NormalizedHost.Ipv6(literal, zoned) =>
        ipv6Literal(literal) match {
          case Some(address) if isLoopbackAddress(address) => HostClass.Loopback
          case Some(address) if !zoned && !addressIsNotPubliclyRoutable(address) => HostClass.Public
          case _ => HostClass.NotPubliclyRoutable
        }
      case NormalizedHost.Name(name) =>
        val literal = ipv4Address(name)
        if isLoopbackName(name) || literal.exists(isLoopbackAddress) then HostClass.Loopback
        else if isPrivatelySpelled(name) || literal.exists(addressIsNotPubliclyRoutable) then
          HostClass.NotPubliclyRoutable
        else HostClass.Public
    }

  private[config] def isLoopbackAddress(address: InetAddress): Boolean = {
    val bytes = address.getAddress
    val ipv4LoopbackOrThisNet = bytes.length == 4 && isLoopbackOrAnyLocalIpv4(bytes(0) & 0xff)
    val embeddedIpv4Loopback =
      bytes.length == 16 && embeddedIpv4FirstOctet(bytes).exists(isLoopbackOrAnyLocalIpv4)
    address.isLoopbackAddress ||
    address.isAnyLocalAddress ||
    ipv4LoopbackOrThisNet ||
    embeddedIpv4Loopback
  }

  private def isLoopbackOrAnyLocalIpv4(firstOctet: Int): Boolean =
    firstOctet == 127 || firstOctet == 0

  private def isLoopbackName(name: String): Boolean =
    LoopbackNames.contains(name) || name.startsWith("127.") || name.endsWith(LoopbackDomainSuffix)

  /** A name spelled like a private, link-local, reserved or carrier-grade NAT address, whether or not it is a
    * literal.
    */
  private def isPrivatelySpelled(name: String): Boolean =
    name.startsWith("0.") ||
      name.startsWith("10.") ||
      name.startsWith("192.168.") ||
      name.startsWith("169.254.") ||
      isReservedFirstOctet(name) ||
      isCarrierGradeOrPrivate172(name)

  private[config] def addressIsNotPubliclyRoutable(address: InetAddress): Boolean = {
    val bytes = address.getAddress
    val nonPublicIpv4 = bytes.length == 4 && isNonPublicIpv4(bytes)
    val nonPublicIpv6 = bytes.length == 16 && isNonPublicIpv6(bytes)
    address.isLoopbackAddress ||
    address.isAnyLocalAddress ||
    address.isMulticastAddress ||
    address.isLinkLocalAddress ||
    address.isSiteLocalAddress ||
    nonPublicIpv4 ||
    nonPublicIpv6
  }

  /** RFC 6890 non-globally-reachable IPv4 ranges not already flagged by JDK's `InetAddress` predicates:
    * `0.0.0.0/8` (this network), `100.64.0.0/10` (CGNAT), `192.0.0.0/24` (IETF protocol assignments),
    * `192.0.2.0/24` / `198.51.100.0/24` / `203.0.113.0/24` (documentation), `198.18.0.0/15` (benchmarking),
    * and `240.0.0.0/4` (reserved, including broadcast `255.255.255.255`).
    */
  private def isNonPublicIpv4(bytes: Array[Byte]): Boolean = {
    val b0 = bytes(0) & 0xff
    val b1 = bytes(1) & 0xff
    val b2 = bytes(2) & 0xff
    b0 == 0 ||
    (b0 == 100 && b1 >= 64 && b1 <= 127) ||
    (b0 == 192 && b1 == 0 && (b2 == 0 || b2 == 2)) ||
    (b0 == 198 && (b1 == 18 || b1 == 19 || (b1 == 51 && b2 == 100))) ||
    (b0 == 203 && b1 == 0 && b2 == 113) ||
    b0 >= 240
  }

  /** RFC 6890 non-globally-reachable IPv6 ranges not already flagged by JDK's `InetAddress` predicates:
    * `fc00::/7` (ULA), `::/96` (IPv4-compatible), `::ffff:0:0/96` (IPv4-mapped), `::ffff:0:0:0/96`
    * (IPv4-translated), `64:ff9b::/96` (NAT64 well-known), `64:ff9b:1::/48` (NAT64 local-use), `100::/64`
    * (discard), `2001::/32` (Teredo), `2001:db8::/32` (documentation), and `2002::/16` (6to4).
    */
  private def isNonPublicIpv6(bytes: Array[Byte]): Boolean = {
    val b0 = bytes(0) & 0xff
    val b1 = bytes(1) & 0xff
    val b2 = bytes(2) & 0xff
    val b3 = bytes(3) & 0xff
    val b4 = bytes(4) & 0xff
    val b5 = bytes(5) & 0xff
    val uniqueLocal = (b0 & 0xfe) == 0xfc
    val nat64Local = b0 == 0x00 && b1 == 0x64 && b2 == 0xff && b3 == 0x9b && b4 == 0x00 && b5 == 0x01
    val discard = b0 == 0x01 && b1 == 0x00 && isZeroRange(bytes, 2, 8)
    val teredo = b0 == 0x20 && b1 == 0x01 && b2 == 0x00 && b3 == 0x00
    val documentation = b0 == 0x20 && b1 == 0x01 && b2 == 0x0d && b3 == 0xb8
    uniqueLocal ||
    embeddedIpv4FirstOctet(bytes).isDefined ||
    nat64Local ||
    discard ||
    teredo ||
    documentation
  }

  /** Extracts the first octet of the embedded IPv4 address for IPv4-embedding IPv6 prefixes (`::/96`,
    * `::ffff:0:0/96`, `::ffff:0:0:0/96`, `64:ff9b::/96`, `2002::/16`).
    */
  private def embeddedIpv4FirstOctet(bytes: Array[Byte]): Option[Int] = {
    val b0 = bytes(0) & 0xff
    val b1 = bytes(1) & 0xff
    val b2 = bytes(2) & 0xff
    val b3 = bytes(3) & 0xff
    val ipv4Compatible = isZeroRange(bytes, 0, 12)
    val ipv4Mapped = isZeroRange(bytes, 0, 10) && (bytes(10) & 0xff) == 0xff && (bytes(11) & 0xff) == 0xff
    val ipv4Translated =
      isZeroRange(bytes, 0, 8) &&
        (bytes(8) & 0xff) == 0xff && (bytes(9) & 0xff) == 0xff &&
        bytes(10) == 0 && bytes(11) == 0
    val nat64WellKnown =
      b0 == 0x00 && b1 == 0x64 && b2 == 0xff && b3 == 0x9b && isZeroRange(bytes, 4, 12)
    val sixToFour = b0 == 0x20 && b1 == 0x02

    if ipv4Compatible || ipv4Mapped || ipv4Translated || nat64WellKnown then Some(bytes(12) & 0xff)
    else if sixToFour then Some(b2)
    else None
  }

  private def isZeroRange(bytes: Array[Byte], start: Int, endExclusive: Int): Boolean = {
    @tailrec
    def loop(i: Int): Boolean =
      if i >= endExclusive then true
      else if bytes(i) != 0 then false
      else loop(i + 1)

    loop(start)
  }

  private def isReservedFirstOctet(host: String): Boolean =
    host.indexOf('.') match {
      case dot if dot > 0 => host.substring(0, dot).toIntOption.exists(octet => octet >= 240 && octet <= 255)
      case _ => false
    }

  private def isCarrierGradeOrPrivate172(host: String): Boolean = {
    val is172 = host.startsWith("172.")
    val is100 = !is172 && host.startsWith("100.")
    if !is172 && !is100 then false
    else {
      @tailrec
      def trimTrailingDots(end: Int): Int =
        if end > 0 && host.charAt(end - 1) == '.' then trimTrailingDots(end - 1) else end

      val end = trimTrailingDots(host.length)
      val dot2 = host.indexOf('.', 4)
      if dot2 < 0 || dot2 >= end then false
      else {
        val dot3 = host.indexOf('.', dot2 + 1)
        if dot3 < 0 || dot3 >= end then false
        else {
          val dot4 = host.indexOf('.', dot3 + 1)
          if dot4 >= 0 && dot4 < end then false
          else
            host.substring(4, dot2).toIntOption match {
              case Some(octet) =>
                if is172 then octet >= 16 && octet <= 31
                else octet >= 64 && octet <= 127
              case None => false
            }
        }
      }
    }
  }

  /** The address `host` denotes, if and only if `host` is an address literal; `None` for a name, and for an
    * IPv6 literal that does not parse.
    *
    * `host` is spelled as `URI.getHost` returns it: brackets, an IPv6 zone id and a trailing dot are removed
    * first (see [[normalize]]). A name is never passed to the resolver: `getByName` would perform a DNS
    * lookup, which would make a configuration file valid on one machine and invalid on another, and would let
    * whoever controls the name decide the answer. An IPv4 literal is parsed here rather than handed to the
    * JDK, because a string such as `cafe.dead` is made only of hexadecimal letters and dots and is
    * nevertheless a name.
    */
  private[config] def literalAddress(host: String): Option[InetAddress] =
    normalize(host) match {
      case NormalizedHost.Ipv6(literal, _) => ipv6Literal(literal)
      case NormalizedHost.Name(name) => ipv4Address(name)
    }

  /** An IPv6 literal, parsed purely into 16 address bytes and constructed via `InetAddress.getByAddress`
    * without ever invoking DNS or looking up local network interfaces.
    */
  private def ipv6Literal(literal: String): Option[InetAddress] =
    IpLiteral.parseIpv6Address(literal)

  private def ipv4Address(name: String): Option[InetAddress] =
    ipv4Literal(name).flatMap(bytes => Try(InetAddress.getByAddress(bytes)).toOption)

  /** An ASCII digit value in `radix`, or `-1` if `c` is not a valid ASCII digit for `radix`.
    * `Character.digit` alone also accepts the digits of other scripts, which no resolver reads as numbers.
    */
  private def asciiDigit(c: Char, radix: Int): Int = {
    val d =
      if c >= '0' && c <= '9' then c - '0'
      else if c >= 'a' && c <= 'f' then c - 'a' + 10
      else if c >= 'A' && c <= 'F' then c - 'A' + 10
      else -1
    if d >= 0 && d < radix then d else -1
  }

  /** `inet_aton` semantics: one to four parts, each decimal, hexadecimal (`0x…`) or octal (`0…`), with the
    * last part supplying every byte the earlier parts did not. This is what the C library, and therefore
    * every operating system resolver, accepts — `2130706433`, `0x7f.1` and `127.1` are all `127.0.0.1`.
    */
  private def ipv4Literal(host: String): Option[Array[Byte]] = {
    val len = host.length
    if len == 0 then None
    else {
      val firstChar = host.charAt(0)
      if firstChar < '0' || firstChar > '9' then None
      else {
        @tailrec
        def loop(pos: Int, partIndex: Int, packed: Long): Option[Array[Byte]] = {
          val dotAt = host.indexOf('.', pos)
          if dotAt >= 0 then
            if partIndex == 3 then None
            else {
              val value = parseUnsignedPart(host, pos, dotAt)
              if value < 0L || value > 255L then None
              else loop(dotAt + 1, partIndex + 1, packed | (value << (8 * (3 - partIndex))))
            }
          else {
            val value = parseUnsignedPart(host, pos, len)
            val trailingLimit = 1L << (8 * (4 - partIndex))
            if value < 0L || value >= trailingLimit then None
            else {
              val finalPacked = packed | value
              Some(
                Array(
                  ((finalPacked >> 24) & 0xff).toByte,
                  ((finalPacked >> 16) & 0xff).toByte,
                  ((finalPacked >> 8) & 0xff).toByte,
                  (finalPacked & 0xff).toByte
                )
              )
            }
          }
        }

        loop(0, 0, 0L)
      }
    }
  }

  private def parseUnsignedPart(s: String, start: Int, end: Int): Long = {
    val width = end - start
    if width <= 0 then -1L
    else if width >= 2 && s.charAt(start) == '0' && (s.charAt(start + 1) == 'x' || s.charAt(start + 1) == 'X')
    then parseDigits(s, start + 2, end, 16)
    else if width > 1 && s.charAt(start) == '0' then parseDigits(s, start + 1, end, 8)
    else parseDigits(s, start, end, 10)
  }

  /** A part's digits in `radix`, or `-1L` when they are not a number `inet_aton` would accept.
    *
    * Leading zeros are padding, and `strtoul` skips any number of them, so they are dropped *before* the
    * length bound: `0x00000000000007f000001` is `0x7f000001` and `000000000000000177` is octal `177`.
    * Bounding the padded text instead made both of them "not a number", and therefore a name, and therefore
    * public. Only ASCII digits of the radix count: a sign, which `parseLong` would accept, makes the part a
    * name exactly as it does for the C library.
    */
  private def parseDigits(s: String, start: Int, end: Int, radix: Int): Long =
    if start >= end then -1L
    else {
      @tailrec
      def skipZeros(i: Int): Int =
        if i < end && s.charAt(i) == '0' then skipZeros(i + 1) else i

      val sigStart = skipZeros(start)
      if end - sigStart > MaxSignificantDigits then -1L
      else {
        @tailrec
        def loop(i: Int, acc: Long): Long =
          if i == end then acc
          else {
            val d = asciiDigit(s.charAt(i), radix)
            if d < 0 then -1L
            else loop(i + 1, acc * radix + d)
          }

        loop(sigStart, 0L)
      }
    }
}
