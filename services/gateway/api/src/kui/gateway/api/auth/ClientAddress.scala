package kui.gateway.api.auth

import java.net.{Inet6Address, InetAddress}

import scala.util.Try

import sttp.tapir.model.ServerRequest

import kui.config.IpLiteral

/** Trust X-Forwarded-For only across an explicitly configured chain, walking from the socket inward. */
private[auth] object ClientAddress {

  /** Pre-canonicalizes a static `trustedProxies` set once at startup/interceptor construction so hot paths do
    * not re-parse every configured proxy IP on each request.
    */
  private[auth] def canonicalize(configured: Set[String]): Set[String] =
    configured.flatMap(IpLiteral.canonical)

  /** The client's own address, exactly: what a log line or an audit record names. */
  def of(request: ServerRequest, trustedProxies: Set[String]): String =
    ofCanonical(request, canonicalize(trustedProxies))

  private[auth] def ofCanonical(request: ServerRequest, canonicalTrusted: Set[String]): String = {
    val peer = request.connectionInfo.remote
      .flatMap(remote => Option(remote.getAddress))
      .map(_.getHostAddress)
      .getOrElse("unknown")
    val remote = IpLiteral.canonical(peer).getOrElse("unknown")
    if !canonicalTrusted.contains(remote) then remote
    else {
      val headers = request.headers.filter(_.is("X-Forwarded-For")).map(_.value)
      resolveCanonical(remote, headers.toList, canonicalTrusted)
    }
  }

  /** The key a per-client rate limit is charged to: [[of]], widened to the network one client controls.
    *
    * An IPv4 address is one budget, as before. An IPv6 address is not one client: every IPv6 subscriber is
    * delegated at least a `/64`, and the host picks its own interface identifier inside it — so a budget per
    * full address is a budget per *request* to anyone who rotates the low 64 bits, which costs nothing. Every
    * per-address limit in the gateway (sign-in, password change, both halves of the OpenID Connect flow, new
    * sessions) shares one bounded table that refuses unseen keys once it is full, so a single host could
    * otherwise both bypass them all and fill that table, refusing every legitimate first sign-in. The `/64`
    * is what one client controls; the prefix is its budget.
    *
    * IPv4-mapped forms (`::ffff:192.0.2.1`) are already IPv4 by the time they get here — `IpLiteral`
    * normalises them — so a dual-stack listener does not give an IPv4 client a second, wider bucket.
    */
  private[auth] def bucketOf(request: ServerRequest, trustedProxies: Set[String]): String =
    bucket(of(request, trustedProxies))

  private[auth] def bucketOfCanonical(request: ServerRequest, canonicalTrusted: Set[String]): String =
    bucket(ofCanonical(request, canonicalTrusted))

  /** [[bucketOf]] over an address already resolved, so the rule can be asserted without a request.
    *
    * Anything that is not an IP literal (the `unknown` of a request with no peer) is returned unchanged, and
    * the address is re-validated by `IpLiteral` before it is parsed, so no input here can cause a DNS lookup.
    */
  private[auth] def bucket(address: String): String =
    IpLiteral
      .canonical(address)
      .flatMap(literal => Try(InetAddress.getByName(literal)).toOption)
      .flatMap {
        case v6: Inet6Address =>
          Try(InetAddress.getByAddress(v6.getAddress.take(PrefixBytes) ++ Array.fill[Byte](PrefixBytes)(0)))
            .map(network => s"${network.getHostAddress}/$PrefixBits")
            .toOption
        case v4 => Some(v4.getHostAddress)
      }
      .getOrElse(address)

  /** The network part of an IPv6 address a single subscriber is delegated, at the least (RFC 6177). */
  private val PrefixBits: Int = 64
  private val PrefixBytes: Int = PrefixBits / 8

  private[auth] def resolve(peer: String, forwarded: List[String], configured: Set[String]): String = {
    val remote = IpLiteral.canonical(peer).getOrElse("unknown")
    resolveCanonical(remote, forwarded, canonicalize(configured))
  }

  private def resolveCanonical(remote: String, forwarded: List[String], trusted: Set[String]): String =
    if !trusted.contains(remote) || forwarded.size != 1 then remote
    else {
      val raw = forwarded.head.split(",", -1).toList.map(_.trim)
      val parsed = raw.map(IpLiteral.canonical)
      if raw.size > 32 || parsed.exists(_.isEmpty) then remote
      else
        (parsed.flatten :+ remote).reverse
          .dropWhile(trusted.contains)
          .headOption
          .getOrElse(parsed.flatten.headOption.getOrElse(remote))
    }
}
