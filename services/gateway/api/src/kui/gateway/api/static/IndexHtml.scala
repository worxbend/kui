package kui.gateway.api.static

import io.circe.Json

/** What the shell needs to know before its own code runs, and cannot know on its own: where KUI is mounted,
  * where its API is, and which build served the page.
  *
  * A browser cannot read `server.basePath` from a configuration file — it has none — so the gateway hands the
  * answer over as data embedded in the page it serves. `ApiClient` (`frontend/ui-kernel`) reads this block
  * instead of hard-coding `/api/v1`, which is what lets the same linked frontend run unmodified whether KUI
  * is mounted at the root or behind a reverse proxy at `/kui`.
  *
  * @param basePath
  *   the path prefix every route is served under, normalised (`""` or `"/kui"`, never `"/"` or a trailing
  *   slash)
  * @param apiBase
  *   where the shell sends API calls, e.g. `/api/v1` or `/kui/api/v1`
  * @param buildVersion
  *   the version shown in the shell's footer (GW-010)
  */
final case class BootstrapConfig(basePath: String, apiBase: String, buildVersion: String)

object BootstrapConfig {
  given CanEqual[BootstrapConfig, BootstrapConfig] = CanEqual.derived
}

/** Injecting the bootstrap data into `index.html`, without a templating engine.
  *
  * A full templating library would be a strange dependency for one substitution done once per process start.
  * What is here is deliberately small: two markers in the committed HTML, two replacements, and a function
  * pure enough to table-test without a server or a browser.
  */
object IndexHtml {

  /** The element `ApiClient` reads its configuration from. The id is the contract between this function and
    * the frontend; changing it here without changing `ApiClient` breaks every deployment silently, which is
    * why `StaticRoutesSuite` asserts on this exact string rather than on "a script tag is present somewhere".
    */
  val BootstrapElementId: String = "kui-bootstrap"

  /** The placeholder the committed template carries in place of the real JSON, and the one in place of the
    * real `<base>` tag. Plain string markers rather than a `{{mustache}}` syntax, because two literal
    * substitutions do not need a parser, and a parser is one more thing that can fail on a page with no
    * server behind it to report the failure.
    */
  val BootstrapPlaceholder: String = "<!--KUI_BOOTSTRAP-->"
  val BaseHrefPlaceholder: String = "<!--KUI_BASE_HREF-->"

  /** Produces the page the browser actually receives.
    *
    * Pure: no file is read and no server is started, so the substitution itself — and in particular that the
    * JSON it writes is valid and matches `config` exactly — is tested as a table rather than through an
    * integration suite.
    *
    * @param template
    *   the committed `index.html`, with both placeholders present
    * @param config
    *   what to embed
    */
  def render(template: String, config: BootstrapConfig): String = {
    val bootstrapJson = escapeForHtmlScript(
      Json
        .obj(
          "basePath" -> Json.fromString(config.basePath),
          "apiBase" -> Json.fromString(config.apiBase),
          "buildVersion" -> Json.fromString(config.buildVersion)
        )
        .noSpaces
    )
    val bootstrapScript =
      s"""<script id="$BootstrapElementId" type="application/json">$bootstrapJson</script>"""
    val baseHref = s"""<base href="${htmlAttribute(config.basePath)}/ui/">"""

    template
      .replace(BootstrapPlaceholder, bootstrapScript)
      .replace(BaseHrefPlaceholder, baseHref)
  }

  /** Escapes HTML/JS-sensitive characters inside an already RFC-8259-encoded JSON document so it is safe to
    * sit directly inside an HTML `<script type="application/json">` element.
    *
    * Circe handles RFC 8259 JSON string escaping (quotes, backslashes, and all control characters
    * U+0000..U+001F). Post-escaping `/`, `<`, `>`, `&`, U+2028, and U+2029 using valid JSON escape sequences
    * prevents HTML script-tag breakout (`</script>`, `<!--`, `-->`) and JS line-separator pitfalls while
    * preserving exact JSON round-trip decoding.
    */
  private def escapeForHtmlScript(json: String): String =
    json
      .replace("/", "\\/")
      .replace("<", "\\u003c")
      .replace(">", "\\u003e")
      .replace("&", "\\u0026")
      .replace("\u2028", "\\u2028")
      .replace("\u2029", "\\u2029")

  /** A value safe to sit inside a double-quoted HTML attribute.
    *
    * `basePath` reaches this function already validated by `kui.http.BasePath.normalize`, so in practice it
    * is `""` or something like `"/kui"` and never contains a quote. The escape is written anyway: a value
    * this function did not choose is one wrong assumption away from being interpreted as markup, and the cost
    * of being wrong here is an attribute that terminates early and lets whatever followed run as HTML.
    */
  private def htmlAttribute(raw: String): String =
    raw.replace("&", "&amp;").replace("\"", "&quot;").replace("<", "&lt;").replace(">", "&gt;")
}
