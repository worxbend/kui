# KUI Security Threat Model

**Status:** Active (authored per `ARCHITECTURE.md` §14; tracks security controls verified on `main`)  
**Scope:** KUI gateway, nine internal backend services (`cluster`, `topic`, `message`, `consumer`, `schema`, `connect`, `ksql`, `metrics`, `alerts`, plus `identity`), SolidJS browser application, Nginx frontend container, Docker Compose topologies, and GitHub Actions CI/CD supply chain.

---

## 1. System Overview & Trust Boundaries

KUI operates as a browser-facing Kafka administration and inspection control plane deployed either as a single-process all-in-one binary or as a distributed gateway + microservice stack behind an outer TLS reverse proxy.

```text
[Browser / Operator]
        │  B1: Public / Corporate Network (HTTPS, Cookie + CSRF, CSP, Rate Limits)
        ▼
[Outer TLS Proxy / Frontend Nginx] ──► static assets (/ui/*)
        │
        ▼
[KUI Gateway]  (SessionStore, CSRF, EdgeRateLimiter, PolicyRbacPreCheck, PrincipalCodec)
        │  B2: Internal Service Network (X-Kui-Principal HS256 JWS + RequestDigest, RBAC)
        ▼
[Internal KUI Services] (SecuredRoutes, RbacGuard, PlanTokens, MaskingEngine, SafeUrl/HttpTls)
   ├──► B3: Kafka Brokers, Schema Registry, Kafka Connect, ksqlDB, Prometheus, OIDC IdP
   └──► B4: __kui_* Metadata Store Topics (FieldCrypto AES-256-GCM with AAD)

[Developer / CI Runner / Package Registries]
        │  B5: Build & Release Supply Chain (Mill SHA-256, pnpm lockfile, SHA-pinned Actions)
        ▼
[Published Container Images & Static Microsite]
```

| Boundary | Endpoints | Principal / Credential | Primary Enforcement Controls |
| :--- | :--- | :--- | :--- |
| **B1 — Edge / Browser** | Browser ↔ Nginx ↔ Gateway (`/ui/*`, `/api/v1/*`) | `kui_session` cookie (`HttpOnly; Secure; SameSite=Lax`), `X-Csrf-Token`, `Sec-Fetch-Site`, OIDC `state` + PKCE | `SessionMiddleware`, `AuthRoutes` isolated `EdgeRateLimiter` tables, `KuiServer` body ceilings (32 KiB auth / 16 MiB default) & `IdleStateHandler`, strict CSP / `nosniff` / `Referrer-Policy` / HSTS, `Cors` explicit header allowlist |
| **B2 — Inter-Service** | Gateway ↔ Internal Services (`/internal/v1/*`) | `X-Kui-Principal` HS256 JWS (`iss`, `kid`, `aud`, `iat`, `exp`, `sid`, `req` = method + path + canonical query + body SHA-256) | `JwsPrincipalCodec` (300s max TTL, clock skew + `Instant.MAX` rejection), `SecuredRoutes`, service-local `RbacGuard` (fail-closed defaults), single-use principal-bound plan tokens (`RedeemedTokenCache`) |
| **B3 — Downstream Integrations** | Services ↔ Kafka, Schema Registry, Connect, ksqlDB, Prometheus, OIDC IdP | Configured `Secret[A]` credentials (`env:` / `file:`), JAAS renderer, mTLS / TLS | `SafeUrl` (`UrlPolicy.Strict` default), `HttpTls` DNS pinning & redirect host-pinning, `OidcTokenValidator` (RS256/JWKS, fail-closed `email_verified`), `ClusterWriteMapping` forbidden property list, `KsqlStatementRedactor`, `ConnectHttp` trace truncation & URL redaction |
| **B4 — Metadata Persistence** | Services ↔ `__kui_*` Kafka topics | `kui.store.encryptionKey` (256-bit key) | `FieldCrypto` AES-256-GCM with contextual AAD, Kafka ACL restriction of `__kui_*` to KUI service principal, default RBAC deny on audit topic |
| **B5 — Build & Supply Chain** | GitHub Actions, Mill, pnpm, Dockerfiles | `GITHUB_TOKEN` (least-privilege `contents: read`, `persist-credentials: false`) | `./scripts/check-action-pins.sh` (40-char SHAs), `./mill` pinned SHA-256 + `mktemp`, `pnpm --ignore-scripts` + frozen lockfile + `pnpm audit`, ShellCheck, Dependabot across Actions/frontend/website/Docker |

---

## 2. Critical Assets

| Asset | Confidentiality | Integrity | Availability | Primary Protection |
| :--- | :--- | :--- | :--- | :--- |
| **Session Cookies & CSRF Secrets** | High (account takeover) | High | High | 256-bit `SecureRandom`, `HttpOnly`/`Secure`/`SameSite=Lax`, login rotation + retirement grace, `Max-Age=0` clear on logout, `deleteByUser` on password change |
| **Inter-Service Signing Keys (`principalKeys`) & Cursor/Plan Key** | Critical (full service impersonation) | Critical | High | `Secret[A]` redaction, `kid` key rotation, `env:` / `file:` secret refs, 32-byte minimum key check |
| **Kafka / SR / Connect / OIDC / Store Credentials** | Critical | High | High | `Secret[A]`, AES-256-GCM (`FieldCrypto`) in `__kui_*`, `ClusterWriteMapping` forbidden raw PEM store keys, `KsqlStatementRedactor`, `SafeUrl.redactUserInfo` |
| **Masked Kafka Record Payloads** | High (PII / PCI) | Medium | High | `MaskingEngine` (fail-closed on field-scoped rules over text overrides, `Remove` precedence), bounded metric cardinality (`BoundedMetricLabels`), client cache/DOM wipe on 401/logout |
| **Destructive Kafka Mutations** (Delete topic, purge records, reset offsets, `DROP ... DELETE TOPIC`) | Medium | Critical (irreversible data loss) | High | Two-phase preview/confirm plan tokens bound to cluster, topic/group/statement, topic UUID incarnation, principal, 5-minute TTL, and single-use `RedeemedTokenCache` |
| **Audit Trail (`__kui_audit`)** | Medium | High (non-repudiation) | Medium | `MutationGuard` + `LoggingAuditSink`, `LogTextSanitizer`, hashed failed-login subjects, pseudonymous `sessionRef` correlation |

---

## 3. STRIDE Threat Analysis

### Spoofing (S)
| Threat | Boundary | KUI Controls | Verification |
| :--- | :--- | :--- | :--- |
| Session fixation or stale cookie reuse | B1 | `AuthRoutes.replaceSession` rotates ID & CSRF secret and retires old ID; `POST /auth/logout` deletes session, clears `BrowserOidcState`, and emits `Max-Age=0` `Set-Cookie`; password change revokes all user sessions via `SessionStore.deleteByUser` | `SignInRoutesSuite`, `SessionMiddlewareSuite`, `InMemorySessionStoreSuite` |
| OIDC unverified email takeover | B1 / B3 | `OidcTokenValidator` fails closed when `usernameClaim == "email"` and `email_verified` is `false` or absent (explicit `allowUnverifiedEmailWhenAbsent: true` opt-in required for non-standard IdPs) | `OidcRelyingPartySuite` |
| Forged or cross-endpoint `X-Kui-Principal` | B2 | HS256 JWS verified via `JwsPrincipalCodec` over `aud`, `iat` (no future skew), `exp` (max 300s lifetime, `Instant.MAX` rejected), and `RequestDigest` covering method, path, canonical query string, and body SHA-256 | `JwsPrincipalCodecSuite`, `SecuredRoutesSuite`, `SttpServiceClientSuite` |
| Weak password hash acceptance | B1 / B3 | `PasswordHash.parse` enforces `MinIterations = 210_000` for PBKDF2-HMAC-SHA256 | `PasswordHashSuite` |
| Malicious OIDC redirect (`javascript:` / `data:`) | B1 | `SignIn.tsx` `isSafeAuthorizationUrl` parses via `new URL(...)` and permits only `https:` (or `http:` in non-TLS dev contexts) | `signIn.test.tsx` |

### Tampering (T)
| Threat | Boundary | KUI Controls | Verification |
| :--- | :--- | :--- | :--- |
| Cross-site request forgery (CSRF) | B1 | Double-submit `X-Csrf-Token` + `Sec-Fetch-Site` check in `SessionMiddleware`; OIDC `state` bound to browser session in `BrowserOidcState` with constant-time compare | `SessionMiddlewareSuite`, `SignInRoutesSuite` |
| Replay or cross-operator hijacking of destructive plan tokens | B2 | `TopicPlanToken`, `PlanToken`, `KsqlPlanToken`, and `PurgeToken` bind cluster, target, topic incarnation UUID, and minting principal (constant-time comparison), and enforce single-use redemption via bounded `RedeemedTokenCache` | `TopicPlanTokenSuite`, `ResetPlanTokenSuite`, `KsqlPlanTokenSuite`, `PurgeTokenSuite`, `RedeemedTokenCacheSuite` |
| Nginx config or HTML bootstrap injection via container env vars | B1 / B5 | `deployment/frontend/entrypoint.sh` strictly allowlist-validates `KUI_BASE_PATH`, `KUI_GATEWAY_URL`, and `KUI_BUILD_VERSION`, uses literal `awk` substitution, preserves `X-Forwarded-Proto` via `map`, denies dotfiles, and strips `*.map`/`.vite/` from the shipped image | `scripts/test-deployment.py` (`FrontendEntrypointSecurity`) |
| CSV formula injection on topic export | B1 | `topicList.ts` prefixes leading `=`, `+`, `-`, `@`, `\t`, `\r` cells with `'` | `topics.test.tsx` |
| Unverified Mill launcher or npm postinstall script execution | B5 | `./mill` downloads into `mktemp` and verifies pinned Maven Central SHA-256 digests before `chmod +x`; global `pnpm` installs pass `--ignore-scripts`; CI pins all Actions to 40-char commit SHAs | `./scripts/check-action-pins.sh`, `BuildWiringSuite` |

### Repudiation (R)
| Threat | Boundary | KUI Controls | Verification |
| :--- | :--- | :--- | :--- |
| Unattributed or untraceable mutations | B1 / B2 | `ContractRouting` propagates pseudonymous SHA-256 `sessionRef` into `X-Kui-Principal` (`sid`); every mutation passes through `MutationGuard` and records principal, cluster, operation, resource, before/after summary, and outcome | `MutationAuditSuite`, `SttpServiceClientSuite` |
| Log/header injection via control characters | B1 / B3 | `LogTextSanitizer` sanitizes log values; `SchemaRegistry` rejects C1 and Unicode line-separator controls (`U+2028`, `U+2029`) | `SchemaRegistrySuite` |

### Information Disclosure (I)
| Threat | Boundary | KUI Controls | Verification |
| :--- | :--- | :--- | :--- |
| Masking bypass via `?valueSerde=String` override | B2 / B3 | `MaskingEngine` fails closed (`KeepEnds.none`, `Remove` precedence) when a field-scoped masking rule encounters `PayloadKind.Text` | `MaskingPayloadSuite` |
| Credential leakage in traces, logs, ksqlDB statements, or Connect stack traces | B2 / B3 | `KuiInterceptors` strips `url.query` and query strings from `url.full` on OTel spans; `KsqlStatementRedactor` redacts `DEFINE` secrets and URL/JDBC credentials; `LoginUseCase` SHA-256 hashes failed-login subjects; `ConnectHttp` truncates & URL-redacts task traces | `KuiInterceptorsSuite`, `KsqlStatementRedactorSuite`, `LoginUseCaseSuite`, `ConnectHttpSuite` |
| Post-expiry/logout DOM & browser storage leakage on shared terminals | B1 | `App.tsx` unmounts `<AppFrame>` when `session.mustSignIn()` is true and clears `kui.cluster.current`, `kui.messages.presets.*`, and in-memory alert caches on logout and 401 expiry; `SignIn.tsx` clears password signals on failure | `app.render.test.tsx`, `signIn.test.tsx` |
| Source maps, dotfiles, BREACH compression, or missing browser headers | B1 | Gateway `SessionMiddleware` and Nginx emit `X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`, `X-Frame-Options: DENY`, `Permissions-Policy`, `COOP`, strict CSP, and opt-in HSTS; Nginx sets `gzip off;` on `/api/`, denies dotfiles, and strips `*.map`/`.vite/` | `SessionMiddlewareSuite`, `FrontendEntrypointSecurity` |
| Zero-role capability topology enumeration | B1 / B2 | `CapabilityRoutes.visible` hides service-level capability entries (`cluster == None`) from principals admitted by no RBAC role | `CapabilityScopeSuite` |

### Denial of Service (D)
| Threat | Boundary | KUI Controls | Verification |
| :--- | :--- | :--- | :--- |
| Deeply nested JSON `StackOverflowError` crashing Cats Effect `IORuntime` | B1 / B3 | `JsonSerde` enforces a 16 MiB payload cap, pre-parse `MaxJsonDepth = 500` structural scan, iterative compact printer, and catches `StackOverflowError` into typed `DeserializeFailure`/`SerializeFailure` | `BuiltinSerdesSuite`, `DeserializersSuite` |
| Prometheus metric cardinality exhaustion via random topic names | B1 / B2 | `BoundedMetricLabels` caps distinct `topic` label values (`DefaultMaxTopics = 256`) and folds excess topics into `"_other"` in `MaskingMetrics` and `SerdeMetrics` | `MaskingMetricsSuite`, `SerdeMetricsSuite` |
| Rate-limiter table exhaustion, oversized login bodies, or slowloris sockets | B1 | `AuthRoutes` isolates per-IP, per-username, password-change, and OIDC `EdgeRateLimiter` tables; `KuiServer` enforces 32 KiB cap on `/auth/login` & `/auth/password` and 60s `IdleStateHandler` on non-streaming connections; `CapabilityRoutes` rate-limits `POST /capabilities/{service}/probe` | `SignInRoutesSuite`, `KuiServerHardeningSuite`, `CapabilityScopeSuite` |

### Elevation of Privilege (E)
| Threat | Boundary | KUI Controls | Verification |
| :--- | :--- | :--- | :--- |
| Empty RBAC accidentally granting full admin access when auth is enabled | B1 / B2 | `KuiConfigSource` fails closed at startup when `kui.auth.type != disabled` and `kui.rbac` is empty unless `kui.rbac.allowUnrestrictedWhenEmpty: true` is explicitly configured | `AuthAndRbacConfigSuite` |
| Partial custom `RbacGuard` failing open | B2 | `RbacGuard.authorizeResources` defaults to `403 Forbidden` and `visibilityFilter` defaults to `_ => false` (`RbacGuard.allowAll` overrides explicitly for test fixtures) | `RbacGuardSuite` |
| Runtime cluster property injection (raw PEM keys / DNS lookup manipulation) | B2 / B3 | `ClusterWriteMapping` blocks `ssl.keystore.key`, `ssl.keystore.certificate.chain`, `ssl.truststore.certificates`, and `client.dns.lookup` overrides | `ClusterWriteMappingSuite` |
| Container privilege escalation or unintended remote port exposure | B5 / Ops | Production Compose services set `cap_drop: [ALL]`, `no-new-privileges:true`, `/tmp:noexec,nosuid,nodev`, loopback `${KUI_BIND_ADDRESS:-127.0.0.1}` port defaults, and non-root users; `production.yaml` ships OIDC + explicit least-privilege RBAC | `ShippedConfigurationSuite`, `scripts/test-deployment.py` |

---

## 4. Residual Risks & Required Operational Controls

These risks cannot be eliminated solely in application code and require explicit deployment controls:

1. **Kafka `advertised.listeners` SSRF Pivot (B3):**  
   While KUI validates configured HTTP URLs with `SafeUrl` + `HttpTls` DNS pinning, `kafka-clients` connects to whatever host/port a Kafka broker advertises in metadata (`advertised.listeners`). A compromised or malicious broker could advertise cloud metadata or internal RFC-1918 addresses.  
   **Required Mitigation:** Enforce Kubernetes `NetworkPolicy` or host firewall egress rules restricting KUI backend pods exclusively to authorized Kafka broker CIDRs/ports, Schema Registry, Connect, ksqlDB, Prometheus, and the OIDC IdP, while blocking `169.254.169.254/32` and cluster control-plane APIs.

2. **Single-Replica In-Memory Session Store & Redemption Caches (TD-003):**  
   `InMemorySessionStore`, `EdgeRateLimiter`, `BrowserOidcState`, and `RedeemedTokenCache` are process-local. Running multiple gateway or service replicas without sticky routing or a shared store splits session state, multiplies effective rate-limit budgets by replica count, and allows cross-replica plan-token replay within the 5-minute TTL.  
   **Required Mitigation:** Run a single gateway replica until TD-003 (Kafka-backed session/state store) ships, or terminate rate-limiting at an outer WAF/ingress and pin sessions with strict sticky routing.

3. **Cross-Topic Message Resend Masking Boundary:**  
   `POST .../resend` copies raw bytes between source and target topics using Kafka records directly. If an operator has `MESSAGES_READ` on a masked source topic and `MESSAGES_PRODUCE` on an unmasked target topic, raw unmasked bytes could be copied to the target topic.  
   **Required Mitigation:** In RBAC policies, do not grant `MESSAGES_PRODUCE` on unmasked topics to principals restricted to masked-only views of sensitive topics, or apply equivalent masking rules to destination topic patterns.

4. **Shared Symmetric HS256 Inter-Service Signing Key (B2):**  
   Gateway and internal services share HS256 keys (`kui.gateway.principalKeys`), meaning a compromised internal service holding the HMAC key could theoretically sign `X-Kui-Principal` tokens for peer services.  
   **Migration Roadmap:** Migrate `JwsPrincipalCodec` to asymmetric **Ed25519 (`EdDSA`)** where only the gateway holds the private signing key and internal services verify with the public JWKS/key set, while preserving the existing `kid` rotation and `RequestDigest` claim contract. In the interim, isolate internal services on a private network with mTLS (`deployment/secured/`) and rotate `principalKeys` regularly.

5. **Release Provenance, SBOM & Reproducible Base Digests (B5):**  
   Local JVM/Jib container builds in `build.mill` optimize for deterministic local caching rather than remote OCI digest verification.  
   **Release Roadmap:** For tagged public releases, add a dedicated release workflow emitting SLSA v1.0 provenance attestations (`actions/attest-build-provenance`), CycloneDX SBOMs for both JVM (Coursier) and frontend (`pnpm`) graphs, Trivy/OSV-Scanner container/JVM CVE scans, and pinned `@sha256:` base image digests.

---

## 5. Security Framework Mapping

| Framework | Control Area | KUI Implementation |
| :--- | :--- | :--- |
| **OWASP Top 10 (2021)** | A01 Broken Access Control | Edge + service-local RBAC (`RbacGuard`), fail-closed empty RBAC with auth, principal-bound single-use plan tokens, capability scoping |
| **OWASP Top 10 (2021)** | A02 Cryptographic Failures | AES-256-GCM (`FieldCrypto` + AAD), PBKDF2-HMAC-SHA256 (`>= 210k` iterations), `Secret[A]`, HTTPS/HSTS, TLS hostname verification |
| **OWASP Top 10 (2021)** | A03 Injection | Typed JAAS renderer, `entrypoint.sh` allowlist validation + literal `awk`, `KsqlStatementRedactor`, CSV formula neutralization, parameterized Tapir/Circe decoding |
| **OWASP Top 10 (2021)** | A05 Security Misconfiguration | Hardened `production.yaml`, strict CSP/`nosniff`/`X-Frame-Options`/COOP, `cap_drop: [ALL]`, loopback port defaults, no public source maps |
| **OWASP Top 10 (2021)** | A06 Vulnerable & Outdated Components | Zero moderate+ frontend advisories (`pnpm audit`), `website/` `npm audit`, Dependabot for Actions/frontend/website/Docker, Mill SHA-256 pinning |
| **OWASP Top 10 (2021)** | A07 Identification & Authentication Failures | Session rotation & retirement, logout cookie clearing, password-change revocation, fail-closed OIDC `email_verified`, isolated rate limiters |
| **OWASP Top 10 (2021)** | A09 Logging & Monitoring Failures | `MutationGuard` audit trail, pseudonymous `sessionRef`, hashed failed-login subjects, query-stripped OTel spans, bounded Prometheus labels |
| **OWASP Top 10 (2021)** | A10 SSRF | `SafeUrl` (`UrlPolicy.Strict`), `HttpTls` DNS pinning & redirect restrictions, documented egress `NetworkPolicy` for Kafka brokers |
| **NIST CSF 2.0** | `GV.RM`, `PR.AA`, `PR.DS`, `PR.PS`, `DE.CM` | Threat model & ADRs (`GV.RM`), Auth/RBAC/JWS (`PR.AA`), FieldCrypto/Masking (`PR.DS`), CI supply-chain & container hardening (`PR.PS`), structured audit & telemetry (`DE.CM`) |
| **CIS Controls v8** | 2, 3, 4, 6, 8, 16 | Lockfiles/pins (2), encryption & masking (3), secure defaults & headers (4), RBAC & session lifecycle (6), audit logging (8), threat modeling & SAST/lint gates (16) |
