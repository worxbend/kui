# Changelog

## 0.2.0

Security hardening and enterprise quality release. Build from this tag using the deployment
instructions; container images and binary release assets are not published by the tag push.

### Security

- Guard `JsonSerde` and `Deserializers` against deeply nested JSON `StackOverflowError` DoS with a 16 MiB size cap, 500-level pre-parse depth scan, and iterative compact rendering (`SEC-01`).
- Resolve all moderate, high, and critical frontend dependency advisories (`vite`, `seroval`, `ws`, `parse5`, `semver`) and configure `minimumReleaseAge` (`SEC-02`).
- Harden the frontend Nginx container entrypoint and Dockerfile: strict env-var allowlists, literal `awk` substitution, `X-Forwarded-Proto` preservation, dotfile denial, `gzip off` on `/api/`, stripped source maps/manifests, and OIDC redirect URL protocol validation (`SEC-03`, `SEC-17`).
- Cap Prometheus `topic` label cardinality with `BoundedMetricLabels` (`_other` overflow bucket) on masking and serde metrics (`SEC-04`).
- Pin official Mill `1.1.8` SHA-256 digests in `./mill` with `mktemp`, enforce `--ignore-scripts` on `pnpm` installs, add ShellCheck / deployment policy / microsite `npm audit` CI gates, and expand Dependabot coverage (`SEC-05`, `SEC-06`).
- Replace placeholder `production.yaml` defaults with OIDC + least-privilege RBAC, harden Compose capabilities/loopback bindings/tmpfs mounts, add root `.dockerignore`, and restrict generated keystore permissions (`SEC-07`, `SEC-23`).
- Emit baseline browser security headers (`CSP`, `nosniff`, `X-Frame-Options`, `Referrer-Policy`, `Permissions-Policy`, `COOP`, opt-in `HSTS`) on gateway responses (`SEC-08`).
- Enforce a 210,000 minimum PBKDF2-HMAC-SHA256 iteration floor in `PasswordHash.parse` and fail closed when OIDC `email_verified` is absent unless explicitly opted in (`SEC-09`, `SEC-12`).
- Bind canonical query parameters into inter-service `RequestDigest`, enforce `iat`/300s TTL/`Instant.MAX` expiry bounds, and propagate pseudonymous `sessionRef` (`SEC-10`).
- Bind destructive plan tokens (topic, offset reset, ksqlDB, purge) to the minting principal, reject non-canonical Base64URL padding bits, and enforce single-use redemption via `RedeemedTokenCache` (`SEC-11`).
- Unmount `<AppFrame>` and purge private browser state on logout and 401 expiry; emit `Set-Cookie: kui_session=; Max-Age=0` and clear `BrowserOidcState` on logout; revoke user sessions on password change (`SEC-13`, `SEC-14`).
- Fail closed at startup when authentication is enabled and `kui.rbac` is empty (unless `kui.rbac.allowUnrestrictedWhenEmpty: true`), make `RbacGuard` defaults fail closed, hide zero-role service capabilities, and rate-limit capability probes (`SEC-15`).
- Isolate auth `EdgeRateLimiter` tables, enforce a 32 KiB body ceiling on `/auth/login` and `/auth/password`, add SSE-safe Netty reader-idle timeouts, and replace CORS header reflection with an explicit allowlist (`SEC-16`).
- Harden `MaskingEngine` against text-serde override bypasses, block raw PEM/DNS overrides in `ClusterWriteMapping`, redact ksqlDB `DEFINE`/URL secrets, strip query strings from OTel traces, hash failed-login subjects, neutralize CSV formula exports, and harden Connect trace / Schema Registry control-char handling (`SEC-18`, `SEC-19`, `SEC-21`, `SEC-22`, `SEC-24`, `SEC-26`).
- Author the system threat model in `docs/security/threat-model.md` covering trust boundaries `B1`–`B5`, STRIDE controls, residual operational risks, and OWASP/NIST/CIS mappings (`SEC-28`).

### Changed & Fixed

- Complete 20 enterprise Scala review and hardening iterations plus R1 review fixes across `libs/*` and `services/*` (transport cancellation, pooled admin client lifecycle, shared OpenAPI driver, session cleanup, and shell search resilience).

### Upgrade notes

- **Deploy gateway and all internal services together:** `X-Kui-Principal` `RequestDigest` now binds canonical query parameters (`SEC-10`).
- **RBAC required when authentication is enabled:** Deployments with `kui.auth.type: form` or `oidc` and an empty `kui.rbac` section must define roles/a `defaultRole` or explicitly set `kui.rbac.allowUnrestrictedWhenEmpty: true` (`SEC-15`).
- **OIDC `email_verified` fail-closed:** When `usernameClaim: email`, tokens without `email_verified: true` are rejected unless `kui.auth.oidc.allowUnverifiedEmailWhenAbsent: true` is configured (`SEC-12`).
- **Logout OpenAPI contract updated:** `POST /api/v1/auth/logout` now emits `Set-Cookie: kui_session=; Max-Age=0` (`SEC-14`).
- Build metadata and default local image tags are now `0.2.0`.

### Verification

- Backend: all 81 test modules (`./scripts/run-tests.sh`), `./mill __.compile`, `./mill __.checkFormat`, `./mill __.fix --check`, `./mill checkArchitecture` (289 modules, 10 rules), `./mill __.openApiCheck`, `./mill docs.errorCodes --check`, and `./mill frontend.apiConstants --check` passed.
- Frontend: `pnpm audit --audit-level moderate` (0 vulnerabilities), `pnpm typecheck`, 105 Vitest test files, `pnpm build`, `pnpm bundle-shape`, and `pnpm lint:boundaries` passed.
- Supply chain & deployment: `./scripts/check-action-pins.sh`, `shellcheck -S warning`, and `python3 scripts/test-deployment.py` (10/10) passed.

## 0.1.0

First tagged source release. Build from this tag using the deployment instructions;
container images and binary release assets are not published by the tag push.

### Security

- Enforce authentication independently of RBAC, bind OIDC callbacks to their initiating browser, and fail closed when stored credentials cannot be read.
- Restrict cluster discovery and events to caller scope; align frontend and backend permission fallbacks.
- Protect session rotation, login throttling, trusted-proxy handling, and authenticated session capacity.
- Validate the actual connected upstream IP while retaining hostname-based TLS verification. Bound finite and streaming connection pools independently.
- Recheck destructive-operation state and entity identity before execution. Keep quickstart ports local by default.

### Fixed

- Preserve message scan ordering, completeness, partial producer acknowledgements, and resend failure details.
- Reject incomplete consumer-offset reset and purge plans rather than inventing missing offsets.
- Correct ksqlDB destructive-statement parsing and command outcomes, Connect restart compatibility, schema compatibility writes, Protobuf decoding, and CEL computed fields.
- Prevent stale asynchronous UI work from crossing cluster, topic, schema, dialog, or session boundaries; recover expired sessions and interrupted streams.
- Reconcile runtime cluster profiles in alert and metrics services; preserve alert acknowledgement and refresh severity correctly.
- Fence stale cache loads and snapshots and release dynamically owned resources safely.
- Serve assets correctly beneath a base path and support valid cursor request lines through both nginx and the backend.
- Pin the Storybook HTTP server and repair invalid generated component metadata.

### Upgrade notes

- Authentication-enabled installations now require login even when RBAC is absent.
- Production upstream URL policy remains strict. Local demo manifests explicitly opt in to private upstream addresses; review policy before connecting private production services.
- Deploy frontend and backend together: generated contracts include permission fallbacks and richer mutation outcomes.
- Build metadata and default local image tags are now `0.1.0`.

### Verification and known limits

- The integrated fixes passed 4,913 Scala tests and 2,134 frontend tests, coverage gates, lint, formatting, architecture and generated-contract checks, application and Storybook builds, and 11 deployment checks. Coverage thresholds were not lowered.
- Browser accessibility checks covered 39 affected stories in both themes, not the entire application.
- No live Kafka/Connect/Schema Registry/ksqlDB stack or real OIDC provider was exercised for this release. Real HTTP, TLS, SSE, socket, proxy, and Storybook checks were exercised.
- Kafka and ksqlDB do not expose atomic preview-and-delete operations. Fresh state and identity checks reduce risk but cannot eliminate every upstream race.
- JVM DNS, masked connection establishment, and noncooperative response callbacks can delay transport cleanup. See `DEPENDENCY_MATRIX.md` for transport constraints.
- The frontend dependency audit still reports existing advisories: 1 critical, 7 high, 6 moderate, and 3 low. This release does not claim a clean dependency audit; those dependency upgrades are separate work.
