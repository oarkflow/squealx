# Security Policy

## Reporting a vulnerability

Please report suspected vulnerabilities privately, not in a public issue:

- Preferred: GitHub private vulnerability reporting for this repository
  (Security tab → "Report a vulnerability"), if enabled.
- Otherwise, contact the maintainer through the repository owner's GitHub
  profile and ask for a private channel before sending details.

Include the affected module and version (core, a `drivers/*` module,
`jsonbq`, `connection`, or `connection-lite`), a minimal reproduction, and
the impact you observed. Please allow time for a fix and a coordinated
release before public disclosure.

## Supported versions

| Version | Supported |
| --- | --- |
| v0.1.x (core and submodules, lockstep) | Yes |
| v0.0.x | No — upgrade to v0.1.0; see CHANGELOG.md for breaking changes |

All published modules in this repository are versioned in lockstep. Mixing
core v0.1.0 with a v0.0.x driver/`jsonbq`/`connection` module (or the
reverse) is unsupported.

## Safe-use requirements

Squealx executes the SQL you give it. The following are load-bearing, not
optional hardening:

1. **Bound parameters for values.** Keep user values in arguments
   (`?`, `$1`, `:name` placeholders), never string-interpolated into SQL.
2. **Template rendering is opt-in and trusted-only.** `{{ ... }}` template
   rendering in queries is disabled unless explicitly enabled with
   `squealx.EnableTemplateRendering`. When enabled, template text must be
   application-controlled; rendering interpolates values into SQL text, so
   never render templates containing untrusted input. Values that are data
   belong in bind arguments even when templates are enabled.
3. **`SafeQuery` is a heuristic tripwire, not a sanitizer.** It is off by
   default (`squealx.EnableSafeQuery`), pattern-based, and can both miss
   attacks and reject valid SQL. It never replaces bound parameters,
   allowlists, least-privilege database accounts, or database-native
   controls such as PostgreSQL row-level security.
4. **Resource scoping is application-level access control.** The
   `hooks` resource-scope hook rewrites supported statement shapes; use
   strict mode with reject-unknown-shapes for fail-closed behavior, and
   combine it with database-native controls for high-security workloads.
   Scoping only applies to execution paths that run the hook pipeline.
   Raw escape hatches — `Prepare`/`Preparex` statements executed outside
   the hooked paths, `Conn`/`Connx` raw connections, raw `Begin`/`Beginx`
   transactions used through `database/sql` directly, `NamedStmt`, and
   PostgreSQL fetch/cursor internals — do not apply hook rewriting. Do not
   route tenant-scoped queries through those surfaces unless the caller
   applies equivalent predicates itself.
5. **Identifiers need allowlists.** Table/column/order-by identifiers cannot
   be bound parameters. Use the repository allowlists
   (`AllowedFields`, `AllowedJoins`, `AllowedHaving`, `AllowedRaw`) and
   validated `Paging.OrderBy` entries; never pass raw user input as an
   identifier or raw SQL fragment (`jsonbq.Raw`, `{{raw:name}}`, trusted
   expressions are trusted-input-only surfaces).
6. **Credentials and TLS are the application's responsibility.** Use
   least-privilege database accounts, verified TLS, and secret management
   outside this library. DSNs passed to `Open`/`Connect`/`FromConfig` may
   contain passwords; do not log them. The logger hook redacts sensitive
   named arguments by default, but custom hooks receive raw queries/args.

## Release integrity

Releases are tagged per module in lockstep (core first, then drivers,
`jsonbq`, `connection`, `connection-lite`) by `scripts/release.sh`.
Consumers should pin exact versions and verify `go.sum` entries through the
Go checksum database as usual; do not add `replace` directives pointing at
unreviewed forks in production builds.
