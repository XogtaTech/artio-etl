# Local ETL API: saved-pipeline Git publishing

This **unauthenticated loopback development API is not a production public API**.
It binds to `127.0.0.1`. Do not expose it through a public reverse proxy, port
forward, or shared machine without a separate authenticated security boundary.
Local processes are trusted. Host/Origin checks mitigate browser attacks; they
are not user authentication. Artio Ingest authentication is not used or changed.

Run the existing control-plane script with `--pipelines`, optionally
`--artio-etl`, `--port`, `--host` (default `127.0.0.1`), and the new
`--git-settings` argument. `--host` exists for the container image
(`pyspark/setup/`), which binds `0.0.0.0` inside its own network namespace
and is published on the host's loopback only; on a host, leave it at the
default. Git settings default
to the current user's `.artio-etl/remote.json` in their home directory. Direct
script execution and namespace-package imports are both supported. Only the
Python standard library is required.

## Contract

### Remote settings

`GET /v1/remote` returns either `{ "configured": false }` or:

```json
{
  "configured": true,
  "provider": "github",
  "repo": "owner/repository",
  "branch": "main",
  "directory": "pipelines",
  "token_env": "ETL_GIT_TOKEN",
  "revision": "<64 lowercase hexadecimal characters>"
}
```

GET never resolves credentials. Missing settings mean unconfigured; unreadable,
corrupt, oversized, symlinked, or invalid settings produce a generic explicit
500 error, never a misleading unconfigured response.

`PUT /v1/remote` accepts only `provider`, `repo`, `branch`, `directory`,
`token_env`, `token_file`, and `username`. It returns the same configured shape
as GET. `configured` and `revision` are response fields, not PUT fields.

- `provider`: `github` or `bitbucket` (Cloud only).
- `repo`: exactly `owner/repository` or `workspace/repository`; not a URL.
- `branch`: required target branch, validated as a conservative Git branch name.
  The target must already exist at the provider. No default-branch discovery.
- `directory`: relative repository directory; omitted or empty means repository root.
  Components start with an ASCII letter, digit, or underscore and otherwise
  contain letters, digits, underscores, dots, or hyphens. Traversal, `.git`,
  empty components, and absolute paths are rejected.
- Exactly **one** of `token_env` or `token_file` must be nonempty. The unused
  field may be omitted or an empty string. Both nonempty or both empty are invalid.
  `token_env` is an uppercase environment-variable identifier, not its value.
  `token_file` is an absolute or `~/` local file path, not file contents.
  There is no vault or `secretref://` integration.
- Optional `username`: Bitbucket username/email for HTTP Basic authentication
  with a token resolved from the reference. Omitted or empty uses Bitbucket Bearer
  authentication (appropriate for compatible access tokens). GitHub always uses
  Bearer authentication; a supplied username does not change that.
- Unknown fields, including `token`, `api_base`, custom hosts, and secret values
  in place of syntactically valid references are rejected with 422.

All supplied field values must be strings; null and other nonstring values are
rejected. Empty optional fields are omitted from stored settings and GET/PUT responses.
Settings store only those references and public metadata, using same-directory
atomic replacement and mode **0600**. No token lookup occurs during PUT or
DELETE. Revision is SHA-256 of normalized, sorted compact JSON settings, not a
hash of credential values. Changing token contents does not change the revision.

`DELETE /v1/remote` removes settings and returns **204 with no body**, including
when already absent. It does not delete environment variables or token files.

### Publish a saved pipeline

`POST /v1/pipelines/{URLencoded filename}/publish` accepts exactly:

```json
{
  "mode": "push",
  "message": "Publish saved customer pipeline",
  "expectedCommitSha": "<40-character saved pipeline SHA>",
  "expectedRemoteRevision": "<64-character remote config revision>"
}
```

`mode` is `push` or `pr`. A commit message is required, single-line, nonblank,
control-character-free, and at most 4096 characters. Both hashes are mandatory
and nonempty. The pipeline SHA is the existing API's truncated SHA-256 of saved
bytes, **not** a provider commit SHA. Obtain it by GET/save; obtain the settings
revision from GET/PUT remote. Request bodies must not contain a draft/document.

The API reads only the saved JSON file, checks both hashes, and calls the existing
engine `validate()` before resolving any credentials or contacting a provider.
Engine findings retain the existing `{"stage":"validate","errors":[...]}`
422 response. Valid JSON unsupported by the configured engine cannot be published.

Filename validation requires a basename ending in `.pipeline.json`, starting
with an ASCII letter, digit, or underscore, with only letters, digits, spaces,
underscores, dots, and hyphens thereafter (maximum 240 characters). Paths,
backslashes, NUL/control characters, symlinks, nonregular files, and traversal
are rejected. File reads are bounded to 16 MiB and use a directory descriptor
and `O_NOFOLLOW`. Publish uploads **the exact saved bytes**, including formatting
and final newline, to `directory + filename`; validation does not reserialize
the uploaded content.

Successful response:

```json
{
  "path": "pipelines/customer.pipeline.json",
  "branch": "main",
  "mode": "push",
  "commit": "https://github.com/owner/repository/commit/<provider commit hash>",
  "url": "https://github.com/owner/repository/blob/<provider commit hash>/pipelines/customer.pipeline.json"
}
```

`commit` is the web commit URL, not a hash. `url` is the file snapshot URL at
that commit, with the repository-relative path URL-encoded (preserving slashes).
Bitbucket uses `/commits/{hash}` and `/src/{hash}/{quoted path}`, respectively.

PR mode additionally returns `pull_request` on confirmed creation/reuse. If the
commit succeeded but PR lookup/creation failed or could not be confirmed, the
response is still **200**, includes the commit and its URL, and has a truthful
`warning` instead of `pull_request`. **Do not treat a warning as a failed push.**
All returned web links are constructed from validated identifiers on HTTPS
`github.com` or `bitbucket.org`, never copied from provider-supplied URLs.

Error bodies use a static `detail` unless returning engine validation findings:

| Status | Meaning |
| --- | --- |
| 400 | Malformed/duplicate-key JSON or invalid body framing |
| 403 | Non-loopback Host or forbidden browser Origin/fetch context |
| 404 | Saved pipeline missing or remote unconfigured |
| 409 | Saved SHA/config revision mismatch, or provider conflict (409/412) |
| 413 / 415 | Oversized JSON / wrong content type |
| 422 | Invalid settings/request, invalid saved pipeline, missing/invalid token reference |
| 500 | Settings I/O/corruption or engine validation unavailable |
| 502 | Provider failure, redirect, or invalid/oversized provider response |

### Provider behavior and concurrency limits

- Push writes the configured target branch. PR mode uses a deterministic
  `artio-etl/<filename-slug>-<full-SHA256>` branch derived from the original filename
  **and target branch**, avoiding collisions between similar sanitized names.
- Missing PR branches are created from the target. Creation statuses and ref
  existence are checked explicitly, including a concurrent branch creator;
  provider error text is never used to determine behavior.
- GitHub Contents writes supply the current blob SHA for updates and omit it
  for new files. Bitbucket multipart `/src` writes supply the observed branch
  head as `parents`, with the file path disambiguated from form metadata.
- Open PRs matching source and destination are looked up and reused. PR lookup
  uses provider-side filters rather than following provider pagination URLs.
- No blind write retries. A timeout or malformed response during a commit write
  may mean the commit happened: inspect the remote before trying again. A branch
  may remain if branch creation succeeded but committing subsequently failed.
- One in-process lock covers config GET/PUT/DELETE, publishes, and API saves.
  Each publish keeps its initial config object and immutable saved bytes even if
  an external process edits disk during validation. API saves replace atomically.
  This is **not** a cross-process filesystem lock or a distributed transaction.
- GitHub blob-SHA updates protect the file, not every unrelated commit on its
  branch. Bitbucket `parents` records the observed parent but should not be
  treated as a guaranteed branch-wide compare-and-swap under every provider
  race; no unconditional force/retry recovery is attempted. Branch protection
  and isolated PR branches remain recommended.

### Transport and local browser protection

Credentials are resolved at publish time, trimmed, bounded to 16 KiB, and must
be nonempty ASCII without embedded whitespace/control characters. Token files
must be regular non-symlink files; filesystem permissions remain the user's
responsibility. Missing credentials result in **zero provider requests**.

Only `api.github.com` and `api.bitbucket.org` are contacted, using verified HTTPS
and TLS >= 1.2. No redirects (even same-host), custom API hosts, or automatic
retries are supported. `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY` (or their
lower-case forms) are honoured by the estate's one proxy rule (artio-ingest's
`docs/PROXY.md`; `egressproxy.py` passes this repository's copy of its test
vectors, `testdata/proxy-conformance.json`): the request goes through the proxy's `CONNECT`
tunnel, TLS is end to end with the provider and verified against the provider's
name (never the proxy's), and the provider token travels inside the tunnel. The
proxy is reached over `http://` (`http://[user:password@]host:port`; credentials
go to the proxy as `Proxy-Authorization` and are never logged). A malformed value
of any of the variables, a scheme other than `http` (even in `HTTP_PROXY`, which
an https request never uses), both spellings of a variable set to different
values, or a malformed `NO_PROXY` entry, is refused (422) naming the variable,
before any request. `NO_PROXY` takes names (`.name` and `*.name` for subdomains
only), addresses, CIDR ranges and `:port`; loopback, link-local, metadata and
in-cluster Kubernetes API addresses are always direct. A proxy in use is warned
once per process on stderr, credentials shown as `REDACTED`, with `NO_PROXY` and
the fact that the proxy chooses the address each connection reaches. Provider I/O has a 15-second
socket timeout, a 30-second response-body deadline, and a 2 MiB response limit.
Non-success response bodies are not read. Provider response text, exception text,
request URLs, and credentials are not emitted into API errors/logs. Request logs
contain only the HTTP method, not request paths, query strings, or bodies.

All requests require a loopback Host (`localhost` or a loopback IP). Mutations
reject non-loopback/null Origins and cross-site fetch contexts. Loopback Origins
on valid ports are allowed, including a same-origin Vite proxy with
`Origin: http://localhost:5173` forwarding to an API Host on port 8000. CLI clients
may omit Origin. There is no permissive CORS header. New config/publish JSON
bodies are limited to **64 KiB**, require `application/json`, and reject ambiguous
framing/duplicate keys. Existing connection endpoints are otherwise unchanged.

## Running it for more than one person

This service binds `127.0.0.1` and authenticates nobody, so on a workstation
there is one caller — whoever started it — and they are the administrator.
Nothing needs configuring for that, and it is the case the tool was written
for.

There is one shape in which it serves a team: something on the same host that
signs people in and forwards to it. An oauth2-proxy or Pomerium sidecar can
reach `127.0.0.1` and passes the signed-in identity's groups on in
`X-Forwarded-Groups`. In that arrangement:

    ARTIO_ETL_ADMIN_GROUP=etl-admins

names the group that may change the git remote. The header is taken from a
proxy on this host alone: anybody who reaches the port can write one. Where the
proxy is elsewhere, or this service runs in a container and the proxy on the
host comes from the container network's gateway, name its address:

    ARTIO_ETL_TRUSTED_PROXIES=172.18.0.1/32

One or more networks, comma separated. With it set, nobody else is answered at
all. Everybody else may still list,
open, save and publish pipelines, and may read the remote — an author
publishes to it, so an author has to be able to see it.

**Set it in the same breath as the proxy.** Unset means the workstation rule,
where every caller is the administrator, and that rule applied to a shared
service means every signed-in person can repoint the repository. The variable
being set is what declares that identities exist; there is nothing else here
that can tell.

`X-Forwarded-Groups` is comma separated, so it cannot unambiguously carry LDAP
distinguished names — a DN contains commas, and `CN=a,OU=G` is either one
group or two with no way to tell. Name the group by its name, which is what
the proxies that set this header emit from an OIDC claim. A single DN does
work, because the whole header value is compared as well as each part, but a
list containing one cannot be represented.

The rest of the estate does its own authentication rather than relying on a
proxy: `artio-ingest-api` binds a directory or an identity provider itself
(`artio/docs/AUTHORIZATION.md`), and Artio Orchestra verifies a signed token
(`artio-orchestra/docs/AUTHORIZATION.md`). This service is the local one, and the
difference is deliberate rather than an omission.

### Cross-site mutations

Mutations require a loopback `Host` and refuse a cross-site `Sec-Fetch-Site`.
`ARTIO_ETL_ALLOWED_ORIGINS` pins exact origins for a deployment that wants
them; unset accepts any loopback origin, because Vite falls back to the next
free port when 5173 is taken and pinning two origins by default would break
the editor the first time another dev server was running.

That default is defensible only because the origin is not what holds this up.
Two other things do, and neither was written down before:

- every mutation requires `Content-Type: application/json`, which is not a
  simple request, so a cross-origin `fetch` is preflighted; and
- nothing answers `OPTIONS`, so the preflight fails and the request is never
  made.

A form post needs no preflight but cannot set that content type, and `_body`
refuses it. Both are pinned by `test_control_plane.CsrfSurface`, because
adding an `OPTIONS` handler for some unrelated convenience would remove one of
them and nothing else would notice.

A page on another loopback port is served by a process already running as the
operator, and such a process can reach `127.0.0.1:8000` directly without a
browser at all. The loopback bind is the boundary; this is defence in depth
over it.

## Offline verification

From the repository root, run the stdlib suite using
`python -B -m unittest discover -s services/api -p 'test_*.py' -v`, or use package
imports with `python -B -m unittest services.api.test_remotes services.api.test_control_plane`.
Set `ARTIO_ETL_TEST_BIN` to an installed local engine executable to enable the
optional real-validator HTTP integration test. That test validates only; it does
not execute its JDBC/Iceberg pipeline. All provider connections are mocked.

Coverage includes both providers/modes, exact bytes, hash conflicts, real loopback
HTTP, settings permissions, credential-reference behavior, JSON limits and origin
guards, symlink rejection, branch races, optimistic-write parameters, PR reuse,
partial PR failure, redirect refusal, response bounds, and generic error/log safety.
No live provider verification is performed; account permissions, branch protection,
and provider-specific concurrent-writer behavior must be qualified separately.