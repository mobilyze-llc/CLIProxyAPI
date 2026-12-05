# mobilyze-llc/CLIProxyAPI

A fork of [router-for-me/CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI) that adds the `soonest-reset` credential selector (MASTRA-765). The selector sends each new session to the account whose weekly window resets soonest, among accounts that still have quota. New sessions rotate across the accounts of that provider whose weekly resets fall within an hour of the soonest one.

- Base: upstream tag `v8.1.4` (`38fe9295`).
- To move to a new upstream tag: `git fetch upstream --tags`, create a branch from `main`, and
  merge the tag into it. Keep `.github/workflows/` to our own workflows. Land the branch through
  a normal pull request, which Mergify merges with a merge commit. Do not rebase: a rebase needs a
  force-push past the `non_fast_forward` rule on `main`.
- Never push upstream tags to this repo. Upstream's release and Docker workflows were removed, but a pushed upstream tag still carries them in its own tree.
- Our releases use tags of the form `v8.1.4-mob.N`.
- Selector source: zsprackett/CLIProxyAPI commits `faa4ccff`, `01ad0021` and `67f5749d` (MIT), with authorship kept. `4d7b2e84` (model-scoped weekly windows) was left out.

## Subscription reserves

Configure a percentage to keep available for direct use of a Claude or Codex OAuth account:

```yaml
routing:
  quota-reserves:
    - provider: claude
      email: personal@example.com
      percent: 20
    - provider: codex
      email: personal@example.com
      percent: 20
```

A 20% reserve excludes the account once either its active five-hour or weekly window is at
least 80% used. This applies before session affinity, pinned credentials and selector fallback,
so existing sticky sessions move to another eligible account. If none are available the request
fails; the reserve is never relaxed. Set `percent: 0` or remove the rule to disable it. Account
matching ignores email case and whitespace. Reserves apply to all models using the matching account.

Protected accounts wait for usable window usage, rather than account metadata alone. Claude
requires both windows; Codex plans that report only a weekly window remain supported. Reserve
enforcement retains each observed window across partial readings, credential refreshes and
restarts. Partial polling data does not replace complete ordinary routing observations. Zero-minute
Codex placeholders are inactive. A missing window or an unanchored zero cannot clear a known high
reading. A valid reading with a reset time can clear it, and a known reset still releases the account when
later readings omit that window. High usage without a reset time stays blocked until a usable
new reading clears it. Usage is observed from upstream responses and the existing five-minute
background usage reader, including usage outside the proxy. Reporting delays and requests already in flight can overshoot the threshold. An expired
window no longer blocks the account; a newer reading below the threshold also restores eligibility.
Reserves do not cancel requests already in progress or prevent direct use outside the proxy.

With reserves configured, credential selection uses request-time filtering rather than the
cached scheduler. Other accounts retain their existing availability and routing rules.

Reserve rules require local credential selection. An active reserve combined with `home.enabled`
is rejected at startup, SDK construction and reload; Home dispatch also fails closed if an
invalid combination is installed directly through the low-level manager API.

## agy-pool quota and AllowanceBar compatibility

The `agy-pool` provider reads quota from the fork-owned sidecar `sidecars/agy-pool/server.ts`.
The sidecar serves `GET /usage` for enabled buckets and
`GET /usage?includeDisabled=1` for all buckets, from one 30-second cache per account.

Fork logic lives in `internal/api/handlers/management/agy_pool_quota.go`. Upstream files carry
only these hooks. Keep them when merging an upstream tag:

| File | Hook | Applies to |
| --- | --- | --- |
| `auth_files.go` | `ListAuthFiles` adds the `agy-pool` quota plugin via `h.withAgyPoolQuota` | v0 and v8 |
| `auth_files.go` | `buildAuthFileEntryLocked` calls `h.applyAgyPoolCompatEntry` before `return entry` | v0 |
| `auth_files_refresh.go` | the v8 refresh calls `h.withAgyPoolQuota` | v8 |
| `api_tools.go` | `APICall` calls `h.handleAgyPoolAPICall` after `h.authByIndex` | v0 |
| `plugin_quota.go` | `FetchCredentialQuota` and `fetchQuotaForPlugin` route `agy-pool` to `h.fetchAgyPoolQuota` | v0 and v8 |

On `/v0/management`, with `agy-pool.base-url` set, an `agy-pool` credential is listed as
`type: antigravity` and `provider: antigravity`, with `project_id: agy-pool` when it has none.
Its `api-call` requests are answered without calling Google: `:loadCodeAssist` returns an inner
`404`, and `:retrieveUserQuotaSummary` returns the sidecar's `includeDisabled=1` body. This lets
an unmodified AllowanceBar read pooled quota. `/v8/management/credentials`,
`/v8/management/requests/api-call` and `/v8/management/plugins/agy-pool/quota` keep the
`agy-pool` provider and plugin.

## Merge policy

Mergify merges changes to main after the required checks pass. Changes to authentication, quota
routing, APIs, runtime executors, or merge configuration also require the Unfret App check.
The `hold` label keeps a pull request open for operator review.
