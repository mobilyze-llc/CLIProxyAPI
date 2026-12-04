# agy-pool

A loopback HTTP sidecar that serves Gemini `generateContent` and `streamGenerateContent` from
one warm `agy acp` process per Google account. CLIProxyAPI's `agy-pool` executor sends each
request here with `X-Agy-Account: <email>`, and this server sends it to that account's process.

Requires Node 22.18 or newer. It has no npm dependencies.

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `AGY_POOL_HOST` | `127.0.0.1` | Listen address |
| `AGY_POOL_PORT` | `8321` | Listen port |
| `AGY_BIN` | required | The resolved `agy` binary, not the `mise` shim |
| `AGY_POOL_PROFILES_DIR` | required | Parent of one `HOME` directory per account |
| `AGY_POOL_ACCOUNTS` | required | `profile=email` pairs, comma-separated |

Each account runs with `HOME=$AGY_POOL_PROFILES_DIR/<profile>` and file token storage.

## Install on x11

1. Copy `server.ts` to `~/services/agy-pool/`.
2. Log in each account once:
   `HOME=~/.local/share/agy-pool/profiles/<profile> AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1 AGY_ACP_FORCE_FILE_STORAGE=1 "$AGY_BIN" acp --login`
3. Copy `agy-pool.service` to `~/.config/systemd/user/`, then run
   `systemctl --user daemon-reload && systemctl --user enable --now agy-pool`.
4. Check `curl -s http://127.0.0.1:8321/health`. Every account should report `"ready": true`.

## CLIProxyAPI

```yaml
agy-pool:
  base-url: http://127.0.0.1:8321
  disable-antigravity-oauth: true
```

Add one auth file per account to the auth directory. A higher `priority` drains first:

```json
{"type": "agy-pool", "email": "elitman@gmail.com", "priority": 1}
```

## Behaviour

- `GET /health` lists each account's readiness and restart count.
- `GET /v1/models` lists `gemini-4-hydrogen`, `gemini-4-neon` and `gemini-4-carbon`, and one ID
  per effort level. A base ID uses the request's `thinkingLevel`, or low, medium and high
  respectively when there is none.
- Each request opens a new ACP session and closes it afterwards. The session's files under
  `.gemini/antigravity-cli` are then deleted.
- A request with `responseJsonSchema`, `responseSchema` or `responseMimeType: application/json`
  is checked locally. An invalid reply gets one repair prompt in the same session, and a second
  invalid reply returns `422`.
- An ACP quota error returns `429` with `Retry-After` when the error states a delay.
- Tool declarations, non-image inline data and non-text output modalities return `400`.
- A worker that exits or writes a non-JSON line fails its open requests and restarts alone.
