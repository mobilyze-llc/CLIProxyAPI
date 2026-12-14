# agy-pool

A loopback HTTP sidecar on `127.0.0.1` that serves Gemini `generateContent` and `streamGenerateContent` from
two warm `agy acp` processes per Google account: one for text and one for images. CLIProxyAPI's `agy-pool` executor sends each
request here with `X-Agy-Account: <email>`, and this server sends it to that account's process.

Requires Node 22.18 or newer and `agy` 1.5.30. It has no npm dependencies.

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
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
4. Check `curl -s http://127.0.0.1:8321/health`. Every account should report `"ready": true` and
   `"imageReady": true`.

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

- `GET /health` lists each account's text and image readiness and restart counts.
- `GET /usage` with `X-Agy-Account` runs `agy usage --json` in that account's `HOME` and returns
  `{"groups": [{"displayName", "description", "buckets": [{"bucketId", "displayName", "window",
  "remainingFraction", "resetTime", "description"}]}]}`. Disabled buckets, groups with no enabled
  bucket and `1970-01-01` reset times are left out. `GET /usage?includeDisabled=1` also returns
  disabled buckets, each with `"disabled": true`. A successful read is cached per account for
  30 seconds, and both views and concurrent requests share one read. A failed or malformed read
  returns `502`, and so does a returned bucket with no numeric `remaining_fraction`.
- The models are `gemini-4-hydrogen`, `gemini-4-neon` and `gemini-4-carbon`, and one ID per
  effort level. A base ID uses the request's `thinkingLevel`, or low, medium and high
  respectively when there is none.
- Request fields are read in camelCase or snake_case, such as `generationConfig` or
  `generation_config`.
- Each request opens a new ACP session and closes it afterwards. The session's files under
  `.gemini/antigravity-cli` are then deleted.
- A request with `responseJsonSchema`, `responseSchema` or `responseMimeType: application/json`
  is checked locally. An invalid reply gets one repair prompt in the same session, and a second
  invalid reply returns `422`.
- An ACP quota error returns `429`. When the error states a delay (`retryDelay`,
  `quotaResetDelay` or prose such as "retry in 42s"), the reply carries a `RetryInfo` detail with
  the exact delay and a `Retry-After` header in whole seconds.
- A quota `error` session update, or a reply that is only a `⚠` quota notice with zero token
  usage, also returns `429`. A notice without a delay takes the reset time of an exhausted Gemini
  bucket from `agy usage`.
- `stopSequences` truncate the reply at the earliest match. `maxOutputTokens` and `temperature`
  are accepted and ignored, because ACP has no such settings.
- Text models reject non-image inline data, non-text output modalities and `candidateCount` above 1.

### Function calling

Send Gemini `tools[].functionDeclarations` to either text endpoint. Each declaration takes a unique
name, an optional description and an optional object schema in `parameters` or `parametersJsonSchema`.
The pool accepts local JSON pointers and converts Gemini's string-encoded numeric constraints.
Unsupported schema assertions, external references, non-function tools and requests that combine
enabled functions with JSON output return `400`.

Set `toolConfig.functionCallingConfig.mode` to choose how the pool handles a turn.

| Mode | Behaviour |
| --- | --- |
| `AUTO` (default) or `MODE_UNSPECIFIED` | Offer all functions and accept text or calls. |
| `NONE` | Offer no functions. Tool history and JSON output still work. |
| `ANY` | Require at least one call and validate each call's arguments. |
| `VALIDATED` | Accept text and validate each call's arguments. |

Only `ANY` and `VALIDATED` accept `allowedFunctionNames`, a nonempty list of declared names.
These modes buffer streamed output until validation succeeds. Invalid calls or a missing required
call return `502`. Set `generationConfig.thinkingConfig.includeThoughts` to receive thought parts.
Stop sequences apply only to visible text.

The final candidate contains all `functionCall` parts in model order, including repeated calls.
For SSE, read them from the final event. The caller executes each function and sends back the model
turn followed by `functionResponse` parts on a user or function turn. The pool passes names, IDs,
arguments and results as labeled JSON text and sends inline result images as adjacent image blocks.
It skips historical thoughts and signatures.

The pool gives each tool session a private loopback HTTP MCP route. The route records calls in
memory and returns `OK`. It never executes caller functions. Only the session's declared names can
receive one-time permission. The pool restores original names and removes the outer `toolSummary`
added by `agy`. A caller's own `toolSummary` stays inside the argument object.

Use dedicated account profiles. On startup the pool clears each profile's
`.gemini/antigravity-cli/mcp` directory and makes it read-only so `agy` loads tools eagerly.
A `PostInvocation` hook in `workspace-tools/.agents/hooks.json` ends the tool turn after one
model invocation. Plain text, JSON repair and image sessions keep using `workspace`.
Image models reject tool declarations with `400`.

### Images

- `gemini-3.1-flash-image`, `gemini-nano-banana-2.1`, `gemini-3-pro-image-preview` and
  `gemini-nano-banana-3` run on the account's `wandermuse-image` agent, which may call only
  `generate_image`. Antigravity picks the image model; the ID is echoed in `modelVersion`.
- The prompt is the system instruction and the text parts. Up to 3 inline images are written to
  `workspace/.agy-pool-inputs/<request>/` as `image_paths` and deleted after the request.
- `imageConfig.aspectRatio` defaults to `1:1`. A ratio outside `1:1`, `2:3`, `3:2`, `3:4`, `4:3`,
  `9:16` and `16:9` snaps to the nearest one. `imageSize` is ignored.
- The reply has one `inlineData` part. A refused image returns `200` with no parts and
  `finishReason: IMAGE_SAFETY`. A quota failure returns `429`. No image for any other reason
  returns `502`.
- Only a file inside the session's `brain/<sessionId>` directory is returned.
- A missing `X-Agy-Account` returns `400`. An account the pool does not have returns `503`, so
  CLIProxyAPI moves to its next account.
- A worker that exits or writes a non-JSON line fails its open requests and restarts alone.
  Restarts after consecutive startup failures back off from 1 to 30 seconds.
