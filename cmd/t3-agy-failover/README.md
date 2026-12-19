# T3 Antigravity failover

Run one controller for the configured T3 hosts. It watches active threads and continues a new usage-limit failure only when agy-pool confirms exhaustion for the failed model family, including threads auto-snoozed by T3 limit recovery while respecting manual snoozes. It skips existing failures on the first snapshot unless the journal tracks a continuation.

On sync, every 30 seconds and after a switch, the controller ranks available Gemini accounts by weekly reset, then five-hour reset, then lowest remaining quota. It points pool defaults, favorites and enabled pool-configured scheduled tasks to the first account and the fallback to the second, or the first if only one is available. When an idle thread is bound exclusively to enabled pool `fresh_session` scheduled tasks, it updates that thread's provider instance while preserving its model and options. It preserves models, options and providers outside the configured pool. Other existing threads stay on their current account until a five-hour or weekly limit stops a run.

## Install

Build from the repository root on the controller host. The controller builds only for Unix hosts.

```sh
umask 077
mkdir -p $HOME/services/t3-agy-failover $HOME/.config/t3-agy-failover/tokens $HOME/.config/systemd/user
CGO_ENABLED=0 go build -o $HOME/services/t3-agy-failover/t3-agy-failover ./cmd/t3-agy-failover
cp cmd/t3-agy-failover/t3-agy-failover.service $HOME/.config/systemd/user/
```

On each T3 host, issue a scoped session. If T3 denies a `settings:write` request, the controller records `steering_denied` and continues watching for failover without retrying settings writes on that connection.

```sh
t3 auth session issue --scope orchestration:read --scope orchestration:operate --scope settings:write
```

Copy only the bearer token into the corresponding token file on the controller over a private channel. Use a trusted network or HTTPS. Create `$HOME/.config/t3-agy-failover/config.json` using your provider instance IDs and agy-pool email addresses.

```json
{
  "healthAddr": "127.0.0.1:8322",
  "poolUrl": "http://127.0.0.1:8321",
  "stateDir": "/home/user/.local/state/t3-agy-failover",
  "hosts": [{
    "name": "host1",
    "baseUrl": "http://host1.example.ts.net:3773",
    "tokenFile": "tokens/host1",
    "accounts": [
      {"instanceId": "antigravity_first", "email": "first@example.org"},
      {"instanceId": "antigravity_second", "email": "second@example.org"}
    ]
  }],
  "modelFamilies": {"optional-opaque-slug": "gemini"}
}
```

Relative token and state paths resolve from the config directory. Use `--config` or `T3_AGY_FAILOVER_CONFIG` to change the config path. The controller creates its state directory with mode `0700`. Use a separate directory for each controller.

```sh
chmod 0600 $HOME/.config/t3-agy-failover/config.json $HOME/.config/t3-agy-failover/tokens/host1
systemctl --user daemon-reload
systemctl --user enable --now t3-agy-failover.service
curl -i http://127.0.0.1:8322/health
```

## Operate

The loopback health check returns 200 while all hosts are watching and the pool and journal are healthy. A 503 response identifies blocked, disconnected or stale hosts and degraded dependencies. Check the last 100 decisions for skipped failures. An unverified email means T3 omitted the email and the controller trusted the configured mapping. A mismatched email excludes the account.

To rotate a token, issue a replacement, replace the private token file, run `systemctl --user restart t3-agy-failover`, verify health and revoke the old session. Restart after correcting a protocol mismatch. A damaged or unwritable journal suspends dispatch. Restore the private journal from a known good copy and reconcile outstanding continuations before restarting. Deleting the journal loses the record of pending commands.

Stock T3 checks the thread and dispatches in separate RPCs. A user can still change the thread between the final read and the command. The controller reuses the original IDs and target after an uncertain dispatch. Ticket acquisition has a 15-second timeout. Established connections use TCP keepalive and cancellation. Health reports stale observations after two missed 20-second heartbeats or two missed 30-second pool checks.
