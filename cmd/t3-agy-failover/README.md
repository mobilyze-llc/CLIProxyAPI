# T3 Antigravity failover

Run one controller for the configured T3 hosts. It watches active threads and continues a new usage-limit failure only when agy-pool confirms exhaustion for the failed model family. It skips existing failures on the first snapshot unless the journal tracks a continuation. It leaves T3 settings alone.

## Install

Build from the repository root on the controller host.

```sh
umask 077
mkdir -p $HOME/services/t3-agy-failover $HOME/.config/t3-agy-failover/tokens $HOME/.config/systemd/user
CGO_ENABLED=0 go build -o $HOME/services/t3-agy-failover/t3-agy-failover ./cmd/t3-agy-failover
cp cmd/t3-agy-failover/t3-agy-failover.service $HOME/.config/systemd/user/
```

On each T3 host, issue a scoped session.

```sh
t3 auth session issue --scope orchestration:read --scope orchestration:operate
```

Copy only the bearer token into the corresponding token file on the controller over a private channel. Use a trusted network or HTTPS. Create `$HOME/.config/t3-agy-failover/config.json` using your provider instance IDs and agy-pool email addresses.

```json
{
  "healthAddr": "127.0.0.1:8322",
  "poolUrl": "http://127.0.0.1:8321",
  "stateDir": "/home/ericlitman/.local/state/t3-agy-failover",
  "hosts": [{
    "name": "bee101",
    "baseUrl": "http://bee101.tail062eee.ts.net:3773",
    "tokenFile": "tokens/bee101",
    "accounts": [
      {"instanceId": "antigravity_helium", "email": "helium@example.org"},
      {"instanceId": "antigravity_clawdilize", "email": "clawdilize@example.org"}
    ]
  }],
  "modelFamilies": {"optional-opaque-slug": "gemini"}
}
```

Relative token and state paths resolve from the config directory. Use `--config` or `T3_AGY_FAILOVER_CONFIG` to change the config path. The controller creates its state directory with mode `0700`. Use a separate directory for each controller.

```sh
chmod 0600 $HOME/.config/t3-agy-failover/config.json $HOME/.config/t3-agy-failover/tokens/bee101
systemctl --user daemon-reload
systemctl --user enable --now t3-agy-failover.service
curl -i http://127.0.0.1:8322/health
```

## Operate

The loopback health check returns 200 while all hosts are watching and the pool and journal are healthy. A 503 response identifies blocked, disconnected or stale hosts and degraded dependencies. Check the last 100 decisions for skipped failures. An unverified email means T3 omitted the email and the controller trusted the configured mapping. A mismatched email excludes the account.

To rotate a token, issue a replacement, replace the private token file, run `systemctl --user restart t3-agy-failover`, verify health and revoke the old session. Restart after correcting a protocol mismatch. A damaged or unwritable journal suspends dispatch. Restore the private journal from a known good copy and reconcile outstanding continuations before restarting. Deleting the journal loses the record of pending commands.

Stock T3 checks the thread and dispatches in separate RPCs. A user can still change the thread between the final read and the command. The controller reuses the original IDs and target after an uncertain dispatch. Ticket acquisition and the WebSocket handshake each have a 15-second timeout. Established connections use TCP keepalive and cancellation. Health reports stale observations after two missed 20-second heartbeats or two missed 30-second pool checks.
