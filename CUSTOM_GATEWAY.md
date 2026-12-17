# Custom fleet gateway

This integration targets upstream [v8.1.28](https://github.com/router-for-me/CLIProxyAPI/releases/tag/v8.1.28) at `d5c7cba21`. It carries the fleet changes from `efa00b2`.

## Smart-burn routing

New sessions select an eligible account with the earliest future weekly reset. Claude uses its main 7-day watermark. Codex identifies the weekly window by its 10,080-minute duration, whether it appears as primary or secondary. An account with no usable weekly reset falls back to its short-window reset. Relative Codex reset values are anchored to the observation timestamp. Expired and malformed dates are ignored. Named model and code-review quota buckets do not affect unrelated traffic.

Existing credential priority, model eligibility, cooldown, retry exclusion, and WebSocket capability rules still apply. Equal reset dates use credential ID as a stable tie-breaker. A supported account with missing/expired data receives one ordinary new-session discovery selection per five minutes. This also bounds discovery while the first request is still in flight. Known dates win between discovery selections. Pools without usable quota dates fall back to round-robin. There is no background upstream polling.

Use the existing session-affinity wrapper with the fleet settings below.

```yaml
routing:
  strategy: smart-burn
  session-affinity: true
  session-affinity-ttl: 24h
  session-affinity-subagents: true
  session-affinity-rebind-on: quota
```

The TTL is refreshed by activity. Bindings are retained across changing quota rankings and temporary upstream failures. Quota, authentication, disabled credentials, and unavailable models can cause failover. Bindings remain scoped by provider, model, and client session identity, following upstream behavior. A service restart can discard in-memory affinity.

## Codex transport

Enable `supports_websockets = true` in the client provider and `"websockets": true` in each Codex OAuth credential. Leave `http_to_websockets` off. The fleet uses native WebSockets for small requests and preserves HTTP for HTTP clients.

Codex context requests of 8 MiB or more switch to HTTP upstream before sending.
The fleet uses this conservative threshold to avoid
the upstream close-1009 loop observed with a 25,102,631-byte compaction request.
The client socket stays open and receives the HTTP response as WebSocket events.
That connection then retains canonical history for HTTP continuations, including
replacement by a compacted transcript, and preserves its account binding. Small
requests on fresh connections still use WebSockets. `/responses/compact` continues
to use its existing HTTP implementation.

A large delta whose history exists only on the upstream socket is rejected with
`previous_response_not_found` before sending. The client must supply full context.
In native duplex steering mode, a large follow-up closes with the existing HTTP
replay signal, so a fresh full-context connection can select HTTP. The gateway
never retries an already submitted operation to change transport. The regression
tests exercise the real handler and executor at the captured failure size,
continuations, account binding, compaction replacement, and duplex reconnect.

## Upgrade and recovery

- Back up credentials and the entire hidden `auth/.codex-refresh/` journal together. Empty claim directories and committed receipts are both required. Rehearse restore with synthetic data before rollout. See [Codex refresh recovery](docs/codex-refresh-recovery.md).
- Use the custom Studio build and leave panel auto-updates disabled. Both the routing board and visual configuration must preserve `smart-burn` on save. The quota recorder must be the only consumer of the live usage queue.
- Keep the native `catalog-extra` plugin for Daybreak Blue. Check it alongside the bundled `gpt-6.3-astra` model. Retain the existing Muse catalog route, OpenRouter restrictions and Claude `native-entrypoints: [t3-code]`.
- Capture is disabled unless `AI_LEDGER_SPOOL_DIR` is set. Leave it unset on the mini. The private spool contains raw bodies until the separate uploader processes them.

## Validation

```sh
gofmt -l sdk/cliproxy/auth/selector_smart_burn*.go sdk/cliproxy/service_config_smart_burn_test.go
go test ./sdk/cliproxy/auth ./sdk/cliproxy ./sdk/capture
go test -race ./sdk/cliproxy/auth -run 'TestSmartBurn|TestManagerSessionAffinityAliasCooldownPreservesSelection|TestManagerAliasQuotaFailoverWithUnobservedTargetModel'
go test -race ./sdk/api/handlers/openai ./internal/runtime/executor -run 'TestResponsesWebsocket(Large|DuplexLarge|Capture)|TestCodexAutoExecutor.*HTTP'
go test ./...
go vet ./...
go build -trimpath -o bin/cliproxyapi ./cmd/server
```

The fleet repository owns the Mac mini operations and recovery runbook at `machines/sharads-mac-mini/HUB.md`. A build or test run does not install or restart the gateway.
