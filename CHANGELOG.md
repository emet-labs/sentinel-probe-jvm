# Changelog

## Unreleased

### Added

- `EpochStateFile.take` and `EpochStateFile.save` keep the sealed Sequence Epoch in a file across
  a clean restart, so it needs no `rearm-activation` (EME-532).

### Changed

- `OtlpLogReceiver.decide` treats a remaining Transport Budget under 1 ms as elapsed: it arms no
  `DecisionTimer` and fails at once, as every Probe SDK does (#536). A negative `Long` is still a
  budget of 2^63 ns or more and waits.
- `OtlpLogReceiver.close()` is idempotent: a second call does nothing.

## 0.2.0 - 2026-12-03

Pre-MVP milestone 1.

### Breaking

- The Connect transport is removed (#462). Sentinel serves no `SentinelDecisionService.Decide`
  RPC; the enforcement gate reads each DecideResponse from `OtlpLogReceiver` (ADR-0040).
  - `client.SentinelTransport`, `ConnectError`, `TransportOptions` and the Connect error
    envelope parser are deleted, and with them the `enforcement.CodedError` interface and the
    `connect-<code>: …` audit reason.
  - The `ProbeClient` decider parameter is optional:
    `ProbeClient(config, decider: ((DecideRequest) -> DecideResult)? = null)`. Without one the
    client is detect-only, and `decideFunc()` returns
    `DecideResult.Err(IllegalStateException("DecideResponse receiver is not configured"))`, so
    the gate applies its fail mode. `ProbeClient.fromLogReceiver` is unchanged.
  - `ProbeClient.decider()` is removed; use `decideFunc()`.
  - `ProbeClient.Config.sentinelBaseUrl` defaults to `""`. It is the OTLP base URL the host
    passes to its exporter; `ProbeClient` never dials it.
