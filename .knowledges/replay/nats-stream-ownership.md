---
type: Mechanic
title: NATS stream ownership
description: What NewNATSReplayer sends to the server in managed and in bound mode, which checks a bound stream must pass and where they run again, which settings a bound replayer copies from the stream, what a bound publish adds, and the state and lock behind a worker's later check.
tags: [replay, nats, stream, bind, managed, create-or-update, validation, snapshot, expected-stream, publish-header, depth-read, worker, startup-warning]
status: draft
generated: {by: "claude/opus-5.5", at: 2026-12-13T00:00:00Z}
sources:
  - {resource: replay/nats.go, digest: sha256:fa00f5c6cf6331f9, revision: cd56921}
  - {resource: replay/validation.go, digest: sha256:c187cd7d5d6ad39d, revision: cd56921}
  - {resource: replay/nats_worker.go, digest: sha256:847826451a57fd91, revision: cd56921}
  - {resource: wiring.go, digest: sha256:18043cbe8cf7ddfb, revision: cd56921}
---

# What it does

Answers: who owns a NATS replayer's stream, what `NewNATSReplayer` sends in each mode,
what a bound replayer checks and copies, what its publishes carry, and how a worker checks the stream again later.
`docs/replay-system.md` ("Bind to a Stream an Administrator Owns") gives the checklist, the header's cost, the permissions,
and the rollout rule an operator sees.
It does not say that the option check runs with the other option checks before any request,
that the checks read only the lookup's reply,
that the copied settings come from the handle's cached information at lookup and never again,
or that the worker's later check shares one state across both cluster goroutines behind its own lock.

# How it works

`NATSReplayerConfig.BindExistingStream`, set by `WithBindExistingStream`, chooses the mode.
`NewNATSReplayer` refuses a nil JetStream handle, applies the options,
and runs `validateNATSReplayerConfigForChecked`;
for a bound configuration that includes `validateNATSBindOptions`,
one `types.OptionError` for each of `MaxAge`, `MaxMsgs`, `MaxBytes`, `Replicas`, `DiscardPolicy` and `DuplicateWindow`
that differs from `DefaultNATSReplayerConfig()`, joined with every other option error.
A failure here returns before any request.
Both modes then run under one 10-second context.

**Managed** (the default) sends one `CreateOrUpdateStream` with a whole `StreamConfig`:
the name, a fixed description, subjects `{prefix}.*.*`, work-queue retention, file storage,
and the six settings from the configuration.
On an update the server also resets fields the request leaves out,
among them the message-size and per-subject limits, the metadata, direct get, compression, the consumer limits and the consumer cap,
so a managed start replaces what an administrator set there.

**Bound** calls `bindNATSStream`, whose only request is `js.Stream`, the stream-info lookup.
It sends no create, update or delete on any path.
A lookup error that is `jetstream.ErrStreamNotFound` is wrapped with the text that binding never creates a stream;
any other lookup error, a deadline included, is wrapped with the text that a denied permission and an unreachable server look the same.
On success it takes `stream.CachedInfo().Config`, the configuration the lookup's reply carried,
and passes it to `validateBoundStreamConfig` with the subject prefix.
That function makes no request and returns every violation joined, in a fixed order:
retention not work-queue; any of the four subjects `{prefix}.{high,low}.{A,B}` not matched by a stream subject;
a subject transform whose source is empty or matches one of them; sealed; a mirror; no-ack;
a consumer-limits inactive threshold; a subject delete-marker TTL.
`subjectMatches` matches a literal subject against a pattern, `*` for one token and `>` for one or more.
A violation is wrapped as "cannot be bound".
On a pass it copies the six settings from that same configuration into the replayer's `config`,
so `Config()` returns the server's values (-1 for no message or byte limit; for a zero duplicate window the server's choice, two minutes unless `MaxAge` or the account's limit is shorter).
They are copied at lookup because each depth read replaces the handle's cached information.

Both modes return the same `NATSReplayer`; only `config.BindExistingStream` tells them apart afterwards.
Consumers are written the same way in both modes.

**Publish.**
`Enqueue` adds `jetstream.WithExpectStream(StreamName)` when `BindExistingStream` is set,
beside `WithMsgID` for an idempotent payload.
The server then refuses a publish whose subject another stream holds.
A managed replayer adds no such header.

**Later check.**
`clusterDepth` returns the stream info it read beside the depth.
`reportDepth` runs on each housekeeping pass of each cluster goroutine
and, after a successful read and for a bound replayer only, calls `checkBoundStream` with `info.Config`.
That runs `validateBoundStreamConfig` again,
and compares its text with `natsBackend.boundViolations` under `boundMu`.
Unchanged: nothing is logged.
Changed to a non-empty text: one Error line,
"replay stream no longer meets the conditions of a bound stream; the worker changes nothing",
with `stream` and `violations`.
Changed to empty: one Info line, "replay stream meets the conditions of a bound stream again", with `stream`.
The state starts empty because the replayer passed the same checks when it was built.

**Client warnings.**
`warnReplayStreamDefaults` in the root package reads `Config()` of a NATS replayer given as the replayer or the mirror replayer,
and warns for one replica and for `DiscardOld`.
For a bound replayer the conditions are the same, read from the copied values,
and the message and the `fix` value name the stream's administrator instead of a Helix option and do not mention file storage.

# Invariants

- The bound path sends exactly one request, the lookup, and never a create, update or delete.
- The six copied settings are written once, at construction, and never refreshed.
- `boundViolations` is read and written only under `boundMu`, and the log line is emitted under it.
- A depth read that fails runs no check and changes no state.

# Failure modes

- Both cluster goroutines read the stream on their own schedules.
  A reply built before an administrator's change can be applied after a reply built after it,
  which logs one spurious Error and Info pair.
- A change of limits, discard policy, replicas or duplicate window passes the checks and is never reported;
  `Config()` keeps the values read at construction.
- A process without a worker never runs the later check.
- A managed process on the same stream rewrites it on its own start;
  a bound process sees that only if the rewrite fails the checks.
- A denied stream-info permission arrives as a deadline: the lookup fails when the 10-second context expires.

# Where to look

- the mode switch and the managed request: `replay/nats.go` → `NewNATSReplayer`
- the lookup, the checks' call and the copy: `replay/nats.go` → `bindNATSStream`
- option refusal: `replay/validation.go` → `validateNATSBindOptions`, `validateNATSReplayerConfigForChecked`
- the checks: `replay/validation.go` → `validateBoundStreamConfig`, `subjectMatches`
- the publish header: `replay/nats.go` → `(*NATSReplayer).Enqueue`
- the later check: `replay/nats.go` → `(*NATSReplayer).clusterDepth`;
  `replay/nats_worker.go` → `(*natsBackend).reportDepth`, `(*natsBackend).checkBoundStream`, `natsBackend`
- the warnings: `wiring.go` → `warnReplayStreamDefaults`
