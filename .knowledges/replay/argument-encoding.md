---
type: Mechanic
title: Replay argument encoding
description: The order in which the replay encoder tries each argument, which steps can run caller code, where a panic raised by that code is caught, and how many batch statements a message may carry.
tags: [replay, encoding, msgp, admission, nil-pointer]
status: draft
generated: {by: "claude/opus-5.5", at: 2026-12-11T00:00:00Z}
sources:
  - {resource: replay/nats.go, digest: sha256:2021416b81f1b9be, revision: 2075478}
  - {resource: replay/validation.go, digest: sha256:daa1029e1cdce1f1, revision: 2075478}
  - {resource: replay/nats_message.go, digest: sha256:a9312062783e2571, revision: 9416532}
  - {resource: replay/memory.go, digest: sha256:f812af869ea0cfe9, revision: 9416532}
---

# What it does

Answers: what does the replay encoder do with an argument, in which order,
and what happens when an argument's own methods misbehave.
`docs/replay-system.md` ("Know Which Argument Types Replay Carries") lists what each Go type replays as;
it does not say in which order the encoder tries them, which steps call the caller's code,
or that a nil pointer behind a non-nil pointer never meets Helix's own nil check.

# How it works

Both replayers run the same encoder at admission:
the memory replayer as a dry run through `validatePayload`, whose result it discards,
and the NATS replayer through `newNATSReplayMessage`, which keeps the bytes and derives the message id from them.
Neither runs it anywhere else, so the encoder only ever runs while a write is being admitted,
which can be on the caller's goroutine, on a strategy's background-leg goroutine or on a mirror worker.

`encodeArgs` writes an array header and calls `appendArg` per argument.
`appendArg` tries, in order:

1. A type switch: the common scalars and `time.Time` go to `msgp.AppendIntf`;
   `*time.Time` is nil or `msgp.AppendTime` of the value it points to;
   `*big.Int`, `*inf.Dec`, `net.IP` and `[]byte` have their own cases, each with its own nil arm.
2. A nil-pointer check by reflection: any other nil pointer is written as nil, before any method of its type can be called.
3. `tryConvertToUUID`: its type switch takes `[16]byte`, `UUID` and pointers to them,
   then any `encoding.BinaryMarshaler` whose `MarshalBinary` returns 16 bytes,
   then, by reflection, a named 16-byte array or a pointer to one, which it dereferences.
   The `MarshalBinary` call is the first call into caller code.
4. `durationFromValue`, then `appendCollection`,
   which recurses into `appendArg` for every element of a slice, array or string-keyed map,
   so a nil pointer element also meets step 2.
5. `msgp.AppendIntf` as the fallback,
   which dispatches to `MarshalMsg` and to msgp extension methods before its own nil-pointer case,
   and walks a pointer, including a pointer to a slice or map, itself.

A deferred recover in `encodeArgs` turns any panic raised under it
into `types.ErrUnsupportedReplayArg` with a nil result.
The message names the argument's index, its `%T` and the panic value's `%T`; it formats nothing with `%v`.

The number of statements in a batch is bounded at both ends.
At admission `validateBatchStatementCount` refuses a batch of more than `maxReplayBatchStatements` (65535, the drivers' batch limit)
with `types.ErrReplayBatchTooLarge`, before any argument is encoded;
both `validatePayload` and `NATSReplayer.Enqueue` call it, and it counts only when `IsBatch` is set.
At decode the file-level `//msgp:limit arrays:65535` directive in `replay/nats_message.go` makes the generated
`UnmarshalMsg` and `DecodeMsg` return the bare `msgp.ErrLimitExceeded` before they size the statement slice,
which the fetch loop hands to `handleCorrupt` like any other decode error.

# Invariants

- Step 2 sits before every step that can call a method on the argument:
  before `tryConvertToUUID` and before `msgp.AppendIntf`.
- `appendArg` adds no general pointer dereference of its own and keeps the dispatch order of steps 3 to 5:
  a non-nil pointer other than `*time.Time` reaches them unchanged,
  and only the dereferences those steps already made, such as the 16-byte array one in `tryConvertToUUID`, apply to it.
- The loop in `encodeArgs` assigns the index the recover reads;
  a loop variable declared inside the loop would make the error name argument 0.
- The recover returns a nil result, so bytes appended before the panic never reach a queue or a publish.
- The decode limit is the file's default for every slice and `[]byte` field the generator decodes directly,
  so a field of that kind added to `replay/nats_message.go` inherits it; a `msgp.Raw` field and a statement's map header are not capped,
  and the generated encoders carry no check.

# Failure modes

- A nil pointer behind a non-nil pointer (`**T`, `*[]any`) is walked by msgp,
  which calls the type's msgp methods before its nil check;
  a type whose method panics on nil ends as `ErrUnsupportedReplayArg` through the recover, not as nil.
- The recover also catches a bug in Helix's encoder or in msgp and labels it an unsupported argument;
  only the panic value's type shows which it was.
- A fatal runtime error is not a panic: a collection that contains itself overflows the stack in step 4,
  and a map mutated while it is encoded aborts the process.
- Nothing recovers on the background goroutines themselves:
  a panic from a caller's `Replayer`, drop handler or mirror error handler still ends the process there.

- The decode limit protects only a worker built with it; an older worker still allocates whatever count a message declares.
- A misspelt limit directive generates a decoder without the check and prints nothing unless msgp runs with `-v`.

# Where to look

- per-argument dispatch: `replay/nats.go` → `appendArg`
- recover and error text: `replay/nats.go` → `encodeArgs`
- 16-byte marshaler check: `replay/nats.go` → `tryConvertToUUID`
- collection recursion: `replay/nats.go` → `appendCollection`
- NATS admission: `replay/nats.go` → `newNATSReplayMessage`
- memory admission dry run: `replay/validation.go` → `validatePayload`
- memory admission: `replay/memory.go` → `Enqueue`
- statement count at admission: `replay/validation.go` → `validateBatchStatementCount`
- statement count at decode: `replay/nats_message.go` → `natsReplayMessage`
