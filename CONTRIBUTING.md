# Contributing

[AGENTS.md](AGENTS.md) holds the working rules
for people and coding agents alike.

## Verification

Each meaningful boundary uses a synthetic fixture plus a real acceptance exercise
where a device, provider or external effect is involved. The public CI never uses
private accounts. Deterministic checks cannot establish conversational discretion,
real model latency, phone delivery, sign-in or reviewer judgment.

A model check proves retrieval, not luck. Put a random marker where only the tool
path can reach it, grade the tool evidence as well as the answer, and fail a
correct answer that skipped retrieval. Privacy checks plant a private marker and
fail if it appears in the reply. Each check prints grades, counts, timing and the
requested model settings, never prompts, answers or markers. A failed run is kept
next to any later passing run, and a check is not retried blindly. A preflight
first proves the harness can reach the broker from inside its sandbox, so a
permission fault is not scored as a model failure.

Judgment cases cover both directions: a closing "thanks" after a delivered result
may end in a reaction or silence; "thanks, also move it to Friday" is new work;
distress or a complaint after a failure gets a real answer; an explicit request
for silence gets none; empty output is a failure, not silence.

Production dependencies are part of the change. A pinned harness version, a model
name and an account's access move independently of the source. Before a release
is called ready, a canary runs through the installed build with the real login
and the configured models, without reading live conversations or sending.

## Choosing checks

Choose evidence that addresses the risk. Useful local checks include
`cargo test --offline`, `git diff --check` and `python3 scripts/audit.py`.
Format changed Rust with `rustfmt --edition 2021`. A focused test can be enough
for a local change. A change to delivery, permissions or recovery may need a
replay or a separate review. Record user-visible changes in CHANGELOG.md.

When reviewing, consider whether the model still has the context it needs,
whether the host has taken over a judgment call, and whether the new code
replaces an existing path. Check what happens after a partial failure.

## Release discipline

A build proves nothing about the installed service. Get owner approval for
installation and changes to protected policy. Keep private replays outside the
checkout. Verify the affected surface and distinguish a simulated result from
an observed delivery. Keep a rollback path.

One owner runs each service. A service manager and a restart script that both
start the same process race, and the superseded build may keep running. On macOS
the holder of OS permissions (calendar, messages, automation) is a stable signed
identity; rebuilt ad hoc binaries lose grants, and a background service does not
inherit grants given to a terminal. Without a signing identity, `oppa-launch` is
meant to be that holder: launchd starts it, releases never rebuild it, and it
runs `oppa` as a child. A service that reads configuration only at
start says so and is restarted on change. A stopped service cannot report its own
outage, so total failure needs a separate notifier or an operator watch.
