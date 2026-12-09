# Review Fixes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Repair review findings without replacing verified S3 behavior with assumptions.

**Architecture:** Keep independent documentation, local tools, store internals, and API fixes separable. Use AWS API documentation or checked-in AWS observations for wire behavior; require owner-run sandbox evidence when these do not settle an edge case.

**Tech Stack:** Rust, SQLite, Tokio, Bash, Python, Docker.

**Spec:** [Decision-audited review](../../../REVIEW.md).

## Global Constraints

- Local mock; preserve documented decisions and verified wire behavior.
- No live AWS calls, commits, pushes, or external publication without separate authorization.
- Use offline fixtures and defensive invariant tests, not exploit reproduction. Do not mark observations AWS-verified without a passing AWS run.

## Review Focus

- Existing local volumes reopen without schema or feature regressions after dependency updates.
- Infrastructure failure with a well-formed but partial JUnit report cannot replace a baseline.
- Multipart replacement with unchanged ETag cannot invalidate checked metadata.
- Empty configuration stays unset even when server cwd is unavailable.
- GC grace alone cannot stand in for ownership of pending work.

### Task 1: Local usage docs and generated descriptions

- [x] Correct README, Docker, configuration, S3, bootstrap, sizing, and test docs against verified implementation; preserve defaults and explicit decisions.
- [x] Update deviations only through source TOML and generator; validate links and examples.

### Task 2: Local tooling and dependency maintenance

- [x] Use offline fixture statuses and inventories to pin AWS runner reporting, Ceph baseline promotion, probe skips, benchmark counts/cache labels, and vendored operation drift. Run scripts against fixtures and assert exit or output.
- [x] Keep bundled SQLite; check cached patched dependency versions, upgrade compatible dependencies, test reopen and record fresh audit scope.
- [x] Require journal ACK IDs for version-generating mutations and verify historical ID/ETag; check DB references and SQLite foreign keys.

### Task 3: Storage invariants

- [x] Pin write ownership across active temp, pending install and commit; coordinate bucket-dir sweep with creation; preserve lock across detached write work. Keep intentional reader-pin lifetime.
- [x] Do not remove prepared bucket dirs after uncertain commit. Narrow durability claims for store path provisioning rather than claiming untested power-loss guarantees.
- [x] Bind multipart finalization to observed part identity as well as wire ETag; preserve normal S3 checks.
- [x] Keep iteration bounded where feasible without changing list semantics.

### Task 4: API and health routing

- [x] Pin local health path discovery and virtual-host handling with local tests.
- [x] Carry authorized bucket generation to handlers and enforce public-policy admission under the write transaction; preserve status and validation ordering for existing conformance cases.
- [x] Preserve object keys through XML text normalization; test key and marker round trips against documented XML semantics.
- [x] Leave quoted-star conditional semantics, selector-only POST, and website If-Range unchanged pending owner-run AWS observations. Add probe cases and runbook instructions. Align IAM/STS ISO-8601 basic `Date` with AWS’s published SigV4 rules; verify local signed requests and preserve existing HTTP-date/missing-date controls. Live service validation remains open.

### Verification

- [x] Run targeted red/green tests, then locked offline workspace tests, targeted vendored tests, format, Clippy, shell checks, generator drift, and dependency audit. Report failures, skips, and evidence per finding in REVIEW.md.
