---
kind: analysis
uid: 01a21d6d-71f5-72f1-9749-2302c8c44e28
title: Configuration test fixture correction
summary: Investigate the configuration test that uses obsolete singular runner/target fields and may pass without asserting runner environment overrides.
context: The user selected the configuration-test correction as the first non-benchmark activity, confirmed current source+runners configuration only, and requested a detailed analysis before implementation.
objective: config-test-fixture-correction
categories:
  - improvement
status: active
created: 2026-11-27T14:34:01Z
updated: 2026-11-27T15:06:26Z
project: events-bridge
links:
  - analysis/20261127-065315-event-service-utility-and-architecture
  - analysis/20261127-065214-generalized-event-service-review

sources:
  - analysis/20261127-065315-event-service-utility-and-architecture.md
plans_ids:
  - 01a21d73-b0b1-7251-ae4a-424e9968d9a7
---
## Problem statement

Several tests in `src/config/config_test.go` still use singular `runner` and `target` fields, while the current configuration model exposes `source` and `runners`. Conditional runner assertions allow the tests to pass without checking that the intended runner configuration or environment override was decoded. This analysis covers correcting the fixtures and assertions only; it proposes no runtime configuration change.

## Current state

- `config.Config` contains a required `Source` and an optional ordered `Runners` slice. There is no separate `Target` field or singular `Runner` field.
- The README documents `source` plus a `runners` list; a destination is represented by the final runner.
- File and inline configuration are loaded into Koanf, environment values are merged, and the result is unmarshalled into `Config` and validated. Environment keys map double underscores to nested paths, and indexed keys support runner slices.
- `TestLoadConfigFileYAMLWithEnvOverrides` builds a source, a singular CLI `runner`, and a singular NATS `target`. It sets `EB_TARGET__OPTIONS__SUBJECT`, but checks `cfg.Runners` only inside `if len(cfg.Runners) > 0`; that guard can skip the intended runner assertion. The comment that a target was replaced by runners does not match the fixture.
- `TestLoadConfigContentYAMLAndJSONAutoDetectAndExplicit` has the same legacy YAML shape and a conditional runner assertion. Its JSON fixture already uses `runners`, but its assertion is also conditional.
- `TestLoadConfigFileValidationError` and `TestLoadConfigContentValidationError` include irrelevant `target` entries while testing a missing `Source.Type`.
- `TestLoadConfigUsesEnvAndCLIPrecedence` embeds legacy `runner`/`target` JSON in both environment and CLI content. `TestLoadConfigUsesConfigFileFromEnv` also includes an irrelevant `target` entry.
- The `targetKeyLine` helper is used across these fixtures; `targetTypeNatsLine` is also used to describe a source type, so the helper name is misleading. A targeted scan found no top-level singular `runner` or `target` keys in `testers/config` examples.

## Assumptions & Unknowns

- The user chose to test the current `source` + `runners` format only. Legacy alias support is not part of this activity.
- External deployments may still use old keys, but no repository documentation or current model promises that compatibility. This activity must not infer or add it.
- The loader does not visibly configure strict unknown-key rejection. Changing how unknown keys are handled would be a separate behavior decision.

## Non-goals

- Add or preserve `runner`/`target` aliases.
- Change the configuration loader, reject unknown keys, or change the runtime pipeline.
- Add performance optimizations or benchmark-based thresholds.

## Investigation
- Read `Config`, the file/content loaders, environment-key normalization, and the README configuration example; they agree on `source` plus ordered `runners`.
- Audited runner/target references in `config_test.go`; the stale shapes occur in the YAML environment-override case, YAML content case, validation fixtures, CLI precedence JSON, and file-from-environment fixture.
- Confirmed the YAML content case and JSON content case both guarded runner assertions on slice length, allowing them to pass without proving the runner contract.
- Checked sample configurations for the legacy top-level keys; no such current example was found.
- An indexed override `EB_RUNNERS__1__OPTIONS__SUBJECT` was tried against a two-runner YAML fixture. The test received one zero-valued runner instead of two; the inline YAML/JSON current-schema fixture without that override passed. The source environment override remains functional.
- The environment provider maps delimited keys into nested maps; the test demonstrates that this does not preserve the current `runners` slice during indexed environment merging. Supporting this needs a separate loader behavior change, outside the test-only scope.
## Behaviour decisions
- **Configuration shape:** Test only the documented `source` + `runners` model; do not add legacy aliases. Decider: user, 2026-11-27.
- **Runner environment override:** Keep this test-only activity focused on the source environment override and exact runner-list decoding. The attempted indexed runner override produced a single zero-valued runner; supporting indexed runner environment overrides requires a separate analysis and loader change, outside this scope.
## Options considered

### Option A: Repair fixtures and require the current contract

- **Description:** Convert legacy YAML/JSON fixtures to the current schema, remove irrelevant target fragments from validation/source-only tests, and replace skippable runner checks with exact length/type/value assertions.
- **Pros:** Makes tests fail when the current runner list or environment override is broken; keeps production semantics unchanged; needs no benchmark.
- **Cons:** Does not provide compatibility for external configurations using old keys.
- **Effort/risk:** Low; changes are confined to config tests and their local helper names.
- **Outcome:** **Accepted** (user selected current-only format, 2026-11-27).

### Option B: Add legacy configuration aliases

- **Description:** Continue interpreting singular `runner` and `target` fields and test that compatibility.
- **Pros:** Could support external configurations that still use the old shape.
- **Cons:** Adds behavior and migration obligations not supported by the current model or documented examples.
- **Effort/risk:** Medium; requires a compatibility contract and loader changes, beyond this test correction.
- **Outcome:** **Rejected for this activity** (out of scope under the user-selected current-only format).

## Evidence / sources

- [Configuration model](../../src/config/models.go#L15-L18)
- [Config tests and fixtures](../../src/config/config_test.go#L95-L136)
- [File/content decoding and validation](../../src/config/config.go#L144-L184)
- [Environment-key normalization](../../src/config/config.go#L230-L245)
- [Documented YAML structure](../../README.md#L254-L286)
- [Related utility and architecture analysis](20261127-065315-event-service-utility-and-architecture.md)
- [Umbrella service review](20261127-065214-generalized-event-service-review.md)

## Risks and unknowns
- Unknown external legacy configs are not represented by repository samples. If compatibility is later required, collect a real deployed configuration and open a separate analysis rather than silently broadening this test-only change.
- The loader does not visibly configure strict unknown-key rejection. Changing how unknown keys are handled would be a separate behavior decision.
- YAML/JSON loader tests should assert only configuration decoding and override behavior; they should not pretend to validate connector construction or delivery semantics.
- Indexed runner environment overrides do not preserve the current runner slice in the attempted test. Supporting them needs a separate loader analysis and behavior change; this plan does not make an environment compatibility claim.
- No benchmark is needed: the acceptance signal is deterministic decoding and non-skippable assertions, not throughput or latency.
## Plans
1. `context/plan/20261127-154050-repair-configuration-fixtures-and-require-the-current-contract.md` — Repair stale fixtures and require exact assertions for the current `source` + `runners` contract; covers `config-test-fixture-correction`.
