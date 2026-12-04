---
kind: analysis
uid: 01a2288d-fbee-71be-bdb7-4d9a18563a9b
title: Indexed runner environment overrides
summary: Koanf maps indexed runner environment variables into a map that replaces the configured runner slice, losing order and values. Investigate and support indexed overrides without changing the configured pipeline shape.
context: The user selected the unresolved indexed runner environment override as the next configuration fix and authorized proceeding on 2026-11-29.
objective: indexed-runner-env-overrides
categories:
  - bug
status: active
created: 2026-11-29T18:25:23Z
updated: 2026-11-29T18:55:00Z
project: events-bridge
links:
  - analysis/20261127-153401-configuration-test-fixture-correction.md

sources:
  - analysis/20261127-153401-configuration-test-fixture-correction.md
plans_ids:
  - 01a2288f-c8b7-72a3-bb6a-303f4a2c2973
---
## Prior art
- The [configuration fixture analysis](20261127-153401-configuration-test-fixture-correction.md) recorded that `EB_RUNNERS__1__OPTIONS__SUBJECT` decoded a two-runner YAML fixture as one zero-valued runner and explicitly deferred loader changes.
- The [fixture repair plan](../plan/20261127-154050-repair-configuration-fixtures-and-require-the-current-contract.md) repaired only tests and preserved the loader as-is; it does not cover this behavior change.

## Problem statement
An indexed runner environment override can replace the configured ordered runner slice with a map. A two-runner pipeline may then lose its configured entries or decode into an invalid runner, so an operator cannot safely override one runner field through the existing `EB_` environment mechanism.

## Current state
- `Config.Runners` is an ordered `[]connectors.RunnerConfig`; each runner carries `Type`, `Routines`, `Options`, `IfExpr`, and `FilterExpr`.
- Both file and inline configuration loading call `loadEnv` after parsing the base configuration.
- `loadEnv` uses Koanf's environment provider, lowercases environment keys, and maps double underscores to dotted paths. The provider represents an indexed path such as `runners.1.options.subject` as nested maps.
- Koanf v2.4.1's default load merge recursively merges maps but overwrites static values such as slices. Its environment provider returns nested maps, and `WithMergeFunc` is available for custom merge behavior.
- The earlier two-runner test experiment with `EB_RUNNERS__1__OPTIONS__SUBJECT` produced one zero-valued runner. The existing source override test verifies the runner list only without a runner-indexed environment override.

## Constraints
- Preserve the ordered runner list and all unmentioned fields when applying an indexed environment override.
- Preserve the existing environment precedence and key normalization for all non-runner variables.
- Add no dependency and keep the fix inside the existing configuration loader boundary.

## Assumptions & Unknowns
- Runner indices are zero-based, matching the Go slice and the concrete `__1__` example, which targets the second configured runner.
- Environment overrides patch existing runner entries; they do not create or append runners. An index outside the configured slice is invalid and should fail with an explicit error rather than create a zero-valued entry.
- Unknown runner fields remain handled as they are today; strict unknown-key validation is outside this fix.

## Non-goals
- Add legacy `runner` or `target` configuration aliases.
- Change configuration validation policy, source overrides, other slice types, or connector-specific option schemas.
- Add support for creating or reordering runners through environment variables.

## Investigation
- Traced `loadConfigFile` and `loadConfigContent` → both parse the base config and call the shared `loadEnv` helper.
- Read the installed Koanf v2.4.1 API docs with `mise exec -- go doc` → the environment provider returns nested maps and the default merge overwrites slices; the existing dependency exposes a custom merge hook.
- Re-read the earlier indexed-override experiment and completed fixture plan → the defect is a loader behavior explicitly excluded from the test-only change, not a remaining fixture defect.
- Searched current configuration usage → no other code path consumes `loadEnv` directly; both public loader paths share the affected helper.

## Design decisions
- Continue using Koanf's environment provider and existing normalization. Handle indexed `runners` paths separately from the ordinary environment merge, then overlay the resulting patch onto the existing runner entry. This avoids changing merge semantics for unrelated configuration keys and adds no dependency.
- Reject malformed or out-of-range runner indexes with an error that identifies the offending index and configured runner count.

## Objectives
- [ ] O1 Apply indexed environment overrides to an existing runner without changing runner order, count, or unmentioned values. <!-- c1 -->
- [ ] O2 Reject invalid runner indexes, cover both file and inline loading, and document the supported zero-based syntax. <!-- c2 -->

## Plans
1. `support-indexed-runner-environment-overrides` — Apply indexed environment values to existing runner entries, preserve the runner slice, and validate both loader paths; covers O1 and O2.

## Evidence / sources
- [Configuration loader](../../src/config/config.go)
- [Configuration model](../../src/config/models.go)
- [Runner config model](../../src/connectors/runner.go)
- [Configuration tests](../../src/config/config_test.go)
- [Configuration documentation](../../README.md)
- Koanf v2.4.1 APIs, inspected locally with `mise exec -- go doc github.com/knadh/koanf/v2.Koanf.Load` and `mise exec -- go doc github.com/knadh/koanf/providers/env.Provider`.
- [Earlier configuration fixture analysis](20261127-153401-configuration-test-fixture-correction.md)
- [Completed fixture repair plan](../plan/20261127-154050-repair-configuration-fixtures-and-require-the-current-contract.md)

## Risks and unknowns
- `Options` is intentionally connector-specific and weakly typed. The override must merge nested maps while leaving final type conversion to the existing Koanf unmarshal path.
- This fix does not imply indexed environment overrides for every slice elsewhere in the configuration; that remains outside the verified scope.
