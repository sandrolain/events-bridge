---
kind: analysis
uid: 01a228ae-2587-736c-9d77-aee082ce4c1a
title: SDT support for daily change logs
summary: Evaluates whether the daily context/changes/YYYY-MM-DD.md convention has a supported SDT workflow or warrants a first-class document type.
context: The indexed runner override work could not update its required dated change-log file through supported SDT commands; determine whether an existing document type suffices or SDT should support this shape.
objective: sdt-daily-change-log-support
categories:
  - research
status: active
created: 2026-11-29T19:00:31Z
updated: 2026-11-29T19:03:42Z
project: events-bridge
links:
  - analysis/20261129-192523-indexed-runner-environment-overrides.md
  - plan/20261129-192721-support-indexed-runner-environment-overrides.md

sources:
  - analysis/20261129-192523-indexed-runner-environment-overrides.md
  - plan/20261129-192721-support-indexed-runner-environment-overrides.md
---

## Problem statement
The project workflow requires Markdown changes to be recorded in `context/changes/YYYY-MM-DD.md` as a short dated entry. The indexed runner override work could not add its entry through SDT: the path is not a recognized context type, while the generic editor refuses writes anywhere in the context corpus. Determine whether an existing SDT document type is an acceptable alternative or whether first-class support for this daily-file shape is useful.

## Current state
- `context/changes/2026-11-29.md` is a plain Markdown daily log with no typed frontmatter; its existing content is a single dated bullet.
- The installed `sdt context new` schema lists `worklog`, `notes`, `research`, and other types, but no `changes` type. `sdt context template --type changes` returns `unknown type "changes"`.
- The `worklog` type is supported and documented at `context/worklog/<YYYYMMDD-HHMMSS>-<slug>.md`; it is append-only and records one entry per completed change, with plan/task references and structured closeout fields.
- `sdt context edit` cannot resolve a `context/changes/...` path, including when `--type worklog` is supplied. The generic `sdt edit` rejects corpus paths and directs callers to the typed context editor.
- The installed CLI reports version `dev`, commit `none`, and date `unknown`; conclusions below apply to this installed binary, not every possible SDT release.

## Constraints
- Context corpus writes must use SDT's supported document operations; do not use the generic editor or direct host writes as a workaround.
- The current project convention specifies the daily `context/changes/YYYY-MM-DD.md` path. Replacing that convention or changing SDT is a separate user decision.
- This is information-only research; it does not authorize an SDT code change or a project workflow migration.

## Assumptions & Unknowns
- High confidence: the installed SDT binary does not recognize `changes` as a document type, based on its creation/template schemas and the direct template/edit errors.
- High confidence: `worklog` is the closest supported type, based on its current instruction file and the type schema.
- Unknown: whether upstream SDT has an unreleased or newer implementation of a `changes` type; the local binary has no commit or build date to identify its source revision.
- Unknown: whether the daily file is a strict cross-project requirement or a local convenience. This determines whether integration is worth its maintenance cost.

## Non-goals
- Do not modify the existing change log or move its entries.
- Do not change project instructions or implement SDT support in this repository.
- Do not claim that every SDT release lacks `changes`; the evidence is scoped to the installed CLI.

## Prior art
- [Indexed runner override plan](../plan/20261129-192721-support-indexed-runner-environment-overrides.md) — records the concrete write failure that triggered this investigation.
- [Worklog instructions](../instructions/worklog.md) — defines the supported per-change history format and its append-only contract.
- [SDT command reference](../instructions/reference.md) — documents typed context writes and the corpus boundary.
- [Runner override analysis](20261129-192523-indexed-runner-environment-overrides.md) — records the implementation whose dated entry could not be added.

## Investigation
- `sdt schema --command 'context new'` → supported type list includes `worklog` but not `changes`.
- `sdt schema --command 'context template'` and `sdt context template --type changes` → no `changes` template; the command returns an unknown-type error.
- `sdt context edit context/changes/2026-11-29.md --type worklog --append --dry-run` → path resolution reports an unknown context type; `--type worklog` does not reinterpret the daily path.
- `sdt edit --file context/analysis/20261129-192523-indexed-runner-environment-overrides.md --old zero-valuued --new zero-valued --dry-run` → generic editing refuses corpus documents and directs to `sdt context edit`.
- `sdt read -p context/instructions/worklog.md` → confirms worklogs are timestamped, append-only, and one entry per completed change; this is not the same data shape as one daily file.
- `sdt context search 'daily changelog changes document type SDT'` → no document dedicated to the changes type surfaced in the returned corpus results; this is scoped search evidence, not proof about external SDT releases.

## Options considered
### Option A: Use supported worklog entries

Description: Record each completed change as a typed `context/worklog/<timestamp>-<slug>.md` document through SDT.

Pros:
- Uses an existing, documented SDT type and supported creation workflow.
- Keeps change history structured and linked to plans and tasks.
- Requires no SDT dependency or code change.

Cons:
- Does not preserve the required daily filename or one-file-per-day aggregation.
- Would require an explicit change to the project's current workflow instruction and a decision about existing daily entries.

Effort/risk: Low tool cost; workflow migration and instruction changes need user approval.

**Outcome:** proposed — use only if the daily-file convention may be replaced. Question: is the supported per-change worklog format acceptable for this project?

### Option B: Add first-class daily-change support to SDT

Description: Add a `changes` document type or an equivalent typed daily-log operation that supports the existing date-bucket path through SDT.

Pros:
- Preserves the project's current path and daily-entry contract.
- Gives the corpus a supported, auditable write path instead of a generic-editor exception.

Cons:
- Requires changes in the SDT-owning project, with creation, path resolution, editing, validation, indexing, documentation, and tests considered together.
- The SDT source and upstream revision are not available in this repository, so implementation scope and cost are unverified.
- A dedicated type may not justify maintenance if only this repository needs the format.

Effort/risk: At least a separate cross-project feature; exact cost unknown until the SDT source and target release are identified.

**Outcome:** proposed — prefer this if preserving the daily-file contract is mandatory or the format is reused across projects. Question: should a separate SDT implementation analysis/plan be opened for this type?

## Recommendation
The installed SDT supports `worklog` as a related but non-equivalent history format; it does not support the current daily `changes` file through its typed corpus interface. If the daily path remains mandatory, first-class SDT support is the only SDT-compliant option evidenced here, and should be handled in the SDT project rather than folded into the runner fix. If the project can change its convention, worklogs are the simpler supported alternative. Do not start either implementation until the user chooses which contract to preserve.

## Evidence / sources
- Local command schemas: `sdt schema --command 'context new'` and `sdt schema --command 'context template'`.
- Direct command results: `sdt context template --type changes`; attempted typed edit of `context/changes/2026-11-29.md`; generic `sdt edit` refusal for a corpus document.
- [Worklog type contract](../instructions/worklog.md), [SDT command reference](../instructions/reference.md), and the [triggering plan](../plan/20261129-192721-support-indexed-runner-environment-overrides.md).
- The analysis was checked against the locally installed SDT binary (`dev`, commit `none`, date `unknown`) on 2026-11-29; upstream source/release status was not inspected.

## Risks and unknowns
- If another SDT release already supports this type, the integration conclusion must be rechecked against that release before planning work.
- If the project requires both daily summaries and per-change closeouts, the formats may be complementary rather than mutually exclusive; no such dual requirement is established by the current evidence.

