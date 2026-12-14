# Upstream 1.5.2 scope decisions

**Status:** accepted

The port's baseline moves to `v1.5.2` (tag `v1.5.2`, commit `b4afdddf44e059c67ccf5097e5317d913521b470`, retrieved 2026-12-14) as the campaign's second sync, vendoring [`docs/upstream/spec-1.5.2.md`](../upstream/spec-1.5.2.md). The release adds no code to the package: its only content is the `docs/suspendable/` design documents — the design behind the signals, parked tools, gates, and hook tasks that 1.6.0 ships. Those documents are not vendored: they carry a draft status, the specification never cites them, and the port's vendoring rule names the specification and the group-commit document, whose text 1.5.2 leaves unchanged — both are vendored under this baseline's provenance anyway, as the reference's updating rule and the baseline contract require. When the campaign reaches 1.6.0, this record is the citation for the signals sections' design provenance: `docs/suspendable/spec.md` at tag `v1.5.2`, commit `b4afdddf44e059c67ccf5097e5317d913521b470`.

No scope decision else: the delta is empty, no row of `PARITY.md` moves, and no exclusion changes.

## Consequences

- The version ladder on `main` stays unbroken: every upstream release between the baselines has a matching commit, as [ADR 0004](./0004-upstream-1-5-1-scope.md) records the campaign for.
- [ADR 0001](./0001-parity-baseline-and-boundary.md) keeps its boundary, its public-surface rule, and its naming conventions; this record supersedes it in part only where 0001 pinned the baseline.