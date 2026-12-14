# Upstream 1.5.1 scope decisions

**Status:** accepted

The port syncs the releases between its 1.5.0 baseline and upstream's 1.10.0 one at a time, in
order, each on its own branch and PR and each bumping the port's version, with nothing published
until the campaign ends at 1.10.0 — a re-baseline per upstream release rather than one jump, so
every commit on `main` keeps stating which upstream release it translates, at the cost of eight
intermediate versions no index ever sees. This record is the first sync: the 1.5.1 baseline (tag
`v1.5.1`, commit `dd30101cfc5b0609411dd80b6f93adbc14db14cf`, retrieved 2026-12-14), vendoring
[`docs/upstream/spec-1.5.1.md`](../upstream/spec-1.5.1.md). 1.5.1 leaves the group-commit
document's text unchanged;
[`docs/upstream/group-commit-1.5.1.md`](../upstream/group-commit-1.5.1.md) vendors it under this
baseline's provenance, and the 1.5.0 and earlier vendored baselines stay where they are, as the
audit record of those releases.

The 1.5.1 delta is additive and ports in full: per-conversation compaction settings (spec §2.2,
§7.1, §8.3, §8.7), `Tx.submission(id)` (§3.3), the JSONL read-only open (§11.3), the batched
SQLite `commit()` shape (§11.2), the `tool_search` `$ref` fix, and the task-wait race fix. No new
exclusion: the one codemode fix the release carries stays out under ADR 0002's boundary, and the
SQLite schema version does not move.

## Consequences

- `PARITY.md` names this baseline and links both vendored documents. The rows whose sections 1.5.1
  rewrote are `planned` until the ticket that ports them lands; §9.1's only text change is a Chord
  import path the port's internal Chord boundary keeps off the surface, so its row keeps `tested`
  and names this record's baseline declaration instead.
- A sync moves the version; publishing is not part of it. The campaign's intermediate versions
  stay on `main`, and the 1.10.0 release, when the campaign ends, follows `docs/release.md` as one
  deliberate act.
- [ADR 0001](./0001-parity-baseline-and-boundary.md) keeps its boundary, its public-surface rule
  and its naming conventions; this record supersedes it in part only where 0001 pinned the
  baseline, as [ADR 0003](./0003-upstream-1-5-0-scope.md) did before it.