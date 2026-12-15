# UNRELEASED

# 2.3.0 (December 15th, 2026)

Module path: `go.izuma.io/go-immutable-radix/v2` (IzumaNetworks fork of hashicorp/go-immutable-radix).

BUG FIXES

* `MatchWithWildcards` is segment-aligned on every tree shape (`WildcardSemanticsVersion = 2`):
  * D1: a leaf edge whose prefix only starts with `*` (mid-segment wildcard such as `t.X.*.list`) no longer
    matches; v2.2.0 granted every `t.X.<anything>` when a sibling split the node.
  * D2: `a.*` never matches `a` (or `a.`); v2.2.0 matched while `.*` shared a compressed node with `a`.
  * D3: a `*` edge matches only when the consumed key ends at a `.` and the child prefix is exactly `*`;
    v2.2.0 treated `t.a*` as a byte-prefix glob (`t.axyz` matched).
* New `wildcard_test.go` with the defect shapes and the shared Gravhl conformance vectors
  (`testdata/perm-vectors.json`, pinned by sha256).

IMPROVEMENTS

* Synced with upstream hashicorp/go-immutable-radix `master` (CI and repo admin only; no library code changes):
  actions/checkout 7.0.1, actions/setup-go 7.1.0, actions/upload-artifact 7.0.2; removed the two-step PR
  approval workflow and the unused `.go-version`.
* CI runs on IzumaNetworks self-hosted runners, on push only, in this repository only, with a read-only token.
* Removed the hashicorp CODEOWNERS file.

# 2.0.0 (December 15th, 2022)

* Update API to use generics [[GH-43](https://github.com/hashicorp/go-immutable-radix/pull/43))

# 1.3.0 (September 17th, 2020)

FEATURES

* Add reverse tree traversal [[GH-30](https://github.com/hashicorp/go-immutable-radix/pull/30)]

# 1.2.0 (March 18th, 2020)

FEATURES

* Adds a `Clone` method to `Txn` allowing transactions to be split either into two independently mutable trees. [[GH-26](https://github.com/hashicorp/go-immutable-radix/pull/26)]

# 1.1.0 (May 22nd, 2019)

FEATURES

* Add `SeekLowerBound` to allow for range scans. [[GH-24](https://github.com/hashicorp/go-immutable-radix/pull/24)]

# 1.0.0 (August 30th, 2018)

* go mod adopted
