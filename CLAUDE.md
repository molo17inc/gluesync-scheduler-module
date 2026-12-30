# Chronos (gluesync-scheduler-module)

The coding rules, the review rules, the self-review before a merge request and the quality gates are in [`AGENTS.md`](AGENTS.md). This file keeps the release procedure.

## Releasing

A Chronos release is not finished until its changelog is in the docs. Every release goes through these steps, in order; stop at the first red step.

1. **main is green.** Everything to ship is merged into `main` through MRs whose pipeline passed in full, `build-sonar` (the Sonar quality gate) included.
2. **Alpha.** Push an annotated tag `tag-v0.0.<n>` on that `main` commit (next free number: `git ls-remote --tags origin 'tag-v*'`; other sessions sometimes take one). Its pipeline must pass, Windows images and the catalog job included. The image tag is `0.0.<n>`.
3. **E2E on the alpha.** Launch the portal integration tests that run Chronos (`portal_launch_integration_tests`, `chronosVersion` = the alpha image tag, `version` = the current Core Hub GA, `previousCoreHubVersion` = the GA before it):
   - `mysql8-vertica-chronos-TLS-integration-test`
   - `windows-trial-stack-integration-test` (Windows image)
   - `pgsqlwal-pgsqlwal-trial-upgrade-integration-test`

   All three pipelines must succeed. These are kits whose compose uses `GSCHRONOSVERSION`; re-check with `git grep -l GSCHRONOSVERSION` in gluesync-demo-kits when kits change.

   `mssql-cdc-couchbase-collections-integration-test` uses it too and is left out on purpose: its only Chronos check is a scheduled snapshot, which the MySQL kit also has, and it often fails on Core Hub 2.3.3.5 for a Core Hub bug (check F13, an index left on a Couchbase bucket).

   The upgrade kit starts from the newest GA in the portal's Versions table, so every GA listed there must have its image on Docker Hub. `0.3.10` does not: it was announced but never tagged. Before this step, first remove its entry from `chronos-changelog.adoc` on docs `master`, then its row from the table: while the entry is there, the docs sync sends the row again. Do not renumber either to a GA that is not out yet.
4. **Beta.** Tag `beta-v0.1.<n>` on the same commit; its pipeline must pass, `sign-images` included: it is the first run of the signing, which alphas skip. Then run the same three e2e tests with the beta image tag (`0.1.<n>`).
5. **GA.** Tag `release-<year>.<major>.<patch>` on the same commit ([GA version numbers](#ga-version-numbers)); its pipeline must pass. It publishes the images, moves `latest`, signs the images and sets the GA version in the agent catalog. When `sign-images` fails, `latest` already points to images without a signature: what to do is in the [quality gates](AGENTS.md#quality-gates).
6. **Docs changelog** (gluesync-docs-contents, MR to `master`):
   - add the release to `src/gluesync/v2.3/modules/gs-modules/pages/chronos-changelog.adoc`: what changed for the user since the previous GA, one bullet per change, with the support ticket where there is one (compare `git log --first-parent release-<previous>..release-<new>`; a hotfix GA cut from a branch may not contain everything that is on `main`);
   - in the first GA numbered by year, say that Chronos versions are now `<year>.<major>.<patch>` and that it comes after `0.3.9`, and include what the removed `0.3.10` entry said (the images are signed with cosign);
   - update the configuration table in `chronos-intro.adoc` when environment variables or their defaults change.

   Merging the docs MR publishes the release notes to the portal.

The local sandbox (`sandbox/`, see its README) is the regression check before cutting tags: rebuild the image first (`node run.mjs build --rebuild`), since an old `chronos-sandbox/chronos:repo` image is otherwise reused.

### GA version numbers

A GA is numbered `<year>.<major>.<patch>`, as Oneglue releases are. Alpha (`0.0.<n>`) and beta (`0.1.<n>`) numbers do not change.

- `<year>` is the calendar year of the tag (its UTC date), not of the work.
- `<major>` starts at `1`. It goes up only for a release with a breaking change, and `<patch>` then restarts at `0`. A new year keeps it.
- `<patch>` is the patch of the last GA plus one. The first GA of a new year restarts it at `0`: `2027.1.0` after `2026.1.<n>`.

The last GA of the old numbering is `0.3.9`, so the first one of this numbering is `2026.1.10`, or `2027.1.0` when it is tagged in 2027. Once a GA of this numbering is out, no `0.x` GA is released any more, a hotfix included: Conductor compares the numbers and would take it for a downgrade. The tag has no `v` and no leading zeros. `tests/test_release_tags.py` checks that the pipeline reads the version from these tags.
