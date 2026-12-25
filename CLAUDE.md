# Chronos (gluesync-scheduler-module)

The coding rules, the review rules, the self-review before a merge request and the quality gates are in [`AGENTS.md`](AGENTS.md). This file keeps the release procedure.

## Releasing

A Chronos release is not finished until its changelog is in the docs. Every release goes through these steps, in order; stop at the first red step.

1. **main is green.** Everything to ship is merged into `main` through MRs whose pipeline passed in full, `build-sonar` (the Sonar quality gate) included.
2. **Alpha.** Push an annotated tag `tag-v0.0.<n>` on that `main` commit (next free number: `git ls-remote --tags origin 'tag-v*'`; other sessions sometimes take one). Its pipeline must pass, Windows images and the catalog job included. The image tag is `0.0.<n>`.
3. **E2E on the alpha.** Launch the portal integration tests that run Chronos (`portal_launch_integration_tests`, `chronosVersion` = the alpha image tag, `version` = the current Core Hub GA, `previousCoreHubVersion` = the GA before it):
   - `mysql8-vertica-chronos-TLS-integration-test`
   - `mssql-cdc-couchbase-collections-integration-test`
   - `windows-trial-stack-integration-test` (Windows image)
   - `pgsqlwal-pgsqlwal-trial-upgrade-integration-test`

   All four pipelines must succeed. These are the kits whose compose uses `GSCHRONOSVERSION`; re-check with `git grep -l GSCHRONOSVERSION` in gluesync-demo-kits when kits change.
4. **Beta.** Tag `beta-v0.1.<n>` on the same commit; its pipeline must pass, `sign-images` included: it is the first run of the signing, which alphas skip. Then run the same four e2e tests with the beta image tag (`0.1.<n>`).
5. **GA.** Tag `release-0.3.<n>` on the same commit; its pipeline must pass. It publishes the images, moves `latest`, signs the images and sets the GA version in the agent catalog. When `sign-images` fails, `latest` already points to images without a signature: what to do is in the [quality gates](AGENTS.md#quality-gates).
6. **Docs changelog** (gluesync-docs-contents, MR to `master`):
   - add the release to `src/gluesync/v2.3/modules/gs-modules/pages/chronos-changelog.adoc`: what changed for the user since the previous GA, one bullet per change, with the support ticket where there is one (compare `git log --first-parent release-<previous>..release-<new>`; a hotfix GA cut from a branch may not contain everything that is on `main`);
   - update the configuration table in `chronos-intro.adoc` when environment variables or their defaults change.

   Merging the docs MR publishes the release notes to the portal.

The local sandbox (`sandbox/`, see its README) is the regression check before cutting tags: rebuild the image first (`node run.mjs build --rebuild`), since an old `chronos-sandbox/chronos:repo` image is otherwise reused.
