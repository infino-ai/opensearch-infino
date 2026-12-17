# Contributing to Infino for OpenSearch

Thanks for your interest in the plugin. This guide gets you from a fresh
clone to a green pull request.

## Prerequisites

- **Rust**, installed with [rustup](https://www.rust-lang.org/tools/install),
  to build the native bridge in `infino-capi/`. CI builds it with 1.95.0.
- **JDK 21**, for the plugin. Point `JAVA_HOME` at it.
- **Gradle**, in the version the target OpenSearch release's build tools
  want (see the table in the README's
  [Build and test](README.md#build-and-test)): 9.4.1 or later for the
  default release.
- **Docker**, only for the `docker compose` node.

No OpenSearch checkout is needed: the plugin builds against the release
named by `OPENSEARCH_VERSION`, pulled from Maven.

## Build and test

```bash
git clone git@github.com:infino-ai/opensearch-infino.git
cd opensearch-infino
./scripts/build.sh          # the bridge and the plugin zip, for OPENSEARCH_VERSION (default 3.10.1)
cd plugin && gradle check   # precommit, unit tests, and the REST suites on a test cluster with the bridge
```

`./scripts/check-all.sh` runs the same check on every supported release,
and the `coreYamlRestTest*` tasks run OpenSearch's own REST suites; the
README's [Build and test](README.md#build-and-test) section describes both.

## Before you open a pull request

- `gradle check` passes in `plugin/`. CI runs the same check on every pull
  request.
- For a change to how documents are written or searched, the
  `coreYamlRestTest*` tasks report 0 failures, and `core-denylist.txt` drops
  the entries the change fixes. CI does not run these tasks.
- If the change touches the security integration, or anything that differs
  between OpenSearch releases, `./scripts/check-all.sh` passes too.
- New behaviour comes with tests. A query the plugin cannot answer the way
  stock OpenSearch would is refused with an error that names what is
  unsupported, never answered differently; keep it that way, and add a test
  for the refusal.
- If you skip one of OpenSearch's own REST tests, add it to
  `plugin/src/yamlRestTest/core-denylist.txt` with the reason.

## Releases

A maintainer publishes a release in two steps:

1. A pull request that sets the new version in the README's compatibility
   table (the zip URLs under [Install on a cluster](README.md#install-on-a-cluster)
   and the quick start's install command), merged to `main`.
2. A tag on that commit: `vX.Y.Z` (or `vX.Y.Z-rc.N` for a pre-release). The
   tag is the only place the plugin's version is set, and the workflow
   refuses a final tag the README's table does not list. Push the tag from
   git (`git tag v1.1.0 origin/main && git push origin v1.1.0`), not with
   GitHub's "Draft a new release": the workflow creates the release itself,
   once its images have passed.

Before it builds anything, the workflow refuses a tag that:

- names a commit not on `main`;
- names a commit whose CI `check` has not passed on every supported release.
  A CI run on `main` that a later merge cancelled leaves no result: re-run it,
  or tag a later commit;
- names a version already released. A release is never rebuilt, so its images
  always match its zips: tag a new version instead;
- is a final release while `ghcr.io/infino-ai/opensearch-infino` cannot be
  pulled without signing in, which the README's `docker run` needs.

So the first release goes out in two steps. Push `v1.0.0-rc.1` first: it
creates the image package without moving `:latest`. An org admin then makes
the package public (its Package settings, Change visibility), and anyone can
check that `docker pull ghcr.io/infino-ai/opensearch-infino:1.0.0-rc.1-opensearch-3.10.1`
works while signed out. Then push `v1.0.0`.

`.github/workflows/release.yml` then builds the bridge for Linux x86_64 and
aarch64, a zip for every supported OpenSearch release carrying both
(`infino-engine-<version>-os<release>.zip`), and an image of each,
smoke-tests every image, pushes the images to
`ghcr.io/infino-ai/opensearch-infino`, and creates the GitHub release with
the zips. A final release that is the highest version so far also moves the
`:opensearch-<release>` and `:latest` image tags and becomes the release
marked latest. A pre-release moves neither. Running the workflow by hand
(Actions, Run workflow) is a dry run: it builds and smoke-tests everything
and publishes nothing. A pull request that changes the workflow, `docker/`,
`scripts/smoke-image.sh`, `infino-capi/` or `plugin/build.gradle` runs the
same dry run.

To add an OpenSearch release, add it to the matrices in `release.yml` (and
`NEWEST_OPENSEARCH`, if it is the newest) and to the README's compatibility
table.

## Workflow

1. Fork the repository and create a branch off `main`.
2. Make your change with tests.
3. Sign off every commit (see below).
4. Open a pull request against `main`. Each pull request needs a review
   from a maintainer before it merges.

For a larger change, such as a new query type, a new setting or a change to
how documents are stored, open an issue first so the approach can be agreed
before you write it.

## Sign your commits (DCO)

Contributions are accepted under the project's
[Apache-2.0 license](LICENSE), and each commit must carry a
[Developer Certificate of Origin](https://developercertificate.org/)
sign-off: a line certifying that you wrote the change or otherwise have the
right to submit it under that license.

```text
Signed-off-by: Your Name <you@example.com>
```

`git commit -s` adds it, using your `user.name` and `user.email`. To sign off
commits you have already made on a branch, run
`git rebase --signoff main` and force-push the branch.

## Code of conduct

Everyone taking part in the project follows the
[code of conduct](CODE_OF_CONDUCT.md).
