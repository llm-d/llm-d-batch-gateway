# Managing Releases

This guide describes how to create a new release of Batch Gateway and manage releases.

## Overview

- **Release entry point** (`.github/workflows/ci-release.yaml`): A version tag starts publishing, while a manual invocation starts a read-only rehearsal. The standard filename lets the central llm-d dispatcher call the same entry point in every participating repository. Both paths call `.github/workflows/reusable-release.yml`, so they run the same build graph. A published tag **only proceeds if it points at a commit on `main` or on a `release-vX.Y.Z` branch** (reachable from `origin/main` or from such a branch on `origin`).
  1. **Build binaries** (parallel with images): Linux amd64 and arm64, packaged as **`.tar.gz`** with **`SHA256SUMS`**.
  2. **Build and push Docker images** (parallel with binaries): all three images tagged with the version (e.g. `v0.4.0`), pushed to GHCR.
  3. **Publish Helm chart**: pins image tags in `values.yaml` to the release version, packages the chart, publishes it to `oci://ghcr.io/llm-d/charts/batch-gateway`, appends chart digest to `SHA256SUMS`.
  4. **Create GitHub Release**: generated release notes, all `.tar.gz` and `.tgz` assets, `SHA256SUMS`.
  Docker images are guaranteed to exist before the Helm chart is published.
  Release-candidate tags (e.g. `v0.3.0-rc.1`) are marked **Pre-release**; final tags (e.g. `v0.3.0`) are marked **Latest**.
- **Release rehearsal**: Accepts the version, exact source SHA, and immutable llm-d release-plan SHA-256. It uses the same binary, image, and chart build jobs as publishing, but the caller grants only read permission and disables registry login, cache export, pushes, and GitHub Release creation. It uploads the complete bundle and machine-readable evidence. Manual publishing is rejected.
- **CI Build workflow** (`.github/workflows/ci-build.yaml`): Builds and pushes container images on every merge to `main`. Images are tagged `latest` and with the commit SHA. Does **not** run on version tags — those are handled entirely by `ci-release.yaml`.
- **Release notes config** (`.github/release.yml`): Defines how PRs are grouped in auto-generated release notes (e.g. Features, Bug fixes, Documentation).
- **Release template** (`.github/RELEASE_TEMPLATE.md`): **Not used by any workflow.** Manual reference only — paste it into the release description on GitHub if you want the boilerplate (Docker image names, Helm install command, binary instructions) to appear above the auto-generated changelog.

## Creating a release

1. **Ensure the target commit is in a good state** — CI and tests should be passing on the commit you want to release from.

2. **Find the commit SHA** you want to release from — no local clone needed:
   ```bash
   # tip of main
   gh api repos/{owner}/{repo}/commits/main --jq '.sha'
   # tip of any branch
   gh api repos/{owner}/{repo}/commits/<branch> --jq '.sha'
   # merge commit of a specific PR
   gh pr view <number> --json mergeCommit --jq '.mergeCommit.oid'
   ```

3. **Create the release branch and tag** via the GitHub API (no local git changes):
   ```bash
   ./scripts/generate-release.sh <commit-sha> 0.4.0
   ```
   Or using the Makefile:
   ```bash
   make generate-release REL_SHA=<commit-sha> REL_VERSION=0.4.0
   ```
   This creates `release-v0.4.0` branch and `v0.4.0` tag on that commit directly on the remote.

4. **Let automation run** — the Release workflow runs automatically on the tag push:
   - Binaries and Docker images build in parallel.
   - The Helm chart is published after images are confirmed pushed.
   - The GitHub Release is created with notes, assets, and `SHA256SUMS`.

5. **Optional: edit the release** — GitHub **Releases** → open the new release → **Edit**. Paste content from `.github/RELEASE_TEMPLATE.md` (Docker image section, Helm install command, upgrade notes) and adjust generated notes if needed.

6. **Point the upgrade test at the new release** — after a final release, once its chart is published, set `PREVIOUS_RELEASE` in `.github/workflows/ci-integration-tests.yml` on `main` to the new version (e.g. `0.4.0`), so the cross-version upgrade e2e starts from it.

## Tagging policy

**The tagged commit must be reachable from `origin/main` or from an `origin/release-vX.Y.Z` branch.** The workflow enforces this.

The script handles two cases:

- **Release candidate** (e.g. `v0.4.0-rc.1`): tag only, no branch created. The commit is expected to be on `main` — the verify check passes because it is reachable from `origin/main`.
- **Final release** (e.g. `v0.4.0`): creates `release-v0.4.0` from the given commit and tags it. The verify check passes because the commit is the tip of the release branch.

## Release notes

Release notes are generated from merged PRs grouped by labels. See `.github/release.yml` for exclusions and categories. Assign appropriate labels to PRs so they appear in the correct section.

## Verifying checksums

Each release includes `SHA256SUMS` for every binary `.tar.gz` and the Helm chart `.tgz`. After downloading into one directory:

```bash
sha256sum -c SHA256SUMS
```

Extract a binary (execute bit preserved):

```bash
tar xzf batch-gateway-apiserver-linux-amd64.tar.gz
```

## Testing the release workflow

For an llm-d release train, use the central `llm-d-infra` **Rehearse release
train pilot** workflow. It creates the immutable plan, invokes this repository's
standard `ci-release.yaml` entry point, monitors the exact workflow-run ID, and
verifies the returned evidence. The manual path below remains useful for
repository-local debugging without creating cleanup work:

1. Generate and approve an immutable llm-d release plan. Copy these three values from it:
   - `version`, which must be `vMAJOR.MINOR.PATCH` or `vMAJOR.MINOR.PATCH-rc.N`;
   - the full 40-character source SHA for `llm-d/llm-d-batch-gateway`;
   - the 64-character SHA-256 identity of the plan.
2. Open **Actions** → **Release** → **Run workflow**.
3. Enter the three planned values, leave **dry_run** enabled, and start the run.
4. Download `release-rehearsal-<version>` from the completed run. It contains:
   - six Linux binary archives (three components for amd64 and arm64);
   - the packaged Helm chart;
   - `SHA256SUMS`;
   - the exact Go module graph;
   - `release-evidence.json`, tying artifact and image digests to the source SHA, plan SHA-256, and workflow run.

The dry run builds all three multi-platform images as local OCI archives on the runner, but does not upload those archives or publish them. The evidence record captures their BuildKit digests. If BuildKit does not return all three digests, `evidence_status` is `partial`, making that gap visible rather than claiming complete evidence.

Setting **dry_run** to false on a manual run deliberately fails. Real publishing remains tag-only and follows [Creating a release](#creating-a-release).

## Manually deleting a release

To remove a release and its tag (e.g. after a test release):

1. **Delete the GitHub Release first**
   - On GitHub: **Releases** → open the release → **Delete this release**
   - Or with [GitHub CLI](https://cli.github.com/): `gh release delete <tag> --yes`
2. **Delete the tag** via the GitHub API:
   ```bash
   gh api repos/{owner}/{repo}/git/refs/tags/<tag> --method DELETE
   ```
3. **Delete the release branch** (final releases only) if no longer needed:
   ```bash
   gh api repos/{owner}/{repo}/git/refs/heads/release-<tag> --method DELETE
   ```
4. **Docker images and Helm charts** already pushed to GHCR for that tag are **not** removed. Delete them in the **Packages** area of the repo if needed.
