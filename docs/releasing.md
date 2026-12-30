# Releasing

How maintainers check, tag and publish a version of Events Bridge and its container image. Status: no image has been published yet. The steps describe the process as designed.

## Tags and images

| Tag or start | Result |
|---|---|
| `vX.Y.Z` | Builds, checks and scans the image, then publishes it after approval |
| `vX.Y.Z-rc.N` | Builds, checks and scans the image, and rehearses the push in a registry inside the runner. Publishes nothing |
| Manual start of the release workflow | Same as a release candidate. Publishes nothing |

A release publishes `ghcr.io/sandrolain/events-bridge` for `linux/amd64` and `linux/arm64`, with the tags:

- `X.Y.Z`, the exact version;
- `X.Y`, `X` and `latest`, which move to the new version.

Rules:

- A tag must point to a commit on `main`.
- `X.Y.Z` is never overwritten.
- `X.Y`, `X` and `latest` move only to a newer version. A patch release for an older line does not move `latest`.

## Before tagging

### One-time setup

Do this once, in the repository settings on GitHub:

1. Create the environment `release`. Add a required reviewer. Under **Deployment branches and tags**, select **Selected branches and tags**, and add a tag rule with the pattern `v*`. Add the environment variable `RELEASE_APPROVAL` with the value `required`: without it, `publish` stops. GitHub creates a missing environment without a reviewer, and this variable shows that yours is configured. The rule must be a tag rule, not a branch rule ([GitHub: managing environments](https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/manage-environments)).
2. Create a tag ruleset for `v*` that restricts updates and deletions, so that a published tag cannot be moved or removed ([GitHub: available rules for rulesets](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-rulesets/available-rules-for-rulesets)).
3. After the first publication, make the package public. See [After publication](#after-publication).

### Checks

1. The CI and Security workflows are green on `main` for the commit to tag. Run `task check` locally when you can.
2. [CHANGELOG.md](../CHANGELOG.md): move the entries under `Unreleased` to the new version, with the release date.
3. Choose the version with [Semantic Versioning](https://semver.org). From `1.0.0`, a breaking change needs a new major version. Before `1.0.0`, a minor version can contain breaking changes; the changelog says so.
4. Every breaking change has an entry in the upgrade guide, and the changelog links to it. For the first major version, see [Upgrade to v1](upgrade-to-v1.md).
5. [Compatibility](compatibility.md) still describes the release.

## Release candidate

1. Push the tag `vX.Y.Z-rc.N` on a commit of `main`, or start the release workflow by hand.
2. Wait for the run. It has a `plan` job, one `image` job for each architecture, and a `rehearse` job. Nothing is published.
3. If a job fails, see [When a run fails](#when-a-run-fails).

The workflow builds the image with `docker/build.sh`, checks it with `docker/check-image.sh` and scans it. To test a candidate outside the runner, build it with `docker/build.sh` ([Build locally](../docker/README.md#build-locally)) and push it to a private registry of your choice. Do not push candidates to `ghcr.io/sandrolain/events-bridge`.

## Final tag

1. Tag the commit on `main` and push the tag:

   ```sh
   git tag -a vX.Y.Z -m "vX.Y.Z"
   git push origin vX.Y.Z
   ```

2. The run starts. `plan` checks the tag and computes the tags to publish. Each `image` job builds and checks one architecture. The archives that the `image` jobs checked are the ones that `publish` pushes; nothing is rebuilt.
3. `publish` waits for approval (see below).

## Approval

The `publish` job waits for a reviewer of the environment `release`. The reviewer opens the run, checks that the jobs passed and that the version and the changelog match, and then approves the deployment. Approve within 7 days, because the checked archives are then deleted. Rejecting it stops the run, and nothing is published ([GitHub: managing environments](https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/manage-environments)).

## After publication

### Make the package public

A package published to a personal account is private by default, and only its owner can see it. Make it public once, after the first release:

1. Open the package and click **Package settings**.
2. Under **Danger Zone**, click **Change visibility**, select **Public**, and confirm.

Once a package is public, it cannot be made private again ([GitHub: configuring package visibility](https://docs.github.com/en/packages/learn-github-packages/configuring-a-packages-access-control-and-visibility)).

### Check the anonymous pull

Use an empty Docker configuration, so that no login is used. Check both platforms:

```sh
export DOCKER_CONFIG="$(mktemp -d)"
docker pull --platform linux/amd64 ghcr.io/sandrolain/events-bridge:X.Y.Z
docker pull --platform linux/arm64 ghcr.io/sandrolain/events-bridge:X.Y.Z
unset DOCKER_CONFIG
```

A public package allows anonymous pulls in the container registry ([GitHub: configuring package visibility](https://docs.github.com/en/packages/learn-github-packages/configuring-a-packages-access-control-and-visibility)).

### Check the version

```sh
docker run --rm ghcr.io/sandrolain/events-bridge:X.Y.Z --version
```

The output names the version and the commit of the build: `events-bridge <version> (commit <sha>, ...)`. The release workflow checks the same labels with [docker/check-image.sh](../docker/README.md#check-an-image).

### Check the attestation

The image has an SBOM and build provenance, and a signed GitHub attestation. Verify the attestation:

```sh
gh attestation verify oci://ghcr.io/sandrolain/events-bridge:X.Y.Z --owner sandrolain
```

The command fails when the attestation is missing or does not match the image. For how GitHub creates and checks attestations, see [GitHub: artifact attestations](https://docs.github.com/en/actions/how-tos/secure-your-work/use-artifact-attestations/use-artifact-attestations).

### Quick start

Run the image as described in [Run with mounted configuration](../docker/README.md#run-with-mounted-configuration).

## When a run fails

### Before publish

If `plan`, `image` or `rehearse` fails, or `publish` fails before it pushes anything, nothing is published.

- Do not move the tag, and do not delete it. Tags are protected.
- If the cause was transient, such as a network error or a runner that stopped, rerun the failed jobs of the same run.
- If the cause is in the code, the configuration or the workflow, fix it on `main` and release a new version: the next patch version for a final release, or the next `rc` number for a candidate.

### Push done, no tags

If `publish` pushed images but stopped before it created the version tags, rerun the failed job. It pushes the same archives and creates the tags. Do not rerun it after a newer version was published: it would move `latest` back.

### Tags created, attestation failed

The version tags were created, but the attestation is missing or fails the check.

Rerun the failed job within 7 days. It accepts an existing `X.Y.Z` that holds the same images, refuses other content, and attests the image again. As above, do not rerun it after a newer version was published. If the archives are gone, publish the next patch version.

## A bad release

A published version is never changed, even when it is broken.

1. Do not overwrite `X.Y.Z`, and do not move its tag.
2. Fix the problem on `main`, and release the next patch version, `vX.Y.(Z+1)`. It goes through a candidate and the approval again. It moves `X.Y`, `X` and `latest` forward.
3. Describe the problem and the fixed version in [CHANGELOG.md](../CHANGELOG.md).

For a security problem, follow the [security policy](../SECURITY.md).
