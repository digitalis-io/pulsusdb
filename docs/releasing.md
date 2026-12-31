# Releasing

How to cut a PulsusDB release: publishing a versioned container image to
GHCR, and attaching the server binary and native OS packages to a GitHub
Release (§7). This is the procedure `.github/workflows/release.yml` (issue #23)
automates once a `v*` tag is pushed — there is no separate "release" button
or draft-release step; the tag *is* the release trigger.

## 1. Cut a tag

```sh
git tag v1.2.3
git push origin v1.2.3
```

Tags must match `v*` (the workflow's only trigger) and should be a valid
[semver](https://semver.org/) after the `v` — e.g. `v1.2.3` or a prerelease
like `v1.2.3-rc.1`. Pushing the tag starts the `Release` workflow; nothing
else (no manual dispatch, no GitHub Releases UI action) is required.

## 2. What gets published

The workflow builds the repo's `Dockerfile` (the same one CI's `e2e-single`/
`e2e-cluster` legs build) with `PULSUS_BUILD_VERSION=<tag>` and
`PULSUS_BUILD_REVISION=<github.sha>` build-args, so the image's `--version`
output and `/status/buildinfo` response are stamped with the exact tag and
commit — not the `0.0.0`/local-git-SHA dev-build fallback. Each arch is pushed to `ghcr.io/pulsusiq/pulsusdb` (by digest) **only
after** its own smoke test (`--version` exact-match, `--help`, non-root `id`,
spool write probe) passes against that freshly built arch image, and the
tagged multi-arch index is assembled by the `merge` job **only after both arch
legs succeed** — so a failing smoke test on either arch means no tag or index
is ever created, and a tag can never end up pointing at a broken image on
GHCR. (A passing leg may push its own untagged digest before the other leg
fails; such an orphan digest is never tagged, indexed, or referenced.)

**Multi-arch (`linux/amd64` + `linux/arm64`).** The tag resolves to a
multi-arch **manifest list (OCI image index)** with one child manifest per
arch, so `docker pull` picks the right image for the host automatically. Each
arch is built on a **native runner** — amd64 on `ubuntu-latest`, arm64 on
`ubuntu-24.04-arm` — with no QEMU emulation. A per-arch matrix job builds
`linux/<arch>` only, loads and smoke-tests it (the same assertion set per
arch), then pushes it **by digest** (`push-by-digest=true`, no tag). A
dependent `merge` job assembles the manifest list from the two per-arch
digests via `docker buildx imagetools create` and applies the tag. The
tag/label scheme is unchanged; only the digest a tag points to is an image
**index** rather than a single image manifest (pull-by-tag and
pull-by-child-digest both still work).

The `merge` job reads the created index's digest back from the registry
(`imagetools inspect` on the first tag it just pushed), and the keyless
signing + SBOM/provenance attestation (issue #44) bind that merged-index
digest, never a mutable tag.

A build-only dry-run is available via the workflow's `workflow_dispatch`
trigger (Actions → Release → Run workflow). On both arches' native runners it
builds the image with no push and no load, builds the `.deb`, `.rpm` and
binary archive, and runs the binary archive check (§7). It publishes nothing
and creates no Release. Use it to prove the arm64 build works before merging
a change to the release path; the tag-only trigger otherwise gives no
pre-merge signal.

The runtime stage runs as the non-root `pulsus` user (uid/gid `10001`) with
its working directory set to `/var/lib/pulsusdb`, owned by that user — so
the writer's insert-failure spool (`./spool/{poison,uncertain}/<table>/`,
docs/configuration.md §5) resolves to `/var/lib/pulsusdb/spool/` and is
writable. Mount a volume over `/var/lib/pulsusdb` if you need spooled
batches to survive a container restart.

See "Multi-arch" above: the published tag is a two-arch (`linux/amd64` +
`linux/arm64`) manifest list, so no separate per-arch build is needed to run
PulsusDB on arm64 — `docker pull` resolves the matching image automatically.

## 3. Tag → published-tags policy

Tags are derived by `docker/metadata-action@v5`'s `type=semver` with
`flavor: latest=auto`. **Invariant: `latest` always resolves to the newest
*stable* release — it never moves to point at a prerelease.** A prerelease
ref publishes *only* its exact version tag (no `major.minor`, no `latest`) —
this is `metadata-action`'s own documented `type=semver` behaviour, not
something this workflow computes itself.

| Pushed ref      | Tags published           | `latest` moved? |
|------------------|---------------------------|------------------|
| `v1.4.2`         | `1.4.2`, `1.4`, `latest`  | yes              |
| `v1.5.0-rc.1`    | `1.5.0-rc.1`              | no               |
| `v2.0.0`         | `2.0.0`, `2.0`, `latest`  | yes              |

On the first real release, diff `steps.meta.outputs.tags` (echoed into the
`meta` step's job log) against this table to confirm the policy held.
Re-check this table — and the release workflow's inline comment above its
`tags:` block — whenever `docker/metadata-action`'s pinned major version is
bumped; the exact-only-for-prereleases behaviour is an upstream contract,
not something enforced in this repo's YAML.

## 4. One-time: make the GHCR package public

The **first** push to `ghcr.io/pulsusiq/pulsusdb` creates the package as
**private** by default. This is a one-time, manual GitHub repo/org setting,
not something the workflow can do (a `GITHUB_TOKEN` cannot change package
visibility): after the first release lands, a repo owner must go to the
package's GHCR settings page and:

1. Set visibility to **Public** (so the §10 quickstart's `docker pull` works
   without authentication).
2. Link the package to this repository (so it shows up under the repo's
   "Packages" sidebar and inherits the repo's access controls going
   forward).

At a new address the first release stops before its tags are created: the
security scan pulls the pushed image without a login, and the package is
still private. Set it to Public then, and re-run the failed jobs.

Every subsequent tag push reuses the same (now public, linked) package —
this step never needs repeating.

cosign attaches the signature and attestations (`*.sig`, `*.att`) as extra
OCI tags on this **same** package, so making the package Public also makes
them anonymously pullable — a consumer's `cosign verify` / `gh attestation
verify` (§5) would otherwise return 401/404 while the package is still
private. No separate visibility step is needed for the signature artifacts.

## 5. Verifying a release

For v0.0.19 and earlier, write `digitalis-io` instead of `pulsusiq` throughout
this section: those images are at `ghcr.io/digitalis-io/pulsusdb`, and they were
signed under the `digitalis-io/pulsusdb` workflow's identity (add
`--bundle-from-oci` to `gh attestation verify`, whose lookup by repository no
longer finds them).

```sh
docker pull ghcr.io/pulsusiq/pulsusdb:1.2.3
docker run --rm ghcr.io/pulsusiq/pulsusdb:1.2.3 --version
# pulsusdb 1.2.3 (<40-char commit sha>)
```

Confirm the tag is a two-arch index (the release job's own **Verify
multi-arch manifest** step asserts this and fails the release if an arch is
missing, but you can re-check by hand):

```sh
docker buildx imagetools inspect ghcr.io/pulsusiq/pulsusdb:1.2.3
# ...
# Manifests:
#   ... Platform: linux/amd64
#   ... Platform: linux/arm64
# (or `docker manifest inspect ghcr.io/pulsusiq/pulsusdb:1.2.3` to see
#  the raw index with an amd64 and an arm64 entry)
```

`/status/buildinfo` on a running container reports the same `version`/
`revision` pair (docs/api.md §7) — both are stamped from the same
`PULSUS_BUILD_VERSION`/`PULSUS_BUILD_REVISION` build-args the image was
built with, so `--version`, `/status/buildinfo`, and the image's
`org.opencontainers.image.version`/`.revision` labels always agree.

### Verifying signatures and attestations (image)

Each release is signed and attested with **keyless cosign** (Sigstore): the
release workflow's OIDC identity → a short-lived Fulcio certificate → the
Rekor public transparency log. There is no long-lived signing key to manage
or trust — verification checks that the artifact was produced by *this
repository's release workflow at a `v*` tag*. Every artifact is bound to the
immutable image **index digest** (which transitively covers both the amd64
and arm64 child manifests), never a mutable tag.

Install [cosign](https://docs.sigstore.dev/cosign/system_config/installation/)
and (for provenance) the [GitHub CLI](https://cli.github.com/). Resolve the
tag to its index digest, then verify each artifact with the verifier that
owns it:

```sh
DIGEST=$(docker buildx imagetools inspect \
  ghcr.io/pulsusiq/pulsusdb:1.2.3 --format '{{.Manifest.Digest}}')
REF="ghcr.io/pulsusiq/pulsusdb@${DIGEST}"

# 1. Signature (cosign):
cosign verify \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-identity-regexp '^https://github\.com/pulsusiq/pulsusdb/\.github/workflows/release\.yml@refs/tags/v' \
  "$REF"

# 2. SBOM attestation, SPDX-JSON (cosign):
cosign verify-attestation --type spdxjson \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-identity-regexp '^https://github\.com/pulsusiq/pulsusdb/\.github/workflows/release\.yml@refs/tags/v' \
  "$REF"

# 3. SLSA build provenance (SLSA v1.0). Verify with its NATIVE verifier,
#    `gh attestation verify` — NOT `cosign verify-attestation --type
#    slsaprovenance`, whose type maps to the older SLSA v0.2 predicate URI
#    and would silently fail to match this v1.0 attestation:
gh attestation verify "oci://${REF}" \
  --repo pulsusiq/pulsusdb \
  --signer-workflow pulsusiq/pulsusdb/.github/workflows/release.yml
```

The `--certificate-identity-regexp` pins any `v*` tag of this workflow; to
lock verification to one exact release, swap it for
`--certificate-identity https://github.com/pulsusiq/pulsusdb/.github/workflows/release.yml@refs/tags/v1.2.3`.
The SBOM is generated for a single platform (amd64) for now; per-arch SBOMs
are a possible follow-up. The release workflow runs these same three checks
against the freshly pushed digest as a post-publish self-check, so a release
that would not verify fails the job instead of shipping.

## 6. Releasing the Helm chart

The Helm chart under `deploy/charts/pulsusdb/` (issue #38) is versioned and
released **independently** of the application image above — a different
tag prefix, a different SemVer, a different workflow:

```sh
git tag helm-v0.2.0
git push origin helm-v0.2.0
```

`helm-v*` tags (never plain `v*`, which is the application image trigger
above) start `.github/workflows/helm-release.yml`, which:

1. Reads `deploy/charts/pulsusdb/Chart.yaml`'s `name`/`version`/`appVersion`.
2. Guards that `values.yaml`'s default `image.tag` (when non-empty) agrees
   with `Chart.yaml`'s `appVersion` — `appVersion` is the **released
   application image tag** this chart version was verified against, not
   the `pulsus-server` crate's `0.0.0` dev-build placeholder (Cargo.toml
   is not the version surface for this purpose).
3. Fails, rather than silently overwriting, if this chart version already
   exists at `oci://ghcr.io/pulsusiq/charts/pulsusdb` — the whole
   workflow runs under a single global `concurrency: helm-publish` group
   (no ref suffix) so two simultaneous tag pushes can never both pass this
   check before either publishes.
4. `helm package`s and `helm push`es to
   `oci://ghcr.io/pulsusiq/charts/pulsusdb`, then `helm pull`s the
   result back **by digest** (not by the mutable version tag) to verify
   the round trip before the job is considered successful.

Chart `version` must be bumped in `Chart.yaml` as part of the release PR —
the workflow's already-exists guard is what enforces this is not
forgotten, not a human process alone.

### Verifying the chart signature

The pushed OCI chart is signed with **keyless cosign** (issue #44), by its
immutable `helm push` digest, using the same Sigstore flow as the image
(OIDC → Fulcio → Rekor; no key material). The chart is **signature-only**
for v1 — a provenance/SBOM attestation for the chart is a follow-up. The
release workflow self-verifies the signature post-publish, so a chart that
would not verify fails the job.

Note cosign takes the **bare** registry path (no `oci://` prefix, which is a
Helm-only scheme):

```sh
CHART_DIGEST=$(docker buildx imagetools inspect \
  ghcr.io/pulsusiq/charts/pulsusdb:0.2.0 --format '{{.Manifest.Digest}}')

cosign verify \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-identity-regexp '^https://github\.com/pulsusiq/pulsusdb/\.github/workflows/helm-release\.yml@refs/tags/helm-v' \
  "ghcr.io/pulsusiq/charts/pulsusdb@${CHART_DIGEST}"
```

As with the image (§4/§5), the chart's `*.sig` artifact is an extra OCI tag
on the same package, so making the chart package Public (below) is also what
lets a consumer's `cosign verify` pull it anonymously.

### One-time: make the GHCR chart package public, and protect `main`

Same one-time manual step as §4 above, for the
`ghcr.io/pulsusiq/charts/pulsusdb` OCI package specifically (the first
`helm push` also creates it private by default) — set it Public and link
it to this repository.

**Also required (issue #38 AC #17), and equally something no workflow can
do on its own:** a repo owner must enable branch protection on `main`
requiring the `ci` workflow's checks **and** `chart-lint` /
`chart-unittest` / **`chart-test-kind`** (`.github/workflows/helm-chart.yml`)
to pass before merging. `chart-test-kind` in particular is not optional
once this is set up: `.github/workflows/helm-release.yml`'s AC #11
interpretation (§6 above) is that the tag-triggered publish workflow runs
only `helm lint --strict` + `helm-unittest` inline and deliberately does
**not** re-run the Kind behavioural suite — it relies on `chart-test-kind`
having already gated the `main` commit a `helm-v*` tag is cut from. If
`chart-test-kind` is not a required check, that reliance is false, and an
untested chart could be published. A `GITHUB_TOKEN` cannot modify
repository branch-protection settings, so this is a manual, one-time
action in the repository's Settings → Branches page.

Both `.github/workflows/helm-release.yml` and `.github/workflows/release.yml`
now mechanically enforce, as their first post-checkout step, that the
tagged commit is an ancestor of `origin/main` (`git merge-base
--is-ancestor`) — a tag on an unmerged commit fails at that step instead
of publishing. Ancestry no longer rests on convention; branch protection
is still required for the *behavioural test* gate (`chart-test-kind`),
which no workflow step re-runs.

## 7. Binary archives and OS packages (.tar.gz, .deb, .rpm)

The same `v*` tag that publishes the GHCR image also builds the server
binary, as a plain archive and as native OS packages (issue #213), and
**attaches them to the GitHub Release** (owner decision:
Releases-only — no hosted apt/yum repo). This is the `packages` /
`packages-release` job pair in `.github/workflows/release.yml`, mirroring the
Docker `build`/`merge` split: per-arch native runners (`amd64 -> ubuntu-latest`,
`arm64 -> ubuntu-24.04-arm`, no QEMU), a fan-in that checksums and uploads. It
carries the same byte-identical tag-ancestry gate and never touches
GHCR/cosign; only the fan-in job elevates to `contents: write`.

**What is produced**, from one build of the binary per arch (nfpm emits both
package formats from one `packaging/nfpm.yaml`):

| Asset | |
|-------|---|
| `pulsusdb-<tagver>-linux-amd64.tar.gz`, `pulsusdb-<tagver>-linux-arm64.tar.gz` | `pulsusdb`, `LICENSE` and the default `config.yaml`, for the distros below |
| `pulsusdb_<ver>_amd64.deb`, `pulsusdb_<ver>_arm64.deb` | Debian/Ubuntu |
| `pulsusdb-<ver>-1.x86_64.rpm`, `pulsusdb-<ver>-1.aarch64.rpm` | RHEL/Rocky/Alma/Fedora |
| `SHA256SUMS` | checksums for all six (no GPG signing for v1) |

`<tagver>` is the tag without its leading `v`. `<ver>` is the same, except that
a prerelease tag's `-` is rewritten to `~` (`v1.2.3-rc.1` → `1.2.3~rc.1`), legal
and correctly-ordered in both package formats. The archive keeps the `-`:
`pulsusdb-1.2.3-rc.1-linux-amd64.tar.gz`, matching what its `--version` prints.

**glibc floor / supported distros.** The binary is built dynamically against a
conservative glibc floor — Debian **bullseye, glibc 2.31** (not the runtime
image's bookworm), so it is **not** musl-static (a static musl build would
penalise the query engine's allocator). rustls means glibc + libgcc are
effectively the only runtime deps. The floor supports **Debian 11+, Ubuntu
20.04+, RHEL/Rocky/AlmaLinux 9+, and Fedora**. The binary archive carries the same
binary, so the same floor applies to it. The CI smoke test installs the
`.deb` on `ubuntu:22.04` (glibc 2.35) and the `.rpm` on `rockylinux:9` (glibc
2.34); the Rocky leg is the mechanical proof the floor is low enough. EL8
(glibc 2.28) is a possible follow-up (it would require dropping the build base
to EL8/AlmaLinux 8).

**What a package installs:**

- `/usr/bin/pulsusdb` — the server binary.
- `/usr/lib/systemd/system/pulsusdb.service` — the systemd unit:
  `ExecStart=/usr/bin/pulsusdb --config /etc/pulsusdb/config.yaml`, runs as the
  dedicated non-root `pulsusdb` user, `WorkingDirectory=/var/lib/pulsusdb`
  (where the writer's `./spool` resolves), plus a systemd hardening block
  (`NoNewPrivileges`, `ProtectSystem=strict`, `ReadWritePaths=/var/lib/pulsusdb`,
  …). Mode is left implicit (`all`); edit `mode:` in `config.yaml` or drop in a
  unit override for a writer/reader split.
- `/etc/pulsusdb/config.yaml` — the complete commented config schema
  (docs/configuration.md §9), a **noreplace conffile** so operator edits survive
  upgrades.
- `/etc/pulsusdb/pulsusdb.env` — an optional env-override file (0640
  root:pulsusdb) the unit loads via `EnvironmentFile=-`, for secrets like
  `CLICKHOUSE_AUTH` (env wins over YAML). Also a noreplace conffile.
- `/var/lib/pulsusdb` — data/spool dir, owned by the `pulsusdb` system
  user/group (created by the package's preinstall scriptlet).

**Not auto-started.** Installing a package creates the user, lays down the
files, and reloads systemd — it does **not** enable or start the service.
Bring it up yourself once `config.yaml` points at your ClickHouse:

```sh
sudo systemctl enable --now pulsusdb
```

**Upgrades** restart the unit **only if it was already running** (deb
`postinst` gated on `configure` + a non-empty old-version arg; rpm via
`%posttrans`, both using `systemctl try-restart`, a no-op on an inactive unit)
— so a fresh install stays stopped and a running instance rolls onto the new
binary. Removal stops/disables the unit and reloads systemd but leaves the
`pulsusdb` user and `/var/lib/pulsusdb` data in place.

### Installing

```sh
# Debian / Ubuntu
sudo apt install ./pulsusdb_<ver>_amd64.deb

# RHEL / Rocky / AlmaLinux / Fedora
sudo dnf install ./pulsusdb-<ver>-1.x86_64.rpm

# then, after editing /etc/pulsusdb/config.yaml:
sudo systemctl enable --now pulsusdb
```

### Running from the binary archive

The archive unpacks into one directory, `pulsusdb-<tagver>-linux-<arch>/`:

| File | |
|------|---|
| `pulsusdb` | the server binary, byte-for-byte the one the `.deb` and `.rpm` install as `/usr/bin/pulsusdb` |
| `LICENSE` | the GNU Affero General Public License v3.0 |
| `config.yaml` | the complete commented config schema, the file the packages install as `/etc/pulsusdb/config.yaml` |

```sh
tar -xzf pulsusdb-1.2.3-linux-amd64.tar.gz
cd pulsusdb-1.2.3-linux-amd64
./pulsusdb --version
# pulsusdb 1.2.3 (<40-char commit sha>)
# edit config.yaml to point at your ClickHouse, then:
./pulsusdb --config config.yaml
```

Nothing is installed: no user, no systemd unit, no data directory. The
writer's insert-failure spool (`./spool/`, docs/configuration.md §5) is
created under the working directory, so start the server from a directory its
user can write. Before the archive is attached, the release workflow unpacks
it on that architecture's own runner and fails unless the binary is built for
that architecture, has the same sha256 as the `.deb`'s, and prints exactly
`pulsusdb <tagver> (<commit sha>)` for `--version`.

### Verifying a download

In the directory holding the downloads and the Release's `SHA256SUMS`:

```sh
sha256sum -c --ignore-missing SHA256SUMS
```
