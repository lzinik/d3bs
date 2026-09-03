# Releasing d3bs

A short runbook for cutting a d3bs release. There is no PyPI publish —
this is a private repo — so "release" means: a `vX.Y.Z` git tag, a
GitHub Release with a built wheel/sdist + SBOM + provenance attestation
attached, and a CHANGELOG.md section that matches. Only the maintainer
tags releases; nothing in CI creates or moves a tag.

## How versioning works

`pyproject.toml` has no `version` field — `dynamic = ["version"]` plus
`[tool.hatch.version] source = "vcs"` (via the `hatch-vcs` build-system
dependency) means the version comes from `git describe` at build time:

- On an exact tag (`v0.2.0`), the built wheel/sdist is `0.2.0`.
- Anywhere else (a PR branch, an untagged commit on `main`, a local
  `uv build`), it's `<next-guess>.devN+g<sha>[.d<date>]` — e.g.
  `0.2.1.dev7+gabc1234`, with a `.dYYYYMMDD` suffix appended only if the
  working tree is dirty. This is never a valid release version and never
  collides with one, so there's nothing to "bump back" after a release.

`d3bs --version`, `GET /api/health`'s `version` field, and
`d3bs.__version__` all read this via
`importlib.metadata.version("d3bs")` — there is no second hardcoded
version string anywhere in the source to keep in sync.

## Cutting a release

1. **Land everything you want in the release on `main` first.** The tag
   points at a commit; nothing after it is included.

2. **Update `CHANGELOG.md`.** The release workflow's body comes
   verbatim from the `## [X.Y.Z]` section matching the tag — it fails
   the job if that section doesn't exist, so this step is not optional.
   Concretely:
   - Rename the current `## [X.Y.Z] — UNRELEASED` heading (e.g.
     `[0.2.0]`) to `## [X.Y.Z] — YYYY-MM-DD` with today's date, and drop
     the "not yet tagged" note under it.
   - Add a fresh, empty `## [Unreleased]` section above it if the last
     one was consumed (it should already be empty from the previous
     cut — see step 5).
   - Update the compare links at the bottom of the file: the new
     version's link becomes `.../releases/tag/vX.Y.Z`, and add a new
     `[Unreleased]: .../compare/vX.Y.Z...HEAD`.

3. **Run the gates locally** (ruff, mypy, `pytest tests/unit`, and
   `pytest tests/integration` if the release includes changes to
   `hosted/`, `api/`, the engine, or stores — see `CONTRIBUTING.md`).
   Confirm CI is green on `main` at the commit you're about to tag.

4. **Tag and push:**
   ```bash
   git tag -a v0.2.0 -m "d3bs 0.2.0"
   git push origin v0.2.0
   ```
   This triggers `.github/workflows/release.yml` on the `v*` tag push.
   It builds the sdist + wheel, runs `pip-audit` against the wheel's
   full installed dependency closure (`[claude,postgres]` extras
   included), generates a CycloneDX SBOM
   (`cyclonedx-py environment`), attests build provenance on the
   wheel/sdist/SBOM (`actions/attest-build-provenance`), extracts the
   `## [0.2.0]` CHANGELOG section as the release body, and publishes a
   GitHub Release with all three files attached. Watch the run in the
   Actions tab; if the CHANGELOG-extraction step fails, the section
   heading in step 2 doesn't match the tag — fix `CHANGELOG.md` and
   re-tag (see "Fixing a bad tag" below).

5. **After the release publishes:** open a small follow-up PR that
   starts the next `[Unreleased]` section in `CHANGELOG.md` (if step 2
   didn't already leave one empty) so the next PR has somewhere to add
   its entry.

### Dry-running the workflow

`release.yml` also runs on `workflow_dispatch` (from the Actions tab, on
any branch) — it builds, audits, and SBOMs exactly as the tagged run
does, which is the fast way to check a change to the workflow itself.
It deliberately stops before the CHANGELOG-extraction and
release-creation steps (both need an exact tag), so a dispatch run never
creates a release or touches CHANGELOG.md.

You can also run every step by hand in a worktree before pushing a tag:

```bash
uv build                                             # dist/*.whl, dist/*.tar.gz
uv venv .release-venv
uv pip install --python .release-venv/bin/python "dist/d3bs-*.whl[claude,postgres]"
uv pip freeze --python .release-venv/bin/python > release-requirements.txt
uv tool run pip-audit -r release-requirements.txt
uv tool run --from cyclonedx-bom cyclonedx-py environment \
  --of json -o sbom.cdx.json .release-venv/bin/python
```

Never point these at the shared dev venv — `uv venv`/`uv tool run`
already keep them isolated by default.

## Installing a release

Once a release exists, `pipx install` can point straight at the wheel
asset instead of `git+ssh` (no SSH key needed, just a GitHub token with
repo read access, since this is a private repo):

```bash
gh release download v0.2.0 -R lzinik/d3bs -p '*.whl'
pipx install "./d3bs-0.2.0-py3-none-any.whl[claude]"
```

The `git+ssh` install line in `README.md` still works and stays
tag-pinned (`@v0.2.0`) for anyone with SSH access who'd rather not use
`gh`.

## Verifying provenance / the SBOM

```bash
gh attestation verify d3bs-0.2.0-py3-none-any.whl -R lzinik/d3bs
```

confirms the wheel was built by `release.yml` from the tagged commit,
not hand-uploaded. `sbom.cdx.json` (also attached to the release) is a
CycloneDX 1.6 document listing every package in the wheel's installed
closure — feed it to whatever SCA tooling you already use.

## Fixing a bad tag

If `release.yml` fails after the tag is pushed (bad CHANGELOG section,
a build error), delete the tag, fix the problem, and re-tag:

```bash
git push --delete origin v0.2.0
git tag --delete v0.2.0
# fix CHANGELOG.md / the code, then repeat "Cutting a release" from step 4
```

If a Release was already partially published before the failure, delete
it from the GitHub UI (or `gh release delete v0.2.0`) before re-tagging
— `release.yml` does not overwrite an existing release for the same tag.
