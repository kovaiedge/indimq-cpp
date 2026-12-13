# Releasing indimq-cpp

Versions follow [SemVer](https://semver.org/). Releases are cut from `main` by pushing a signed tag `vX.Y.Z`;
the [release workflow](.github/workflows/release.yml) does the rest. A tag with a suffix (`v0.3.0-rc.1`) makes a
pre-release.

1. Branch: `git switch -c chore/release-vX.Y.Z`.
2. Set the version: `project(indimq-cpp VERSION X.Y.Z ...)` in `CMakeLists.txt`; if it needs a newer indimq-c, release that first and bump `INDIMQ_C_GIT_TAG`.
3. In `CHANGELOG.md`, rename `[Unreleased]` to `[X.Y.Z] - YYYY-MM-DD` and add a new empty `[Unreleased]` above it.
4. Commit and open a PR titled `chore(release): vX.Y.Z`:
   `git commit -sam "chore(release): vX.Y.Z" && git push -u origin HEAD`.
5. When it is merged: `git switch main && git pull && git tag -s vX.Y.Z -m "indimq-cpp vX.Y.Z" && git push origin vX.Y.Z`
   (`-a` instead of `-s` if you do not sign tags).
6. Watch the release workflow. It checks that the tag matches the version, then checks that the pinned `INDIMQ_C_GIT_TAG` is a released indimq-c tag, makes a source archive and installed builds for Linux x86_64 and aarch64 and macOS arm64, and creates a GitHub release with SHA256SUMS, cosign signatures and build provenance.

Release indimq-c first when this release needs a newer core.

## One-time setup

- **Branch protection** on `main`; label `skip-changelog`.

