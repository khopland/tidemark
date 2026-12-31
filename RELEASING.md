# Releasing

Releases go to Maven Central through the [Central Portal](https://central.sonatype.com). Publishing a GitHub release tagged
`v<version>` starts [`release.yml`](.github/workflows/release.yml), which sets the poms to that version, runs every test, signs the
artifacts, uploads them and attests where they were built. Central publishes them as soon as they validate, so publishing the
GitHub release is the only approval. What Central has published can't be changed or deleted. A draft of the next release is always
ready to publish, and the poms on `main` always carry the next snapshot. It works as in
[Varde](https://github.com/khopland/varde/blob/main/RELEASING.md).

## One-time setup

The namespace `io.github.khopland` is verified, and covers Tidemark. The workflow needs four repository secrets, with the same
values as [those of Varde](https://github.com/khopland/varde/blob/main/RELEASING.md#one-time-setup):

| Secret | Value |
|---|---|
| `CENTRAL_USERNAME`, `CENTRAL_TOKEN` | A user token of the portal, from *View Account* |
| `GPG_PRIVATE_KEY` | `gpg --armor --export-secret-keys <key id>`, of a key whose public half is on `keys.openpgp.org` |
| `GPG_PASSPHRASE` | Its passphrase |

Also turn on *Settings → Actions → General → Allow GitHub Actions to create and approve pull requests*. Without it, `after-release`
only pushes a branch, and its summary links to the page that opens the pull request.

## A release

1. **Publish the draft** on the [releases page](https://github.com/khopland/tidemark/releases). Read its notes first: they are what
   is under `## [Unreleased]` in [`CHANGELOG.md`](CHANGELOG.md), so change them there, not in the draft, which is written anew
   after every push to `main`.
2. **Merge the pull request** "move main past …", which opens once Maven Central serves the release. Until then, don't merge others
   that change the changelog, or their entries can end up in the section of the released version.

### What the workflows do

- **`draft-release`** runs after every push to `main`. It commits the version's changelog section and `README.md` to the branch
  `release/next`, one commit on top of `main`, and points the draft there. There is no draft while `[Unreleased]` is empty.
- **The changelog picks the version.** Before 1.0, only `### Fixed` raises the patch version, and anything else or a **Breaking**
  entry the minor version, marked as a GitHub pre-release. From 1.0 on, **Breaking** raises the major version. For a higher version,
  such as 1.0.0, set it in the poms on `main` in a pull request. The first release takes the version of the poms.

  ```bash
  mvn versions:set -DnewVersion=1.0.0-SNAPSHOT -DprocessAllModules -DgenerateBackupPoms=false
  ```

- **`release`** starts when the draft is published. It fails on a tag that isn't `v` and a version, on a missing section in the
  changelog, on a dependency that is a snapshot, on any test or Javadoc error, and if Central refuses the bundle.
- **`after-release`** waits for Maven Central and opens the pull request for `main`: the commit of the tag with the date that the
  release came out, the next snapshot, and the checksums of new schema scripts in both `released-scripts.txt`, so that a test
  fails if one changes later.

[`scripts/release.sh`](scripts/release.sh) has the parts that change files, and runs on your machine too.

### A trial

A tag with a suffix, such as `v0.2.0-rc.1`, runs the whole release build with tests, Javadoc and signing, but uploads nothing:

```bash
gh release create v0.2.0-rc.1 --prerelease --target main --title "Tidemark 0.2.0-rc.1" --notes "A trial"
```

### When something fails

- **`release`:** fix the cause. If nothing reached [Central](https://central.sonatype.com/publishing/deployments), run *Actions →
  release → Run workflow* with the tag. If the fix is a commit, delete the release and its tag instead, and run `draft-release` for
  a new draft. Central never takes the same version twice, so if it was published, release a new patch version.
- **`after-release`:** run it again; it does nothing if `main` is past the release. It stops if a pull request changed the changelog
  on `main` after the draft was published. Then do it by hand:

  ```bash
  git switch -c release/after-0.2.0 origin/main
  git cherry-pick --no-commit v0.2.0        # later entries go under [Unreleased]
  scripts/release.sh move-on 0.2.0 2027-01-15
  ```

## The release build on your machine

In a copy of the repository, because it changes the poms:

```bash
mvn versions:set -DnewVersion=0.0.0-local -DprocessAllModules -DgenerateBackupPoms=false
mvn -Prelease deploy -DskipTests -Dmaven.install.skip \
  -DaltDeploymentRepository=folder::file:///tmp/tidemark-repository
```

To sign it as well, use `-Prelease,central verify`. Only `deploy` uploads with that profile, if it has a token.

## The limits of Maven Central

Central has [limits](https://central.sonatype.org/publish/maven-central-publishing-limits/) for a calendar month, for everything
under `io.github.khopland` together, so also for Varde. The [Usage Center](https://central.sonatype.com/publishing/usage) shows
them, and what is used. In December 2026 they were 1,000 files, 80 MB and 7 releases.

Every artifact goes up as four files: itself, its `.asc` signature, and its MD5 and SHA-1 checksums. Tidemark has 43 artifacts (a
jar, sources, Javadoc, SBOM and pom for each of the 8 libraries, the pom and SBOM of `tidemark-parent`, and the pom of
`tidemark-bom`), so a release costs 172 files and about 4 MB. A new library adds 20 files.

A month over a limit starts 30 days of grace. After that, Central refuses a release that would keep the month over it, until two
months in a row have been below.
