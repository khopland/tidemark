# Releasing

Releases go to [GitHub Packages](https://github.com/khopland/tidemark/packages). Publishing a GitHub release tagged `v<version>`
starts [`release.yml`](.github/workflows/release.yml), which sets the poms to that version, runs every test, uploads the artifacts
and attests where they were built. The poms on `main` always carry the next snapshot. The workflow uses its own token, so there
are no secrets to set up.

## A release

1. **Update the changelog** in a pull request. Move what is under `## [Unreleased]` in [`CHANGELOG.md`](CHANGELOG.md) to a new
   section, leave `[Unreleased]` empty, and update the links at the bottom:

   ```markdown
   ## [Unreleased]

   ## [0.2.0] - 2027-01-15

   - ...

   [Unreleased]: https://github.com/khopland/tidemark/compare/v0.2.0...HEAD
   [0.2.0]: https://github.com/khopland/tidemark/compare/v0.1.0...v0.2.0
   ```

   Before 1.0, a break or a new feature raises the minor version and a fix the patch version. In the same pull request, set the
   version of the BOM in `README.md`. For the first release, also remove "Nothing is released yet" there, and link `[0.1.0]` to
   `https://github.com/khopland/tidemark/releases/tag/v0.1.0`.
2. **Try it**, if the build has changed: publish a GitHub pre-release tagged `v0.2.0-rc.1`. It is uploaded as any other version,
   and needs no section in the changelog.
3. **Publish a GitHub release** on `main` with the tag `v<version>`, and the section of the changelog as its notes.
4. **Wait for the workflow.** It fails on a tag that isn't `v` and a version, on a missing section in the changelog, on a
   dependency that is a snapshot, and on any test or Javadoc error.
5. **Move `main` past the release** in a pull request:
   - set the next snapshot:

     ```bash
     mvn versions:set -DnewVersion=0.3.0-SNAPSHOT -DprocessAllModules -DgenerateBackupPoms=false
     ```

   - if the release has new schema scripts, add them to `released-scripts.txt`, so that a test fails if one changes later:

     ```bash
     released=$PWD/tidemark-test/src/test/resources/io/github/khopland/tidemark/released-scripts.txt
     (cd tidemark-core/src/main/resources/io/github/khopland/tidemark/schema && shasum -a 256 V*.sql) |
       grep -vxFf "$released" >> "$released"
     released=$PWD/tidemark-publish/src/main/resources/io/github/khopland/tidemark/publish/released-scripts.txt
     (cd tidemark-publish/src/main/resources/io/github/khopland/tidemark/publish/schema && shasum -a 256 V*.sql) |
       grep -vxFf "$released" >> "$released"
     ```

**If the workflow fails**, nothing is uploaded unless every module has passed. Fix the cause and run *Actions → release → Run
workflow* with the tag, or delete the release and its tag and publish it again if the fix is in the code. If the upload itself
stopped halfway, first delete that version of the packages that have it, because GitHub doesn't take the same version twice.

## The release build on your machine

In a copy of the repository, because it changes the poms:

```bash
mvn versions:set -DnewVersion=0.0.0-local -DprocessAllModules -DgenerateBackupPoms=false
mvn -Prelease deploy -DskipTests -Dmaven.install.skip \
  -DaltDeploymentRepository=folder::file:///tmp/tidemark-repository
```

## Maven Central, later

The limits that Central has for a month are shared by all of `io.github.khopland`, so Tidemark waits. The profile `central` is
ready: `mvn -Prelease,central deploy` signs everything and uploads it to Central instead of to GitHub Packages. To go over:

1. Add the secrets `CENTRAL_USERNAME`, `CENTRAL_TOKEN`, `GPG_PRIVATE_KEY` and `GPG_PASSPHRASE`, as
   [Varde has them](https://github.com/khopland/varde/blob/main/RELEASING.md#one-time-setup).
2. In `release.yml`, give `setup-java` the server `central` and the GPG key, and use both profiles. Leave out versions with a
   suffix, which would count towards the limits.
3. Remove the repository and the token from `README.md`.
