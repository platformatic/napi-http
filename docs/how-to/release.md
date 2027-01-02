# How to release napi-http

This guide shows how to publish a version of napi-http to npm. It assumes
that you may push to `main` and create tags in the repository, and that the
[one-time setup](#set-up-publishing-once) is done.

A release is a tag. You never run `npm publish` yourself: the `publish` job
of the CI workflow does, after every build and test passed on the tagged
commit.

## Release a version

1. Start from an up-to-date `main` whose CI run is green:

   ```bash
   git switch main
   git pull
   ```

2. Set the version. `npm version` changes `package.json`,
   `package-lock.json` and the loader (`lib/index.js`, which has the version
   too), commits, and creates the tag `vX.Y.Z`:

   ```bash
   npm version patch        # or minor, major
   ```

   For a prerelease, which goes to the `next` tag of npm and leaves
   `latest` alone:

   ```bash
   npm version prerelease --preid rc
   ```

3. Push the commit and the tag:

   ```bash
   git push origin main --follow-tags
   ```

4. Follow the run of the tag in the Actions tab. Its last job, `Publish`,
   ends with the packages on npm and a GitHub release that holds the
   binaries.

5. Check what was published:

   ```bash
   npm view napi-http@X.Y.Z version optionalDependencies
   ```

   It lists one `@platformatic/napi-http-<platform>` package per platform,
   at the same version.

### When `main` takes no direct push

Make the version commit on a branch without a tag, merge it as a pull
request, then tag the commit that reached `main`:

```bash
git switch -c release-X.Y.Z
npm version patch --no-git-tag-version
git commit -am "X.Y.Z"
# open the pull request, merge it, then:
git switch main && git pull
git tag vX.Y.Z
git push origin vX.Y.Z
```

The tag must be the version of `package.json` with a `v` in front, and on a
commit of `main`: the `Publish` job refuses anything else.

## If the release fails

| What you see                                  | What to do                                                                                                                                                                                                                       |
| --------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A build or test job failed                    | Nothing was published. Fix it on `main` and release the next version, or re-run the job if it is a flake                                                                                                                         |
| `release-check: ... cannot be published`      | Read its list: a platform without its binary, a tag that is not the version, a loader of another version (the version was not set with `npm version`), or a package without the `LICENSE` or the `NOTICE`. Nothing was published |
| `Publish` failed after some packages went out | Re-run the job: the packages that are on npm already are skipped                                                                                                                                                                 |
| npm answers `403` or `404` on publish         | That package has no trusted publisher, or another one: see the setup below, then re-run the job                                                                                                                                  |
| `Publish` is refused the `npm` environment    | The tag does not start with `v`, which is all the environment lets in                                                                                                                                                            |
| The version is on npm and is wrong            | A version cannot be replaced. Release the next one, and `npm deprecate` the wrong one                                                                                                                                            |

## Set up publishing, once

The job publishes nine packages: `napi-http`, and one for each platform
(`@platformatic/napi-http-linux-x64-gnu`, `-linux-arm64-gnu`,
`-linux-x64-musl`, `-linux-arm64-musl`, `-darwin-x64`, `-darwin-arm64`,
`-win32-x64-msvc`, `-win32-arm64-msvc`). The platform packages have the
scope of the organization, and the package that is installed has none: npm
refuses the platform names without a scope (its spam detection answers
`403` to `napi-http-win32-x64-msvc`).

Every package has the `LICENSE` and the `NOTICE` of the repository. The
main package takes them from `files` in `package.json`; the job copies them
into each platform package (`scripts/license-files.mjs`), which has nothing
else but its binary.

The job has no npm token: each package trusts the `CI.yml` workflow of
`platformatic/napi-http` in its `npm` environment (npm's trusted
publishing), and `scripts/setup-publishing.sh` sets that up.

It assumes that you administer the repository, that your npm account has
two-factor authentication and may publish under `@platformatic`, and npm
11.15 or later.

1. Log in to both, with the npm account that is to own the packages:

   ```bash
   gh auth login
   npm login
   npm ci
   ```

2. Look at what the script would do. This changes nothing:

   ```bash
   scripts/setup-publishing.sh --dry-run
   ```

3. Run it, in a terminal:

   ```bash
   scripts/setup-publishing.sh
   ```

   npm asks for two-factor authentication on the way. On its page, choose
   to skip it for the next five minutes: the script makes one request per
   package.

   The script:
   - creates the `npm` environment of the repository, which only tags that
     start with `v` may use, and turns private vulnerability reporting on;
   - publishes `0.0.0` of each package that does not exist yet, a
     placeholder with a README and no code, because npm gives a trusted
     publisher only to a package that exists;
   - gives each package its trusted publisher (`npm trust github`).

4. Check one package:

   ```bash
   npm trust list napi-http
   ```

   It shows the repository `platformatic/napi-http`, the file `CI.yml` and
   the environment `npm`.

The script does only what is missing, so run it again after
[adding a platform](#add-a-platform): the new package gets its placeholder
and its trusted publisher.

A package has one trusted publisher. To change it, remove it
(`npm trust revoke napi-http --id ID`, with the id that `npm trust list`
shows) and run the script again.

Anyone who may push a `v` tag to the repository can release. To narrow
that, require a reviewer in the `npm` environment (Settings, Environments):
the `Publish` job then waits for an approval. A tag ruleset can also
restrict who creates `v*` tags.

## Add a platform

1. Add the Rust target to `napi.targets` in `package.json`.
2. Add it to the matrix of the `build` job in `.github/workflows/CI.yml`,
   and to the matrix of a test job that runs on that platform.
3. Run `npm test`: `__test__/release-check.spec.ts` fails for a target that
   is not built or not tested.
4. Run `scripts/setup-publishing.sh`: the package of the new platform must
   exist on npm, with its trusted publisher, before the release that has it.
5. Add the platform to [Platforms](../reference/platforms.md).

## Related

- [Platforms, protocols and environment](../reference/platforms.md): what
  is built, and how.
- [How to build napi-http from source](./build-from-source.md)
