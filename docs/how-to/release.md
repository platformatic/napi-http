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

2. Set the version. `npm version` changes `package.json` and
   `package-lock.json`, commits, and creates the tag `vX.Y.Z`:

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

   It lists one `napi-http-<platform>` package per platform, at the same
   version.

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

| What you see                                  | What to do                                                                                               |
| --------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| A build or test job failed                    | Nothing was published. Fix it on `main` and release the next version, or re-run the job if it is a flake |
| `release-check: ... cannot be published`      | Read its list: a platform without its binary, or a tag that is not the version. Nothing was published    |
| `Publish` failed after some packages went out | Re-run the job: the packages that are on npm already are skipped                                         |
| npm answers `403` or `404` on publish         | The token or the trusted publisher of that package is missing: see the setup below, then re-run the job  |
| The version is on npm and is wrong            | A version cannot be replaced. Release the next one, and `npm deprecate` the wrong one                    |

## Set up publishing, once

The job publishes nine packages: `napi-http`, and one for each platform
(`napi-http-linux-x64-gnu`, `napi-http-linux-arm64-gnu`,
`napi-http-linux-x64-musl`, `napi-http-linux-arm64-musl`,
`napi-http-darwin-x64`, `napi-http-darwin-arm64`,
`napi-http-win32-x64-msvc`, `napi-http-win32-arm64-msvc`).

1. **For the first release**, the packages do not exist yet. Create an npm
   access token that may publish new packages, and store it as the secret
   `NPM_TOKEN` of the `npm` environment of the repository (Settings,
   Environments).
2. **After the first release**, give each of the nine packages a trusted
   publisher on npmjs.com (package Settings, Trusted publisher): GitHub
   Actions, the repository `platformatic/napi-http`, the workflow `CI.yml`,
   the environment `npm`. Then delete the `NPM_TOKEN` secret: the job
   publishes without a token when there is none.
3. Optionally, in the `npm` environment, require a reviewer: the `Publish`
   job then waits for an approval. And restrict who may create `v*` tags
   with a tag ruleset.

npm records where a package was built (its provenance) for public
repositories only. The job asks for it when the repository is public.

## Add a platform

1. Add the Rust target to `napi.targets` in `package.json`.
2. Add it to the matrix of the `build` job in `.github/workflows/CI.yml`,
   and to the matrix of a test job that runs on that platform.
3. Run `npm test`: `__test__/release-check.spec.ts` fails for a target that
   is not built or not tested.
4. Add the platform to [Platforms](../reference/platforms.md).

## Related

- [Platforms, protocols and environment](../reference/platforms.md): what
  is built, and how.
- [How to build napi-http from source](./build-from-source.md)
