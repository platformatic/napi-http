#!/usr/bin/env bash
# The one-time setup of publishing (docs/how-to/release.md): what must be
# there, on GitHub and on npm, before the first tag. After it, the `publish`
# job of .github/workflows/CI.yml publishes with npm's trusted publishing:
# no token anywhere.
#
#   gh auth login      # an account that administers the repository
#   npm login          # the account that will own the packages, with 2FA
#   npm ci
#   scripts/setup-publishing.sh --dry-run   # what it would do
#   scripts/setup-publishing.sh
#
# What it does, each step only where it is not done yet:
#
#   1. GitHub: the `npm` environment of the repository, which only a tag
#      `v*` may use, and private vulnerability reporting (SECURITY.md sends
#      reports there).
#   2. npm: a placeholder version of each package that does not exist yet.
#      npm gives a trusted publisher to a package that exists only, and the
#      placeholder has no code: a package.json and a README that says so.
#      The platform packages have the scope of the organization
#      (`napi.packageName` of package.json): the account must be able to
#      publish there.
#   3. npm: the trusted publisher of each package, which is this repository,
#      the workflow and the environment below, with the right to publish.
#
# npm asks for two-factor authentication on the way (it opens a page, or
# asks for a code): on that page, "skip for the next 5 minutes" saves doing
# it once per package. Run it in a terminal: npm does not ask elsewhere.
#
# It may be run again. A package that has a trusted publisher already is
# not changed: npm refuses a second one, the script shows the one it has,
# and ends with the list of those packages. `npm trust revoke` removes one.

set -euo pipefail

REPOSITORY=platformatic/napi-http
WORKFLOW=CI.yml
ENVIRONMENT=npm
# Which tags may use the environment, and the version of the placeholders:
# lower than any release, so that no release is refused for being there
TAGS='v*'
PLACEHOLDER=0.0.0
# The npm that `npm trust` came with
NPM_MINIMUM=11.15.0

dry=false
for argument in "$@"; do
  case "$argument" in
    --dry-run) dry=true ;;
    -h | --help)
      sed -n '2,/^$/p' "$0" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *)
      echo "setup-publishing: unknown argument $argument" >&2
      exit 2
      ;;
  esac
done

# A CDPATH would send a relative `cd` somewhere else
unset CDPATH
cd -- "$(dirname -- "$0")/.."

say() { printf '\n== %s\n' "$*"; }
note() { printf '   %s\n' "$*"; }
fail() {
  printf 'setup-publishing: %s\n' "$*" >&2
  exit 1
}
# What GitHub has, or nothing where it has nothing: `gh api` prints the
# error it was answered as if it were the answer
ask() {
  local answer
  if answer=$(gh api "$@" 2> /dev/null); then printf '%s' "$answer"; fi
}
# A command that changes something: printed, and run unless --dry-run
run() {
  printf '   $'
  printf ' %q' "$@"
  printf '\n'
  if ! $dry; then "$@"; fi
}

for command in gh npm node; do
  command -v "$command" > /dev/null || fail "$command is not installed"
done
node -e '
  const [have, need] = process.argv.slice(1).map((v) => v.split(".").map(Number))
  for (let i = 0; i < 3; i++) if (have[i] !== need[i]) process.exit(have[i] > need[i] ? 0 : 1)
' "$(npm --version)" "$NPM_MINIMUM" \
  || fail "npm $(npm --version) has no \`npm trust\`, which came with $NPM_MINIMUM (npm install -g npm@latest)"
gh auth status > /dev/null 2>&1 || fail 'gh is not logged in (gh auth login)'
if user=$(npm whoami 2> /dev/null); then
  note "npm: logged in as $user, who will own the packages that do not exist yet"
elif $dry; then
  note 'npm: not logged in, which the run without --dry-run needs (npm login)'
else
  fail 'npm is not logged in (npm login)'
fi

packages=()
while IFS= read -r name; do packages+=("$name"); done < <(node scripts/release-check.mjs --names)
[ "${#packages[@]}" -gt 1 ] || fail "no package names: run 'npm ci' first"

# --- 1. GitHub ---------------------------------------------------------------

say "GitHub: $REPOSITORY"
visibility=$(gh api "repos/$REPOSITORY" --jq .visibility)
[ "$visibility" = public ] \
  || fail "the repository is $visibility: npm signs where a package was built for public repositories only"
note 'the repository is public'

chosen=$(ask "repos/$REPOSITORY/environments/$ENVIRONMENT" --jq '.deployment_branch_policy.custom_branch_policies')
if [ "$chosen" = true ]; then
  note "the environment $ENVIRONMENT exists, for chosen branches and tags only"
else
  note "the environment $ENVIRONMENT is to be made, for chosen branches and tags only"
  run gh api --silent -X PUT "repos/$REPOSITORY/environments/$ENVIRONMENT" \
    -F 'deployment_branch_policy[protected_branches]=false' \
    -F 'deployment_branch_policy[custom_branch_policies]=true'
fi
allowed=$(ask "repos/$REPOSITORY/environments/$ENVIRONMENT/deployment-branch-policies" \
  --jq '[.branch_policies[] | select(.type == "tag") | .name] | join(" ")')
if [[ " $allowed " == *" $TAGS "* ]]; then
  note "the tags $TAGS may use it"
else
  note "the tags $TAGS are to be let in (now: ${allowed:-none})"
  run gh api --silent -X POST "repos/$REPOSITORY/environments/$ENVIRONMENT/deployment-branch-policies" \
    -f "name=$TAGS" -f type=tag
fi

reporting=$(ask "repos/$REPOSITORY/private-vulnerability-reporting" --jq .enabled)
if [ "$reporting" = true ]; then
  note 'private vulnerability reporting is on'
else
  note 'private vulnerability reporting is to be turned on'
  run gh api --silent -X PUT "repos/$REPOSITORY/private-vulnerability-reporting"
fi

# --- 2. npm: every package exists --------------------------------------------

say "npm: the ${#packages[@]} packages exist"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
published=0
for name in "${packages[@]}"; do
  if version=$(npm view "$name" version 2> /dev/null) && [ -n "$version" ]; then
    note "$name exists (its latest version is $version)"
    continue
  fi
  note "$name does not exist: $name@$PLACEHOLDER, a placeholder with no code, is to be published"
  # (a name with a scope has a `/`)
  mkdir -p "$work/$name"
  # shellcheck disable=SC2016 # JavaScript, not for the shell to expand
  node -e '
    const [dir, name, version, repository] = process.argv.slice(1)
    const description = `Placeholder: ${name} has no release yet. See https://github.com/${repository}`
    const manifest = {
      name,
      version,
      description,
      // The license of the packages it stands for
      license: require(process.cwd() + "/package.json").license,
      repository: { type: "git", url: `git+https://github.com/${repository}.git` },
      files: ["README.md"],
    }
    require("node:fs").writeFileSync(`${dir}/package.json`, JSON.stringify(manifest, null, 2) + "\n")
    require("node:fs").writeFileSync(`${dir}/README.md`, `# ${name}\n\n${description}\n`)
  ' "$work/$name" "$name" "$PLACEHOLDER" "$REPOSITORY"
  # Outside the checkout, whose .npmrc and package.json are not for this
  (cd "$work/$name" && run npm publish --access public)
  published=$((published + 1))
  # One at a time, and not in a burst: npm watches for that
  $dry || sleep 5
done
# The registry takes a moment to know a package it was just given
if [ "$published" -gt 0 ] && ! $dry; then sleep 10; fi

# --- 3. npm: every package trusts the workflow -------------------------------

say "npm: the packages trust .github/workflows/$WORKFLOW of $REPOSITORY in the environment $ENVIRONMENT"
refused=()
for name in "${packages[@]}"; do
  if run npm trust github "$name" --file "$WORKFLOW" --repo "$REPOSITORY" --env "$ENVIRONMENT" --allow-publish --yes; then
    $dry || sleep 2
    continue
  fi
  # A package has one trusted publisher at most: what this one has
  note "$name was refused. What it trusts now:"
  npm trust list "$name" || true
  refused+=("$name")
  sleep 2
done

say 'Done'
if $dry; then
  note 'Nothing was changed (--dry-run).'
elif [ "${#refused[@]}" -gt 0 ]; then
  note "npm refused a trusted publisher for: ${refused[*]}"
  note 'Where the list above shows this repository, workflow and environment, there is nothing to do.'
  note 'Otherwise: npm trust revoke PACKAGE --id ID, then run this again.'
  exit 1
else
  note "A tag v* on main now publishes: docs/how-to/release.md has the steps."
fi
