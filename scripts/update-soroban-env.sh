#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CARGO_TOML="${ROOT_DIR}/Cargo.toml"
CARGO_LOCK="${ROOT_DIR}/Cargo.lock"
SOROBAN_ENV_GIT_URL="${SOROBAN_ENV_GIT_URL:-https://github.com/stellar/rs-soroban-env}"
SOROBAN_ENV_GIT_BRANCH="${SOROBAN_ENV_GIT_BRANCH:-main}"

if ! command -v tomlq >/dev/null 2>&1; then
  echo "tomlq is required but was not found in PATH" >&2
  exit 1
fi

apply_tomlq_filter() {
  local filter="$1"

  tomlq -t "$filter" "$CARGO_TOML" > "${CARGO_TOML}.updated"
  mv "${CARGO_TOML}.updated" "$CARGO_TOML"
}

get_locked_v() {
  local package_name="$1"

  tomlq -r ".package[] | select(.name == \"${package_name}\") | .version" "$CARGO_LOCK" | sort -V | tail -n1
}

cd "$ROOT_DIR"

SOROBAN_ENV_GIT_REVISION="${SOROBAN_ENV_GIT_REVISION:-$(git ls-remote "$SOROBAN_ENV_GIT_URL" "refs/heads/${SOROBAN_ENV_GIT_BRANCH}" | cut -f1)}"

# Export everything to env so tomlq sees it.
export SOROBAN_ENV_GIT_URL
export SOROBAN_ENV_GIT_BRANCH
export SOROBAN_ENV_GIT_REVISION

if [[ -z "$SOROBAN_ENV_GIT_REVISION" ]]; then
  echo "failed to resolve soroban-env git revision from ${SOROBAN_ENV_GIT_URL} ${SOROBAN_ENV_GIT_BRANCH}" >&2
  exit 1
fi

# Snapshot the curr lane: if the tip moves to a new protocol, it becomes prev.
OLD_HOST_CURR="$(tomlq -c '.workspace.dependencies["soroban-env-host-curr"]' "$CARGO_TOML")"
OLD_SIMULATION_CURR="$(tomlq -c '.workspace.dependencies["soroban-simulation-curr"]' "$CARGO_TOML")"
export OLD_HOST_CURR OLD_SIMULATION_CURR

apply_tomlq_filter '
  .workspace.dependencies["soroban-env-host-curr"] = {
    "package": "soroban-env-host",
    "git": env.SOROBAN_ENV_GIT_URL,
    "rev": env.SOROBAN_ENV_GIT_REVISION
  }
  | .workspace.dependencies["soroban-simulation-curr"] = {
    "package": "soroban-simulation",
    "git": env.SOROBAN_ENV_GIT_URL,
    "rev": env.SOROBAN_ENV_GIT_REVISION,
    "features": ["unstable-next-api"]
  }
'

# Select the highest locked version so cargo update targets the current "-curr" lane.
current_host_version="$(get_locked_v "soroban-env-host")"
current_simulation_version="$(get_locked_v "soroban-simulation")"

if [[ -z "$current_host_version" || -z "$current_simulation_version" || "$current_host_version" == "null" || "$current_simulation_version" == "null" ]]; then
  echo "failed to resolve soroban-env versions from Cargo.lock" >&2
  exit 1
fi

cargo update \
  -p "soroban-env-host@${current_host_version}" \
  -p "soroban-simulation@${current_simulation_version}"

updated_host_version="$(get_locked_v "soroban-env-host")"
updated_simulation_version="$(get_locked_v "soroban-simulation")"

if [[ -z "$updated_host_version" || -z "$updated_simulation_version" || "$updated_host_version" == "null" || "$updated_simulation_version" == "null" ]]; then
  echo "failed to resolve updated soroban-env versions from Cargo.lock" >&2
  exit 1
fi

export SOROBAN_ENV_HOST_CURR_VERSION="=${updated_host_version}"
export SOROBAN_SIMULATION_CURR_VERSION="=${updated_simulation_version}"

# scripts/check-dependencies.bash reads each host's protocol from the line after
# `package`, so keep `version` second.
apply_tomlq_filter '
  .workspace.dependencies["soroban-env-host-curr"] |=
    ({package, version: env.SOROBAN_ENV_HOST_CURR_VERSION} + del(.package))
  | .workspace.dependencies["soroban-simulation-curr"] |=
    ({package, version: env.SOROBAN_SIMULATION_CURR_VERSION} + del(.package))
'

# When the tip moves curr to a new protocol (major version), the old curr
# becomes prev, so the two protocols stay adjacent.
if [[ "${updated_host_version%%.*}" != "${current_host_version%%.*}" ]]; then
  echo "soroban-env-host moved from protocol ${current_host_version%%.*} to ${updated_host_version%%.*}; moving the old curr to prev"
  apply_tomlq_filter '
    .workspace.dependencies["soroban-env-host-prev"] = (env.OLD_HOST_CURR | fromjson)
    | .workspace.dependencies["soroban-simulation-prev"] =
      (env.OLD_SIMULATION_CURR | fromjson | del(.features))
  '
  cargo update --workspace
fi
