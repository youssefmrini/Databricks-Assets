#!/usr/bin/env bash
# up: deploy and run | test: up twice, then clean | clean: remove everything
set -euo pipefail
cd "$(dirname "$0")"

die() { echo "ERROR: $*" >&2; exit 1; }

command -v databricks >/dev/null || die "install the Databricks CLI: https://docs.databricks.com/aws/en/dev-tools/cli/install"
command -v python3 >/dev/null || die "python3 is required"

config=$(databricks bundle validate -o json) || die "bundle is not valid, or you are not logged in (databricks auth login)"
field() { python3 -c 'import functools,json,sys; print(functools.reduce(lambda d,k: d[k], sys.argv[1].split("."), json.load(sys.stdin)))' "$1" <<<"$config"; }
catalog=$(field variables.catalog.value)
schema=$(field variables.schema.value)
root=$(field workspace.root_path)
demo=$(field bundle.name)
me=$(field workspace.current_user.userName)

# True if it exists, false if it does not. Any other error (auth, network) stops the script.
exists() {
  local out
  if out=$("$@" 2>&1); then return 0; fi
  grep -qiE "does not exist|doesn't exist|not found" <<<"$out" && return 1
  die "$out"
}

# True if the schema exists and you created it with this demo. Stops if it is anyone else's.
owned() {
  exists databricks schemas get "$catalog.$schema" || return 1
  local found
  found=$(databricks schemas get "$catalog.$schema" -o json | python3 -c 'import json,sys; s=json.load(sys.stdin); print((s.get("properties") or {}).get("demo"), s["created_by"])')
  [[ "$found" == "$demo $me" ]] || die "$catalog.$schema was not created by you with this demo, so it is left untouched. Use another: export BUNDLE_VAR_schema=<schema>"
}

run_demo() {
  databricks bundle run demo || die "the run failed. Open the run URL above to see why. ./demo.sh clean removes everything."
}

up() {
  exists databricks catalogs get "$catalog" || die "catalog '$catalog' not found. Use yours: export BUNDLE_VAR_catalog=<catalog>"
  owned || true
  databricks bundle deploy
  run_demo
  echo "Ready: $catalog.$schema"
}

clean() {
  if owned; then
    databricks bundle deploy
    databricks bundle run cleanup
  fi
  databricks bundle destroy --auto-approve
  rm -rf .databricks
  if exists databricks schemas get "$catalog.$schema"; then die "$catalog.$schema is still there"; fi
  if exists databricks workspace get-status "$root"; then die "$root is still there"; fi
  echo "Clean: schema, jobs and files are gone"
}

case "${1:-}" in
  up) up ;;
  clean) clean ;;
  test) up; echo "Second run: the demo must be repeatable"; run_demo; clean; echo "TEST PASSED" ;;
  *) echo "usage: ./demo.sh up|test|clean"; exit 2 ;;
esac
