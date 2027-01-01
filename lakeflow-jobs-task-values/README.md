# Lakeflow Jobs task values on Databricks: pass multi-MB manifests between tasks

[Lakeflow Jobs task values](https://docs.databricks.com/aws/en/jobs/task-values) pass JSON between Python notebook tasks in a job without staging files. In this demo, a supply-chain engineer passes a multi-megabyte shipment manifest from ingest to downstream scoring and audit tasks instead of splitting around the legacy 49,344-byte cap or risking silent `default` fallbacks.

## Why it's a game changer

| Legacy 49,344-byte cap | With 8 MB task values (env v6+ / DBR 19+) |
|---|---|
| Manifests over 49,344 bytes fail to fit in a single task value | Pass up to 8 MB of valid JSON per task value across Python notebook tasks |
| Engineers maintain custom temporary JSON files and cleanup jobs | Values live with the job run and appear in **Task run details → Output** |
| Setting `default` hides renamed tasks or misspelled keys | Omitting `default` raises `ValueError`; `debugValue` keeps interactive runs safe |

```python
# Upstream task (serverless environment version 6+ or DBR 19+)
dbutils.jobs.taskValues.set(key="batch_manifest", value=manifest)

# Downstream task (read values over 10,000 chars)
received = dbutils.jobs.taskValues.get(taskKey="quickstart", key="batch_manifest", debugValue={})
```

## Enable the feature

No workspace feature toggle is documented. Passing up to 8 MB was introduced in the [December 2026 release notes](https://docs.databricks.com/aws/en/release-notes/product/2026/december) and requires [serverless environment version 6](https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/six) or Databricks Runtime 19+ (older versions and clean room tasks stay at 49,344 bytes). Anyone with `CAN_MANAGE` on a job can pin `environment_version: "6"` as in [resources/jobs.yml](resources/jobs.yml). Check the job's **Environment** setting to verify version 6; switch back to an earlier version to revert (values above 49,344 bytes will then raise an error).

## Get started

You need the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install), Python 3, serverless compute, bundle/job creation permissions, and a Unity Catalog catalog where you have `USE CATALOG`, `CREATE SCHEMA`, and `CREATE TABLE`.

```bash
databricks auth login                      # once (or export DATABRICKS_CONFIG_PROFILE=<profile>)
export BUNDLE_VAR_catalog=<your_catalog>   # default: youssef_demo
./demo.sh up                               # deploys the bundle and runs it
```

Sharing a workspace? Set `export BUNDLE_VAR_schema=<your_schema>`. Each notebook maps to one job task:

| Task | Notebook | What it covers |
|---|---|---|
| `setup` | [00_setup](src/00_setup.py) | Schema marker and commented Delta tables |
| `generate_data` | [01_generate_data](src/01_generate_data.py) | 1,200 deterministic shipments across 4 regions |
| `quickstart` | [02_quickstart](src/02_quickstart.py) | Pass a 265 KB manifest (> 5x legacy cap) + compact summary |
| `deep_dive` | [03_deep_dive](src/03_deep_dive.py) | Dynamic ref vs `get()`, fail-loud errors, strict guard, 1.67 MB manifest |

`./demo.sh test` runs deploy, two full job runs, [verification](src/04_verify.py), and cleanup. Inspect task values in the run URL's **Task run details → Output** pane.

## Know before you ship

- Values appear in **Task run details → Output** for anyone who can view the run (never pass secrets or sensitive PII), are capped at 250 values per run, and `set()` is a no-op outside a job.
- `taskValues.set()` / `.get()` require Python notebooks; [dynamic value references](https://docs.databricks.com/aws/en/jobs/task-values#reference) work across other task types up to 10,000 characters.
- Avoid `default` in `.get()` (it hides broken task wiring); use `debugValue` for interactive testing.

## Clean up

```bash
./demo.sh clean
```

Drops the schema, then removes the jobs and files. It refuses to touch a schema that you did not create with this demo.

## Documentation

- [Use task values to pass information between tasks](https://docs.databricks.com/aws/en/jobs/task-values)
- [Serverless environment version 6 release notes](https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/six)
- [December 2026 product release notes](https://docs.databricks.com/aws/en/release-notes/product/2026/december)
