## Configuration Inheritance

Configurations can be defined at different level within the yaml file, child object will inherit all configs from its parent but can override by defining different config value at child level. Dictionary type config will be merged from child to parent recursively, but List type config will be completed replaced.

The hierararchical inheritance follows the following sequence: Replication Group -> Catalog -> Schema -> Table


```yaml
# replication level 
table_types: ["managed","external"]
reconciliation_config:
  enabled: true
  missing_data_check: false.  # by default, apply to all catalogs

target_catalogs:
  # catalog level  
  - catalog_name: "catalog_1"
    reconciliation_config:
      missing_data_check: true # override at catalog level, true for to all schemas
    target_schemas:
      # schema_level  
      - schema_name: "bonze_1"    
        reconciliation_config:
          missing_data_check: false   # override at schema level, false for to all tables
      # schema_level  
      - schema_name: "silver_1"   # no override at schema level, true for to all tables
        tables:
          # table level
          - table_name: "table_1"
            reconciliation_config:
              missing_data_check: false     # override at table level, false for table_1
          # table level
          - table_name: "table_2"         # no override at schema level, true for table_2   
  - catalog_name: "catalog_2"        # missing_data_check no override at catalog level, false for all tables 
    table_types: ["streaming_table"]   # table_types override at catalog level, streaming_table for all tables (replace table_type list at replication group level)
```

#### Config Availability Levels
Table below shows which configs are available to be defined at each hierarchy level.
| Config Group Name | Replication Group Level | Catalog Level | Schema Level | Table Level |
|-------------|-----------|-------------|-------------|-------------|
| audit_config| YES |  |
| logging | YES
| storage_credential_config | YES |  |
| cloud_url_mapping | YES |  
| external_location_config | YES | 
| target_catalogs | YES  
| uc_object_types | YES | YES |YES |
| table_types | YES | YES |YES |
| volume_types | YES | YES |YES |
| backup_config | YES | YES |YES |
| replication_config| YES | YES |YES |YES |
| reconciliation_config| YES | YES |YES |YES |
| concurrency | YES | YES |YES |YES |
| retry | YES | YES |YES |YES |


## Predictive Optimization Check

Predictive optimization (PO) runs background `OPTIMIZE` / `VACUUM` on tables. If PO is enabled on an existing target table that the replicator deep clones into, those rewrites change the target's files and Delta versions underneath the clone, which can cause concurrent-write conflicts and version drift on repeat/incremental clones.

Set `replication_config.predictive_optimization_check` (default `off`; the check costs one `tables.get` call, about 0.2 s, per existing target table) at any config level:

| Value | Behaviour |
|-------|-----------|
| `off` | No check. |
| `warn` | Logs a warning and records the check in the table's RunResult `details.predictive_optimization`. The table is still cloned. |
| `fail` | Skips the table. Its RunResult is `failed` with `error_message` starting `PO_ENABLED_ON_TARGET`. |

How the check works:
- Runs only when the target table already exists. Before the clone, the replicator calls `tables.get` on the target workspace and reads `effective_predictive_optimization_flag`. The flag is resolved server-side through catalog -> schema -> table inheritance, so `inherited_from_name` / `inherited_from_type` show where ENABLE came from.
- Only a confirmed `ENABLE` on a `MANAGED` target warns or blocks. `DISABLE`, `INHERIT`, external / streaming / view targets, and missing targets are not acted on.
- Fail-open: an API error or an unreadable flag continues the replication and logs at debug level.
- Not in scope: the replicator does not change PO settings on existing target catalogs / schemas / tables. PO is only disabled on catalogs and schemas the replicator creates (`replicate_enable_predictive_optimization`).

```yaml
replication_config:
  predictive_optimization_check: fail   # skip tables whose existing managed target has PO enabled
```


## Replication Group Configuration Override
Replication group level configs can be overriden by <a href=../configs/environments.yaml>environments.yaml</a> and CLI arguments (see blow). CLI takes precedence over environments.yaml, which takes precedence over replication group.


### Environments.yaml Override
All replication group level configs can be defined in <a href=../configs/environments.yaml>environments.yaml</a>, which is used defined connections and env specific configs. environments.yaml takes precedence over replication group level. Similar to config inheritance, dictionary type config will be merged from environments.yaml to replication group recursively, but List type config will be completed replaced.

### CLI Override
Some replication group level configs can be overriden/provided by CLI args.
| Config Group Name | CLI argument Name 
|-------------|-----------|
| logging.level | --logging-level 
| target_catalogs | --target-catalogs, --target-schemas,--target-tables,--target-volumes,--schema-table-filter-expression 
| uc_object_types |  --uc-object-types
| table_types | --table-types
| volume_types | --volume-types
| replication_config.max_concurrent_copies | --volume-max-concurrent-copies
| replication_config.delete_and_reload | --volume-delete-and-reload
| replication_config.delete_checkpoint |  --volume-delete-and-reload
| replication_config.folder_path |  --volume-folder-path
| replication_config.autoloader_options | --volume-autoloader-options
| replication_config.streaming_timeout_seconds | --volume-streaming-timeout-secs

**Note:** CLI arg only overrides at replication group level, catalog/schema/table level config still take precedence

## Substitutes
The following substitutes are available in yaml config. Scope defines where the substitution will take place. e.g. {{schema_name}} will only be substitute within the schema being processed, i.e. scope=Schema, so any schema level or table level config can use it
| Substitute Name | Substituted By | Scope
|-------------|-----------|-----------|
| {{source_name}} | source_databricks_connect_config.name | Replication Group
| {{target_name}} | target_databricks_connect_config.name | Replication Group
| {{catalog_name}}|  target catalog name being processed | Catalog
| {{schema_name}} |  target schema name being processed | Schema
| {{table_name}} | target table name being processed | Table

Below is an example:
```yaml
table_types: ["external", "managed"]
backup_config:
  enabled: true
  share_name: "{{catalog_name}}_share"
replication_config:
  enabled: true
  source_catalog: "{{catalog_name}}_share_{{source_name}}"
reconciliation_config:
  enabled: true
  source_catalog: "{{catalog_name}}_share_{{source_name}}"

target_catalogs:
  - catalog_name: "aaron_replication"
    target_schemas:
      - schema_name: "bronze_1"
        tables:
          - table_name: "{{schema_name}}_managed_table_1"
          - table_name: "{{schema_name}}_managed_table_2"
          - table_name: "external_table_1"
            replication_config:
          - table_name: "file_6"
      - schema_name: "{{catalog_name}}_silver_1"
```


## Size-Aware Scheduling

By default, tables are dispatched in the order they are listed onto `concurrency.max_workers` threads. On estates with a few very large tables and many small ones, large tables that start late extend the run. Two optional settings under `concurrency` change dispatch. Both are off by default, and with both off the run is unchanged.

| Option | Default | Behaviour |
|--------|---------|-----------|
| `largest_first` | `false` | Dispatch tables by `sizeInBytes`, largest first (LPT). Tables with an unknown size run last, in listed order. |
| `size_buckets` | none | Weighted admission. A table occupies `weight` of the `max_workers` slots while it runs. `max_concurrent` caps how many tables from one bucket run at once. Small tables fill the slots a capped bucket leaves free. |
| `skip_size_probe` | `false` | Never run the size probe (no `DESCRIBE DETAIL`). Disables `largest_first` and `size_buckets`, so dispatch is in listed order. |
| `size_probe_timeout_seconds` | `300` | Total deadline for the size probe. Tables not probed in time are treated as unknown size. |

How it works:
- The probe runs `DESCRIBE DETAIL` once per table, in parallel on `max_workers` threads, before any table is dispatched. It reads `sizeInBytes`, `numFiles` and `format`. A per-table failure (for example a view, or a table the probe cannot read) is logged at debug and leaves that table's size unknown. It never fails the run.
- The probe has a total deadline, `size_probe_timeout_seconds` (default `300`). Tables not probed by then are treated as unknown size. The deadline covers queued tables too, so a very large catalog can run out of time without anything hanging; a warning gives the count. A hung `DESCRIBE DETAIL` cannot be cancelled, so probes run on daemon threads: dispatch continues and a hung probe cannot keep the process alive.
- Ordering and admission apply where tables are dispatched. With `process_schemas_in_serial: false` (default) that is catalog-wide. With `true` it is per schema.
- Admission order (`size_buckets`), applied in list order on each pass:
  1. A table whose bucket is already at `max_concurrent` is skipped, so the tables behind it can still start.
  2. A table whose bucket has room but whose `weight` does not fit the free `max_workers` slots stops the pass. No later table starts until it does, so freed slots accumulate for it instead of being taken by lighter tables. Slots are idle only while that table waits for its weight.
  3. A table whose weight is at most `max_workers` starts when it fits.
- A table whose total weight is above `max_workers` runs alone. Config validation rejects a bucket `weight` above `max_workers`. A merged config that skipped validation is clamped to `max_workers` at dispatch, with one warning logged.
- Bucket membership is by `sizeInBytes`: a table falls in the first bucket whose `max_bytes` is at least its size. Tables above every bounded bucket with no catch-all, and tables with unknown size, have no bucket: weight 1, no cap.
- Config validation rejects duplicate bucket names, `max_bytes` that does not increase, a catch-all bucket that is not last, and weights above `max_workers`.
- Dispatch decisions are logged at debug as `dispatch i/N <table> size=... bucket=... weight=... running_weight=.../max_workers bucket_running={...}`.

Not included: fanning tables out over multiple compute resources (job runs or serverless chunks). That is a separate design.

```yaml
concurrency:
  max_workers: 8
  largest_first: true
  size_buckets:
    - name: "S"
      max_bytes: 1073741824     # up to 1 GiB
      weight: 1
    - name: "XL"
      weight: 4
      max_concurrent: 1
```

The size probe is also available as a reusable module, `data_replication.size_probe` (`probe_table_sizes`, `classify_size`). It does not reuse `DatabricksOperations.describe_table_detail`, which runs an extra `DESCRIBE EXTENDED` per table.

## Generating Configs (`generate-config`)

`data-replicator generate-config` profiles the source tables in scope and writes one replication config per group, sized for the estate. Use it instead of hand-splitting catalogs and schemas into runs.

```bash
data-replicator generate-config configs/cross_metastore/all_tables_defaults.yaml \
  --target-catalogs cat1,cat2 \
  --output-dir configs/generated/ \
  --max-group-size-gb 2000 --max-group-tables 500 \
  [--target-schemas s1,s2] [--table-types managed,external,streaming_table] \
  [--skip-size-probe] [--emit-job-yaml [--job-sequential]] [--dry-run]
```

The subcommand is dispatched before the replication parser. Making it a real argparse subcommand would turn the config file into a subcommand argument and break `data-replicator <config.yaml> ...`.

**Inputs.** The template supplies everything that is not sized: audit, cloud URL mapping, replication/reconciliation toggles, UC object types and table types, and per-catalog settings. Connections come from `environments.yaml` (`-env`, `--env-path`, `--profile` for the source). Pass `--env-path` explicitly: without it, `environments.yaml` is looked up from the template's location, and a job built from a different directory may not find it. Generated files do not contain connection settings, so they stay environment-agnostic. Scope flags (`-tc`, `-ts`, `-tb`, `-tfe`, `-tt`) work as they do for a run.

**Profiling (read-only).** The scope is the same SQL the replicator builds (`data_replication.scope`, shared with `BaseProvider`), evaluated once per catalog against `information_schema.tables`. Sizes come from the #42 probe (`probe_table_sizes`, `DESCRIBE DETAIL`, `--probe-workers` in parallel). Views are not probed. A table whose probe fails is kept, counted by table count, and listed in the summary as unsized. The source catalog is the catalog's own name, or the template's explicit `source_catalog`.

**Grouping.**
- XL tables (above the third size threshold, default 1 TiB) each get their own group.
- Streaming tables and materialized views (DLT-backed) are packed into separate groups.
- Standard tables are bin-packed (first-fit decreasing) by size, capped by `--max-group-size-gb` and `--max-group-tables`. A schema stays together when it fits; otherwise its tables are packed individually. A single table larger than the caps is alone and flagged `over cap`.
- Size buckets: `--size-thresholds-gb S,M,L` (default `10,100,1024`) define S, M, L and XL (above L).

**Derived settings per group** (the template's values for these keys are replaced):

| Setting | Rule |
|---|---|
| `concurrency.max_workers` | `ceil(tables / 4)`, capped by `--max-workers-cap` (default 32). XL groups 1. Streaming groups at most 4. Groups with L/XL tables at most 4. |
| `concurrency.timeout_seconds` | 1800, or for sized groups `2 x largest table / 100 MiB/s` if larger (assumed throughput, not measured). |
| `concurrency.largest_first` | true for sized groups with more than one table. |
| `concurrency.size_buckets` | the S/M/L/XL buckets, only when a multi-table group holds L or XL tables (XL has `max_concurrent: 1`). |
| `concurrency.skip_size_probe` | true when generated with `--skip-size-probe`. |
| `retry` | standard 3 attempts / 5 s; streaming 3 / 30 s; XL 5 / 30 s. |

The keys in this table replace the template's values. Other `concurrency` keys (for example `parallel_table_filter`) are copied from the template. The template's `retry` is replaced in every group.

**Scope in the generated files.** A standard group that holds a whole schema lists the schema and `exclude_tables` for its XL and streaming tables. Otherwise the group lists its tables explicitly. Explicit lists are used whenever the effective config narrows tables: a schema-level `tables`, `exclude_tables` or `table_filter_expression` (from the template or from `-ts`/`-tb`), or a catalog-level `schema_table_filter_expression` (from the template or `-tfe`). Whole-schema entries would otherwise mean something different at run time.

**Outputs** (in `--output-dir`, default `configs/generated`):
- `<catalog>__group_NN_<kind>.yaml`, one per group, numbered in suggested run order (XL and largest first, streaming last). Every file is validated before anything is written: environment merge, then the Pydantic models. If any group is invalid, nothing is written.
- `generate_config_summary.md` and `generate_config_summary.csv`: per group, table count, total size, largest table, bucket histogram, derived settings, flags; plus unsized tables and notes.
- `data_replication_generated.job.yml` with `--emit-job-yaml`: a DAB job with one `spark_python_task` per group (parallel, or chained with `--job-sequential`), based on `resources/data_replication.job.yml`. Paths are relative to the bundle root, so run from there.
- `--dry-run`: prints the same summary to stdout and writes nothing.
- `--skip-size-probe`: no `DESCRIBE DETAIL`. Groups are packed by table count and type only. There is no XL isolation, and generated groups disable size-aware scheduling.

**Limits.** Volumes are not counted. Re-profiling and diffing against earlier output, cost estimates, and splitting a single table are out of scope.

**Known differences from a run.**
- Table types: a non-empty catalog-level `uc_object_types` replaces `table_types`, as in `BaseProvider._get_tables`. Profiling applies the same rule for catalog-level `uc_object_types`. Schema-level `uc_object_types` are not applied when profiling, so a template that relies on them can over-count tables in the summary. The generated groups still run with the template's settings.
- Schema-level `table_filter_expression` is evaluated against `information_schema.tables` columns (`table_name`, `table_schema`) when profiling. At run time the replicator evaluates it against `SHOW TABLES` columns (`tableName`), so the same expression can select different tables. Profiling writes explicit `tables:` lists for these schemas, so the generated groups list exactly the profiled tables. If you rely on this expression, check the summary's table list against a real run.
- `--clean` removes only previous files named `<catalog>__group_NN_<kind>.yaml` in `--output-dir`. Files are written to a staging directory and moved into place, so a failure while writing leaves the previous set intact.
- `--environment` and `--env-path` are passed to every job task, and job paths are relative to the bundle root. A path outside the bundle root is warned about, because the job task would not find the file.
