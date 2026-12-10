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


## Streaming Table DML Mode

`replication_config.streaming_table_replication_mode` chooses how a streaming table (ST) is replicated into an existing target ST:

| Value | Behaviour |
|-------|-----------|
| `backing_table_clone` (default) | Unchanged. Deep clones the ST's backing table from the DPM / backup share into the target ST's backing table. Needs the backing-table shares. |
| `dml` | Reads the shared ST directly and writes into the existing target ST with `DELETE` + `INSERT INTO ... SELECT`. No backing-table shares are needed. |

Only streaming-table targets use this setting. Tables whose target is not a streaming table keep their deep clone, including when `dml` and `source: intermediate` are inherited from a catalog or schema: a managed or external table is deep cloned, not failed.

```yaml
replication_config:
  streaming_table_replication_mode: dml
  streaming_table_dml:
    delete_before_insert: true   # default; false = INSERT only
    filter_expression: null      # optional single SQL predicate for DELETE, INSERT and staging; null = whole table
    allow_empty_source: false    # a full replace from an empty source is refused unless true
    use_intermediate: false      # true = stage the shared rows in intermediate_catalog first
    source: shared               # shared (default) | intermediate (replay the staged copy, no share read)
```

The setting inherits through the usual levels (replication group -> catalog -> schema -> table), and each `streaming_table_dml` field merges field by field. The CLI override `--st-replication-mode dml` is the one exception to the usual CLI rule: it is applied at every level that defines a `replication_config`, so it wins over catalog, schema and table values.

Pre-checks run before the first DML statement. A failed check records a `failed` RunResult with `details.phase = "precheck"`, and nothing in the target changes:
- the source (shared ST) is readable, and `filter_expression` resolves on it (`SELECT * FROM <table> WHERE (<filter>) LIMIT 0`, analysed only, no rows read);
- the target exists and is a `STREAMING_TABLE` (a materialized view, a managed table or a missing target all fail; the target is never created or replaced);
- the source and target column lists match (names, case-insensitive; order does not matter). `enforce_schema` has no effect in this mode: a mismatch always fails;
- column types are identical (type strings, case-insensitive; no implicit casts), and a nullable source column is not written into a `NOT NULL` target column;
- for a full replace (no `filter_expression`), the table the INSERT reads has at least one row (`SELECT 1 FROM <table> LIMIT 1`): the staged copy with `use_intermediate`, probed right before the DELETE. The shared source is also probed before staging, so an empty source never overwrites a good copy. An empty source is refused unless `allow_empty_source: true`, because the DELETE would otherwise empty the target and the run would still report success;
- `filter_expression` resolves on the target. Before that, the filter must be a single predicate: `;`, unbalanced parentheses, and top-level `UNION` / `INTERSECT` / `EXCEPT` / `LIMIT` / `ORDER` are rejected at config load (the tokenizer ignores those characters inside string literals and comments);
- The filter is trusted SQL. It may contain subqueries that read other tables, which run with the replicator's permissions.
- no target column is `GENERATED ALWAYS AS IDENTITY` (Delta rejects explicit values for those, see below).

What runs, in order (each step's SQL is recorded in `details.statements`):
1. `use_intermediate: true`: `CREATE OR REPLACE TABLE <intermediate_catalog>.<schema>.<table> AS SELECT <cols> FROM <shared ST> [WHERE (<filter>)]`.
2. `delete_before_insert: true`: `DELETE FROM <target ST> [WHERE (<filter>)]`.
3. `INSERT INTO <target ST> (<cols>) SELECT <cols> FROM <shared ST | intermediate table> [WHERE (<filter>)]`.

Steps 2 and 3 run as one retried unit. Re-running the pair converges: a full or filtered replace gives the same result however many times it runs, and the INSERT is always last. Insert-only runs (`delete_before_insert: false`) are not retried at all (one attempt): a committed INSERT whose client-side call raised would otherwise be inserted again.

Without `use_intermediate`, the shared ST is read by the INSERT after the DELETE has committed. A slow or failing share read therefore leaves the target without the replaced rows. For full replaces, `use_intermediate: true` reads and stages the shared ST before anything is deleted; that is the recommended setting.

Recorded in the RunResult `details` and so in the audit table (`details` JSON): `replication_mode`, `delete_before_insert`, `delete_committed`, `filter_expression`, `use_intermediate`, `source`, `allow_empty_source`, `intermediate_table` (only when used), `statements`, `deleted_rows`, `inserted_rows`, `target_rows` (count after the run), `count_check` (`match` / `mismatch` / null; a full replace compares `target_rows` with `inserted_rows`, a mismatch is logged as a warning and does not fail the run), `target_version` and `target_operation` (latest Delta commit of the target after the run), and for staged or replayed runs `intermediate_version` and `intermediate_rows`. `phase` shows how far the run got (`precheck`, `stage`, `dml`, `done`). Commit lookups are best effort: if the history cannot be read, the version is recorded as null and the run still counts as successful.

On a failed run after the DELETE committed, `delete_committed` is true, `deleted_rows` is set, `target_state` says the target may be missing the replaced rows, and `error_message` repeats that. Re-run the replication to restore them. Failures before the DELETE leave `delete_committed` false. If the DELETE's client call raised, the run compares the target's latest commit with the one read before the DELETE: a newer commit records `true`, the same commit records `false`, and an unreadable history records `unknown`, with `target_state` saying the outcome could not be verified. It is never reported as unchanged.

### Intermediate copy and replay
With `use_intermediate: true` the shared ST is read once into `<intermediate_catalog>.<schema>.<table>`, a plain Delta table that no pipeline owns, and the target is loaded from that copy. A later run with `source: intermediate` re-loads the target from the copy without reading the share or the source workspace. This is how the target is backfilled again after a target full refresh (see below).

- Retention: the copy holds the data until it is dropped or overwritten. `VACUUM` and the table's retention settings limit time travel on it.
- Cost: it is a second full copy of the data.
- Access: it holds a full copy of the source data, so grant access to the intermediate catalog the same way you grant it to the target.
- A replay needs the intermediate table to exist (pre-check `does not exist` otherwise), and its column names and types must match the target. Nullability is not compared on a replay: the staged copy is a CTAS, which drops NOT NULL. Staging already checked the shared source's nullability against the target, and Delta enforces NOT NULL on the INSERT.
- A replay (`source: intermediate`) never reads the shared table, so it works after the source is decommissioned or the share is revoked. A replayed streaming table is routed before any check on the share, and its explicit schema is kept even when the shared catalog is missing. A replayed table whose target is not a streaming table needs its source to be visible: otherwise its run fails with a `not visible` error instead of being skipped. Without an explicit `tables` list, a schema's table listing reads the shared catalog, so that run fails loudly rather than replaying.
- `intermediate_version` on a replay is the intermediate table's latest commit at replay time, which is the copy the replay reads. It is not the version of the share that was staged, so check the intermediate table's history if you need that.

### Warnings

- **Two commits, not one.** `DELETE` and `INSERT` are separate Delta commits. Until the INSERT commits, the target is missing the replaced rows. A failure between them (for example a type or NOT NULL violation, a share read that fails or times out during the INSERT, or a revoked share) leaves the target short until a re-run succeeds; the run records this (see `delete_committed` above). The pre-checks catch type and nullability mismatches before the DELETE, not every constraint. Use `use_intermediate: true` for full replaces and `filter_expression` to limit how many rows are exposed.
- **Downstream streaming readers.** A `DELETE` on the target ST is a data-changing commit. Downstream streaming queries that read the target ST fail on it unless they set `skipChangeCommits`. Because a re-run or replay re-inserts the same rows, those readers can also see rows they already processed. INSERT-only commits are safe. Materialized views that read the target are expected to be unaffected (not tested here). Add `skipChangeCommits` to every streaming reader of a target ST before you enable `delete_before_insert`.
- **Target pipeline full refresh.** A full refresh of the target ST's pipeline truncates it and re-reads only what the pipeline's own source holds, so the replicated rows are lost. After a full refresh, run again with `source: intermediate` (no share read) or `source: shared`. Whether a plain (non-full) pipeline update keeps the replicated rows is not covered by this mode's tests.
- **Non-deterministic filters.** A filter such as `current_date()`, `rand()` or a time-dependent expression is evaluated separately by the DELETE and the INSERT, and can select different rows each time. Use deterministic predicates.
- **Large shared STs.** A shared ST without direct data access does not support `LIMIT` or predicate pushdown, and results are fully materialized. The pre-checks only analyse the plan, but the INSERT reads the whole shared ST (or the filtered part) through the share. Measure the read cost before you run it on a large ST.
- **`delete_before_insert: false`** only appends. Re-running it duplicates the rows that are already in the target. Use it only when the target is meant to receive new rows only. Such runs are not retried.
- **Identity columns.** A `GENERATED ALWAYS AS IDENTITY` column rejects explicit values on INSERT (`DELTA_IDENTITY_COLUMNS_EXPLICIT_INSERT_NOT_SUPPORTED`). The pre-check refuses such targets before any DELETE runs, so the target is not emptied. Generated (computed) columns accept the values the source already has, because they match their expression.
- **Permissions.** The run needs a principal that can modify the target ST: the owner or a metastore admin, the same rule as the backing-table path.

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
| replication_config.streaming_table_replication_mode | --st-replication-mode (applied at every level that defines replication_config)

**Note:** CLI arg only overrides at replication group level, catalog/schema/table level config still take precedence. Exception: `--st-replication-mode` is applied at every level that defines a `replication_config`, so it overrides catalog, schema and table values too.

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