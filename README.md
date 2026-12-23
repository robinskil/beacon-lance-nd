# beacon-lance-nd

A [Beacon](https://github.com/maris-development/beacon) plugin that reads [lance-nd](https://github.com/robinskil/lance-nd) tables.
The plugin adds the table type `lance_nd`.
Beacon reads each lance-nd row as flat rows: one flat row for each cell of the row grid.

## Install the plugin

An admin installs the plugin from a GitHub release:

```sql
INSTALL lance_nd FROM 'github:robinskil/beacon-lance-nd@v0.4.1'
```

`BEACON_PLUGINS=lance_nd=github:robinskil/beacon-lance-nd@v0.4.1` installs the plugin at server start.
Versions 0.3.0, 0.3.1, 0.4.0 and 0.4.1 need Beacon 2.1.0 or later. Versions 0.2.0 and 0.2.1 need Beacon 2.1.0-rc4 or later. Version 0.1.0 needs Beacon 2.1.0-rc2.
`SELECT * FROM beacon.system.plugins` shows the installed plugins. `UNINSTALL lance_nd` removes the plugin.

## Read a lance-nd table

```sql
CREATE EXTERNAL TABLE obs STORED AS lance_nd LOCATION 'obs.lance';
SELECT time, lat, sst, "sst.units" FROM obs WHERE ".id" = 'a' AND sst > 290;
```

### Locations

`LOCATION` is the URI of the lance-nd table. Beacon resolves it, with the same rule as for its own table types.

| Store | `LOCATION` |
| --- | --- |
| Datasets store of Beacon | `obs.lance`, `/obs.lance` or `datasets://obs.lance`. Each form is a path in the datasets store, for example `/beacon/data/datasets/obs.lance`. |
| Local datasets directory | `file:///obs.lance`. A Beacon with an S3 datasets store refuses this form. |
| Amazon S3, or a store that is compatible with S3, such as MinIO | `s3://bucket/path/obs.lance` |
| Azure Blob Storage | `az://container/path/obs.lance` |
| Google Cloud Storage | `gs://bucket/path/obs.lance` |

An absolute path is also a path in the datasets store. Do not use the full path on the disk of the server.

Lance reads the datasets store itself, not through Beacon. For an S3 datasets store, Lance gets the credentials from `OPTIONS` or from the environment, not from Beacon.

Each `OPTIONS` key, except `partitions`, `widen_types`, `type_widening_on_conflict`, `metadata_cache_mb`, `read_ahead`, `batch_rows`, `skip_unbroadcastable` and `statistics_columns`, goes to Lance as a storage option.
If a key is not in `OPTIONS`, Lance reads it from the environment variables of the Beacon server: `AWS_*`, `AZURE_*` and `GOOGLE_*`.
Use environment variables for secrets. Then the keys are not in the SQL text.

Amazon S3, with the credentials in the environment:

```sql
CREATE EXTERNAL TABLE obs STORED AS lance_nd LOCATION 's3://my-bucket/obs.lance'
OPTIONS ('aws_region' 'eu-west-1');
```

MinIO, or another store that is compatible with S3:

```sql
CREATE EXTERNAL TABLE obs STORED AS lance_nd LOCATION 's3://my-bucket/obs.lance'
OPTIONS (
  'aws_endpoint' 'http://minio:9000',
  'aws_allow_http' 'true',
  'aws_region' 'us-east-1',
  'aws_access_key_id' 'minio',
  'aws_secret_access_key' 'minio-secret'
);
```

Azure Blob Storage:

```sql
CREATE EXTERNAL TABLE obs STORED AS lance_nd LOCATION 'az://my-container/obs.lance'
OPTIONS ('azure_storage_account_name' 'myaccount');
```

Google Cloud Storage, with a service account key file:

```sql
CREATE EXTERNAL TABLE obs STORED AS lance_nd LOCATION 'gs://my-bucket/obs.lance'
OPTIONS ('google_service_account' '/secrets/service-account.json');
```

Frequent keys:

| Store | Keys |
| --- | --- |
| Amazon S3 | `aws_region`, `aws_endpoint`, `aws_access_key_id`, `aws_secret_access_key`, `aws_session_token`, `aws_allow_http` |
| Azure | `azure_storage_account_name`, `azure_storage_account_key`, `azure_storage_sas_key` |
| Google Cloud Storage | `google_service_account` (a key file), `google_service_account_key` (the JSON key) |
| All stores | `timeout`, `connect_timeout`, `client_max_retries` |

See [object_store](https://docs.rs/object_store/0.13.2/object_store/) for all keys.

### Shards

A wildcard in the last path segment of `LOCATION` reads many lance-nd tables as one table. Each matching table is a shard.

```sql
-- Each directory in the folder argo of the datasets store that ends in .lance is a shard.
CREATE EXTERNAL TABLE argo STORED AS lance_nd LOCATION 'argo/*.lance';

-- Object stores work the same. The storage options apply to the listing and to each shard.
CREATE EXTERNAL TABLE argo STORED AS lance_nd LOCATION 's3://bucket/argo/dac_*.lance'
OPTIONS ('aws_region' 'eu-west-1');

-- __shard is the last path segment of the shard.
SELECT "__shard", count(*) AS datasets FROM argo GROUP BY 1;

-- A filter on __shard alone selects shards. The scan does not open the other shards.
SELECT avg("TEMP") FROM argo
WHERE "__shard" IN ('aoml.lance', 'coriolis.lance') AND "PRES" < 100;
```

`*` matches any run of characters, also none. `?` matches one character.
Shards let each writer write its own table, for example one table for each data center, with no commit conflicts.

| Case | Behavior |
| --- | --- |
| `LOCATION` without `*` or `?` | One table. No `__shard` column. |
| `*` or `?` in a segment before the last | `CREATE` fails. A wildcard is allowed in the last path segment only. |
| No entry matches | `CREATE` fails. |
| An entry matches but is not a lance-nd table | `CREATE` fails and names that entry. |
| A column in some shards only | The column is in the table. It is null for the rows of the other shards. |
| Same column name with different types in two shards | `CREATE` fails and names the column, both shards and both types. With `widen_types`, the column gets one wider type when a wider type exists. With `type_widening_on_conflict`, the column also keeps its first type when no wider type exists. See below. |
| A variable named `__shard` in a shard | `CREATE` fails. `__shard` is reserved in a sharded table. |
| A filter uses a column that a shard does not have | That filter does not go to Lance for that shard. Beacon applies it on the flat rows. |
| A shard is gone after `CREATE` | A query that reads the shard fails and names it. |
| `partitions` option | The plugin divides the fragments of all shards between the partitions. |

#### Different types in shards

By default, a column must have the same type in each shard. Set `widen_types` to read a column with different types as one wider type. The wider type holds each value with no loss.

```sql
CREATE EXTERNAL TABLE argo STORED AS lance_nd LOCATION 'argo/*.lance'
OPTIONS ('widen_types' 'true');
```

| Types in the shards | Type in the table |
| --- | --- |
| Two signed integers, or two unsigned integers | The wider type, for example `Int32` and `Int64` give `Int64`. |
| A signed and an unsigned integer | The smallest signed type that holds both, for example `UInt8` and `Int8` give `Int16`. `UInt64` with a signed type fails. |
| Two floats | The wider float, for example `Float32` and `Float64` give `Float64`. |
| An integer of at most 32 bits and a float | `Float64`. |
| `Utf8`, `LargeUtf8` and `Utf8View` | `Utf8`. |
| Timestamps with the same time zone and different units | The finer unit, for example seconds and nanoseconds give nanoseconds. |
| All other pairs, for example a 64-bit integer and a float, two time zones, or a number and a string | `CREATE` fails. |

The plugin casts each value to the table type when it reads it. Filters still go to Lance for each shard.
A nanosecond timestamp holds the years 1677 to 2262 only. A value in seconds outside that range gives an error when the plugin reads it.

#### Keep the first type

Set `type_widening_on_conflict` to `take_first` to read each column with different types. The plugin then applies these rules to a column:

1. If a wider type exists, the column gets the wider type, as with `widen_types`.
2. If no wider type exists, the column keeps the type that it has at that time. This is the type of the first shard, or the wider type of the shards before.

The shards are in the order of their names.

```sql
CREATE EXTERNAL TABLE argo STORED AS lance_nd LOCATION 'argo/*.lance'
OPTIONS ('type_widening_on_conflict' 'take_first');
```

The plugin reads a shard with a different type as follows:

| Type in the shard | Result for the rows of that shard |
| --- | --- |
| A type whose values the table type holds with no loss, for example `Float32` in a `Float64` column | The values, as the table type. |
| A type that Arrow can cast to the table type, for example text in a `Float64` column | The result of the safe Arrow cast. A value with no cast result is null, for example the text `warm`. |
| A type that Arrow cannot cast to the table type, for example a timestamp in a `Boolean` column | Null. The plugin does not read the column from that shard. |

- A filter on a column that keeps its first type does not go to Lance for a shard with a different type. Beacon applies the filter on the flat rows.
- A variable that reads as null does not add its dimensions to the grid of a row.
- `keep_first` is a second name for `take_first`. Beacon uses this name for its own table types.
- The plugin does not have the option `type_widening`.

### Columns

The plugin reads the columns from the table. Do not give a column list.

| Column | Source | Value on each flat row |
| --- | --- | --- |
| One column for each variable | The `nd_arrow.array` columns of the table | The value of the variable at the cell. |
| `var.key` for each attribute of a variable, for example `sst.units` | The `attrs` of the variable | The value of the attribute. The value is the same on all flat rows of one lance-nd row. |
| `.key` for each global attribute, for example `.id` | The children of `__global_attrs__` | The value of the attribute. The value is the same on all flat rows of one lance-nd row. |

These names are the same as the names of the Beacon NetCDF, Zarr and HDF5 readers.
Put quotes around an attribute column in SQL: `"sst.units"` and `".id"`. Without quotes, SQL reads `sst.units` as column `units` of table `sst`.

Rules:

- The variables of the query set the grid of each lance-nd row. The grid is the dimensions of one selected variable. The dimensions of each other selected variable must be in that grid. For example, `SELECT time, lat, sst` with `sst(time, lat)` gives one flat row for each value of `sst`, and `time` and `lat` repeat.
- If no selected variable holds the dimensions of all other selected variables, the query fails. For example, `PRES(N_PROF, N_LEVELS)` and `PARAMETER(N_PROF, N_CALIB, N_PARAM)` have no common grid. The error names the dimension sets of the selected variables. So `SELECT *` fails on a table with variables of different grids.
- An attribute column, for example `"sst.units"`, does not add the dimensions of its variable to the grid.
- A query that selects only attributes gives one flat row for each lance-nd row. So `SELECT count(".id") FROM obs` counts the lance-nd rows that have the attribute `id`.
- A query must read one column of the table or more. `SELECT count(*) FROM obs` with no filter reads no column and is an error. Use `count(<column>)`.
- A selected variable that a row does not have is null on all flat rows of that row. Its attributes are null too.
- The plugin does not read `__stats__`.

### Examples

Select the values of a variable with its unit:

```sql
SELECT time, lat, lon, sst, "sst.units" FROM obs;
```

Select the rows of one lance-nd row, with a global attribute:

```sql
SELECT * FROM obs WHERE ".id" = 'a';
```

Show the units of each variable:

```sql
SELECT DISTINCT "sst.units", "temperature.units" FROM obs;
```

Count the values of `sst` in each dataset:

```sql
SELECT ".id", count(sst) FROM obs GROUP BY ".id";
```

Average the temperature per 1° cell for one area, one time range and one pressure range:

```sql
SELECT floor("LATITUDE") AS lat, floor("LONGITUDE") AS lon, avg("TEMP") AS mean_temp
FROM argo
WHERE "LATITUDE" BETWEEN 20 AND 30 AND "LONGITUDE" BETWEEN -98 AND -80
  AND "JULD" >= TIMESTAMP '2010-01-01' AND "JULD" < TIMESTAMP '2016-01-01'
  AND "PRES" BETWEEN 0 AND 100 AND "TEMP_QC" = '1'
GROUP BY 1, 2;
```

Filter on a variable attribute. The filter goes to Lance, so Lance reads only the rows with this unit:

```sql
SELECT avg(sst) FROM obs WHERE "sst.units" = 'K';
```

### Filters

Beacon gives each filter to Lance when the filter uses only these parts:

- Columns: variables, attributes of variables and global attributes.
- Operators: `=`, `<>`, `<`, `<=`, `>`, `>=`, `AND`, `OR`, `NOT`, `IN`, `BETWEEN`, `LIKE`, `IS NULL`, `IS NOT NULL` and `CAST`.
- Values: literals, for example strings, numbers, booleans and times.

A filter with other parts, for example a function or arithmetic, runs in Beacon only.

Lance keeps or skips full lance-nd rows:

- A part on attributes is exact. All flat rows of one lance-nd row have the same attribute values.
- A part on variables uses the stats of the table. Lance skips a lance-nd row when the stats show that no value of the row matches. Lance also skips a lance-nd row without the variable.
- A part on variables without a stats form keeps all lance-nd rows. A table without stats has no stats form.
- The parts combine with `AND`, `OR` and `NOT`, also when one filter has attributes and variables:

```sql
-- Lance reads the lance-nd rows of dataset 'a', and the lance-nd rows with a maximum sst above 290.
SELECT * FROM obs WHERE ".id" = 'a' OR sst > 290;
```

The stats are the minimum and maximum value of each variable in each lance-nd row.
lance-nd writes stats when you set `WriteOptions { stats: true, .. }` on a new table.
These variable filters use the stats: `=`, `<`, `<=`, `>`, `>=`, `BETWEEN` and `IN`, with number, string and time values.
`IS NOT NULL` on a variable uses the stats to skip each lance-nd row without that variable.

The plugin also keeps the lowest minimum and the highest maximum of each Lance fragment in memory.
The first query with a filter on a variable reads the stats of that variable in each fragment.
Each later query skips a fragment whose range does not match the filter, and Lance does not open the files of that fragment.
This helps most when each fragment holds a narrow range, for example rows written in time order.
`DROP TABLE` frees this memory.

### Statistics table

The option `statistics_columns` gives a list of table columns, with `,` between the names.
`CREATE` then reads a statistics table for each shard and keeps it in memory.
The statistics table has one row for each lance-nd row: its row address, and the value of each listed column.

- A variable gives the minimum and the maximum of each lance-nd row. The table must have stats.
- An attribute gives its value. The attribute must have a scalar type, for example a string, a number or a time.

A query evaluates the parts of its filter that the listed columns cover on the statistics table.
Lance then reads only the lance-nd rows that can match, by row address, and opens only the fragments of those rows.
A query whose filter has no covered part reads the table as without the option.

```sql
CREATE EXTERNAL TABLE obs STORED AS lance_nd LOCATION 'obs/part_*.lance'
OPTIONS ('statistics_columns' 'TIME, LATITUDE, LONGITUDE, .platformCode');
```

- `CREATE` reads the listed columns of all lance-nd rows, so `CREATE` takes longer. A later query reads only the rows of a new or changed fragment.
- The read opens each data file, so Lance keeps the metadata of each file in its cache, up to `metadata_cache_mb`.
- The memory grows with the number of lance-nd rows and the number of listed columns. `DROP TABLE` frees it.
- A name that is not a column, an attribute that is not scalar, or a variable with no stats in any shard makes `CREATE` fail.

Beacon applies all filters again on the flat rows, so the result is always correct.

### Options

| Option | Default | Description |
| --- | --- | --- |
| `partitions` | The `target_partitions` of the session | The number of scan partitions, from 1 to 512. The plugin divides the Lance fragments between the partitions. |
| `widen_types` | `false` | `true` or `false`. With `true`, a column with different types in two shards gets one wider type. See [Different types in shards](#different-types-in-shards). |
| `type_widening_on_conflict` | `fail` | `fail` or `take_first`. With `take_first`, a column with different types in two shards gets a wider type, or keeps its first type when no wider type exists. See [Keep the first type](#keep-the-first-type). |
| `metadata_cache_mb` | `64` | The Lance metadata cache of the table, in MiB, from 0 to 1048576. All shards and all queries share it, so a second query starts faster. `DROP TABLE` frees it. A larger cache uses more memory. |
| `read_ahead` | `1` | The Lance batches that each partition decodes ahead of the query, from 1 to 16. A higher value can make a scan faster on slow storage, for example S3, or with few partitions. Each step uses more memory. |
| `batch_rows` | `64` | The most rows in one Lance batch, from 1 to 1024. A batch also holds at most approximately 8 MiB, so a larger row is a batch of its own. Lance reads the rows of one batch together, which makes a scan of many small rows faster, most of all on S3. |
| `statistics_columns` | none | The variables and the scalar attributes of the statistics table, with `,` between the names. See [Statistics table](#statistics-table). |
| `skip_unbroadcastable` | `false` | `true` or `false`. With `true`, a scan skips each lance-nd row whose selected variables have no common grid, with no message. With `false`, such a row is an error. The Beacon `atlas` format has the same option. |

Memory of a scan: Lance decodes the selected columns of `read_ahead` batches in each partition at the same time. So the memory grows with the number of partitions, the number of selected columns, `read_ahead`, `batch_rows` and the size of one row. To use less memory, select fewer columns, set fewer `partitions`, or write the table with smaller chunks.

```sql
CREATE EXTERNAL TABLE obs STORED AS lance_nd LOCATION 'obs.lance' OPTIONS ('partitions' '8');
```

### Table versions

Each query reads the latest version of the table.
The table keeps each shard open. A query asks the storage for the latest version number of each shard, and reads a shard again only after a change.
`CREATE` reads the columns and the list of shards one time. To see new variables, attribute keys or shards, use `DROP TABLE` and `CREATE` again.

## Limits

- The plugin reads lance-nd tables. It does not write them. `INSERT INTO` and `COPY TO` are not available.
- The plugin reads lance-nd tables of format 1 and 2: tables that lance-nd 0.1.0 or later wrote. An older table gives the error `the table has no lance_nd:format key`. Write such a table again with lance-nd 0.1.0 or later.
- The plugin keeps the selected variables of one lance-nd row in memory after it flattens the row. Large rows need much memory.
- Each query opens each selected shard. Thousands of shards on an object store make each query slower.
- A query reads the selected variables of each row. An attribute column of a variable, for example `"sst.units"`, also reads the values of that variable.

## Build and test

```bash
cargo test --manifest-path native/Cargo.toml
```

To release, set `plugin.version` in `beacon-plugin.toml`, commit and push a tag `v<version>`.
The release workflow builds the archives for Linux, macOS and Windows.

## License

Apache-2.0. See [LICENSE](LICENSE).
