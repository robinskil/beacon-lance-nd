//! `lance_nd`: a table type that reads a lance-nd table as flat rows.
//!
//! `CREATE EXTERNAL TABLE t STORED AS lance_nd LOCATION '<uri>'` opens the lance-nd table at `<uri>`.
//! The columns are the variables of the table, then the keys of its global attributes.
//! A wildcard in the last path segment of `<uri>` reads each matching lance-nd table as a shard.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use beacon_plugin_sdk::datafusion::arrow::array::{Array, AsArray, RecordBatch, StringArray};
use beacon_plugin_sdk::datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use beacon_plugin_sdk::datafusion::catalog::{Session, TableProvider, TableProviderFactory};
use beacon_plugin_sdk::datafusion::common::tree_node::{Transformed, TreeNode};
use beacon_plugin_sdk::datafusion::common::{Column as DfColumn, DFSchema, Result, plan_err};
use beacon_plugin_sdk::datafusion::datasource::TableType as DfTableType;
use beacon_plugin_sdk::datafusion::logical_expr::execution_props::ExecutionProps;
use beacon_plugin_sdk::datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use beacon_plugin_sdk::datafusion::logical_expr::{
    CreateExternalTable, Expr, TableProviderFilterPushDown,
};
use beacon_plugin_sdk::datafusion::physical_expr::{LexOrdering, create_physical_expr};
use beacon_plugin_sdk::datafusion::physical_plan::ExecutionPlan;
use beacon_plugin_sdk::datafusion::physical_plan::streaming::{
    PartitionStream, StreamingTableExec,
};
use beacon_plugin_sdk::table_type::{TableType, table_option};
use futures::future::try_join_all;
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::io::ObjectStoreRegistry;
use lance::session::Session as LanceSession;
use lance::table::format::Fragment;

use crate::external;
use crate::filter::to_lance;
use crate::fragments::{Summaries, and_parts, kept, pruned};
use crate::location::lance_uri;
use crate::schema::{
    Column, ON_CONFLICT, SHARD_COLUMN, WIDEN_TYPES, conflict_columns, merge_schemas, table_schema,
};
use crate::shard::{expand, has_wildcard};
use crate::statistics::Statistics;
use crate::stream::{LanceNdPartition, RowSelection, ScanOptions, ShardPart};

/// The most shards that a CREATE or a scan opens at the same time.
const OPEN_AT_ONCE: usize = 16;

/// The option key for the number of scan partitions.
const PARTITIONS: &str = "partitions";

/// The option key for the Lance metadata cache of one scan, in MiB.
const METADATA_CACHE_MB: &str = "metadata_cache_mb";

/// The default Lance metadata cache of one scan, in MiB.
const DEFAULT_METADATA_CACHE_MB: usize = 64;

/// The option key for the Lance batches that each scan reads ahead.
const READ_AHEAD: &str = "read_ahead";

/// The option key for the most rows in one Lance batch.
const BATCH_ROWS: &str = "batch_rows";

/// The option key to skip a row whose selected variables have no common grid.
const SKIP_UNBROADCASTABLE: &str = "skip_unbroadcastable";

/// The option key for the columns of the statistics table of each shard.
const STATISTICS_COLUMNS: &str = "statistics_columns";

/// The table options of one `CREATE EXTERNAL TABLE`.
struct Options {
    partitions: Option<usize>,
    /// The Lance metadata cache of the table, in bytes.
    metadata_cache: usize,
    scan: ScanOptions,
    widen_types: bool,
    take_first: bool,
    /// The names of the table columns in the statistics table, in option order.
    statistics: Vec<String>,
}

/// Reads and checks the table options of `cmd`.
fn read_options(cmd: &CreateExternalTable) -> Result<Options> {
    let defaults = ScanOptions::default();
    let cache_mb =
        number_option(cmd, METADATA_CACHE_MB, 0, 1 << 20)?.unwrap_or(DEFAULT_METADATA_CACHE_MB);
    let scan = ScanOptions {
        read_ahead: number_option(cmd, READ_AHEAD, 1, 16)?.unwrap_or(defaults.read_ahead),
        batch_rows: number_option(cmd, BATCH_ROWS, 1, 1024)?.unwrap_or(defaults.batch_rows),
        skip_unbroadcastable: bool_option(cmd, SKIP_UNBROADCASTABLE)?,
    };
    Ok(Options {
        partitions: number_option(cmd, PARTITIONS, 1, 512)?,
        metadata_cache: cache_mb << 20,
        scan,
        widen_types: bool_option(cmd, WIDEN_TYPES)?,
        take_first: take_first_option(cmd)?,
        statistics: list_option(cmd, STATISTICS_COLUMNS),
    })
}

/// `true` when the option `type_widening_on_conflict` is `take_first`. The default is `fail`.
fn take_first_option(cmd: &CreateExternalTable) -> Result<bool> {
    let Some(text) = table_option(cmd, ON_CONFLICT) else {
        return Ok(false);
    };
    match text.to_ascii_lowercase().as_str() {
        "fail" => Ok(false),
        // `keep_first` is the name of this rule in Beacon.
        "take_first" | "keep_first" => Ok(true),
        _ => plan_err!("lance_nd: {ON_CONFLICT} must be fail or take_first, not `{text}`"),
    }
}

/// The names in the table option `key`, a list with `,` between the names.
fn list_option(cmd: &CreateExternalTable, key: &str) -> Vec<String> {
    let Some(text) = table_option(cmd, key) else {
        return Vec::new();
    };
    let mut names = Vec::new();
    for name in text.split(',') {
        let name = name.trim();
        if !name.is_empty() && !names.iter().any(|n| n == name) {
            names.push(name.to_string());
        }
    }
    names
}

/// The `true` or `false` value of the table option `key`. The default is `false`.
fn bool_option(cmd: &CreateExternalTable, key: &str) -> Result<bool> {
    let Some(text) = table_option(cmd, key) else {
        return Ok(false);
    };
    match text.to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => plan_err!("lance_nd: {key} must be true or false, not `{text}`"),
    }
}

/// The whole number of option `key`, from `min` to `max`. `None` when the option is absent.
fn number_option(
    cmd: &CreateExternalTable,
    key: &str,
    min: usize,
    max: usize,
) -> Result<Option<usize>> {
    let Some(text) = table_option(cmd, key) else {
        return Ok(None);
    };
    match text.parse::<usize>() {
        Ok(value) if (min..=max).contains(&value) => Ok(Some(value)),
        _ => plan_err!("lance_nd: {key} must be {min} to {max}, not `{text}`"),
    }
}

/// One shard that a CREATE opened, with the columns of its schema.
struct OpenShard {
    dataset: Dataset,
    schema: SchemaRef,
    columns: Vec<Column>,
}

/// Opens the shard at `uri` and reads its columns.
async fn open_shard(
    uri: String,
    storage: HashMap<String, String>,
    session: Arc<LanceSession>,
) -> Result<OpenShard> {
    let dataset = open(&uri, &storage, session).await?;
    let (schema, columns) = match table_schema(&dataset) {
        Ok(found) => found,
        Err(error) => return Err(error.context(format!("table `{uri}`"))),
    };
    Ok(OpenShard {
        dataset,
        schema,
        columns,
    })
}

/// Opens each shard of `found`, at most `OPEN_AT_ONCE` at the same time.
async fn open_shards(
    found: &[(String, String)],
    storage: &HashMap<String, String>,
    session: &Arc<LanceSession>,
) -> Result<Vec<OpenShard>> {
    let mut opened = Vec::new();
    for group in found.chunks(OPEN_AT_ONCE) {
        // A task for each shard, so the schema work of the shards runs on all threads.
        let mut tasks = Vec::new();
        for (_, uri) in group {
            let work = open_shard(uri.clone(), storage.clone(), Arc::clone(session));
            tasks.push(tokio::spawn(work));
        }
        for task in tasks {
            match task.await {
                Ok(shard) => opened.push(shard?),
                Err(error) => return Err(external(error)),
            }
        }
    }
    Ok(opened)
}

/// Fails when a shard has a column with the name of the `__shard` column.
fn check_shard_column_is_free(schemas: &[(String, SchemaRef, Vec<Column>)]) -> Result<()> {
    for (name, _, columns) in schemas {
        for column in columns {
            if column.name() == SHARD_COLUMN {
                return plan_err!(
                    "lance_nd: `{SHARD_COLUMN}` is reserved in a sharded table, and shard {name} has a column with this name"
                );
            }
        }
    }
    Ok(())
}

/// The option keys of the plugin. Each other key goes to Lance as a storage option.
const PLUGIN_OPTIONS: [&str; 8] = [
    PARTITIONS,
    WIDEN_TYPES,
    ON_CONFLICT,
    METADATA_CACHE_MB,
    READ_AHEAD,
    BATCH_ROWS,
    SKIP_UNBROADCASTABLE,
    STATISTICS_COLUMNS,
];

/// Makes the table of each `CREATE EXTERNAL TABLE ... STORED AS lance_nd`.
#[derive(Debug)]
struct LanceNdFactory;

#[async_trait]
impl TableProviderFactory for LanceNdFactory {
    async fn create(
        &self,
        state: &dyn Session,
        cmd: &CreateExternalTable,
    ) -> Result<Arc<dyn TableProvider>> {
        if !cmd.schema.fields().is_empty() {
            return plan_err!("lance_nd infers its columns from the table; remove the column list");
        }
        let options = read_options(cmd)?;
        let location = cmd.locations[0].clone();
        let storage = storage_options(&cmd.options);
        let found = expand(&lance_uri(state, &location)?, &storage).await?;
        // The table keeps this session, so each query uses the metadata that is in its cache.
        let session = lance_session(options.metadata_cache);
        let opened = open_shards(&found, &storage, &session).await?;

        let mut datasets = Vec::new();
        let mut schemas = Vec::new();
        for ((name, _), shard) in found.iter().zip(opened) {
            datasets.push(shard.dataset);
            schemas.push((name.clone(), shard.schema, shard.columns));
        }
        let (schema, mut columns) =
            merge_schemas(&schemas, options.widen_types, options.take_first)?;
        let conflicts = conflict_columns(&schemas, &schema);

        let mut fields: Vec<Field> = Vec::new();
        for field in schema.fields() {
            fields.push(field.as_ref().clone());
        }
        let sharded = has_wildcard(&location);
        if sharded {
            check_shard_column_is_free(&schemas)?;
            fields.push(Field::new(SHARD_COLUMN, DataType::Utf8, false));
            columns.push(Column::Shard);
        }

        let statistics = statistics_columns(&options.statistics, &fields, &columns)?;
        check_statistics_stats(&statistics, &datasets)?;
        let mut shards = Vec::new();
        let parts = found.into_iter().zip(schemas).zip(conflicts).zip(datasets);
        for ((((name, uri), (_, _, columns)), conflicts), dataset) in parts {
            let statistics = Statistics::new(&dataset, &statistics).map(Arc::new);
            shards.push(Shard {
                name,
                uri,
                variables: variables_to_read(&columns).into_iter().collect(),
                columns,
                conflicts,
                dataset: Arc::new(Mutex::new(Arc::new(dataset))),
                summaries: Arc::default(),
                statistics,
            });
        }
        load_statistics(&shards).await?;
        Ok(Arc::new(LanceNdTable {
            location,
            shards,
            sharded,
            schema: Arc::new(Schema::new(fields)),
            columns: columns.into(),
            partitions: options.partitions,
            scan: options.scan,
        }))
    }
}

/// One lance-nd table of a `lance_nd` table.
#[derive(Debug, Clone)]
pub struct Shard {
    /// The last path segment of the shard, the value of `__shard`.
    pub name: String,
    pub uri: String,
    /// The columns of this shard at CREATE.
    pub columns: Vec<Column>,
    /// The columns whose type the table type does not hold, and `true` when Arrow can cast them.
    pub conflicts: HashMap<String, bool>,
    /// The variables of this shard at CREATE.
    pub variables: HashSet<String>,
    /// The newest version of the shard that a CREATE or a scan read.
    pub dataset: Arc<Mutex<Arc<Dataset>>>,
    /// The bounds of the stats columns of each fragment that a scan read.
    pub summaries: Arc<Summaries>,
    /// The statistics table of the shard. `None` without the option, or when the shard stores
    /// none of its columns.
    pub statistics: Option<Arc<Statistics>>,
}

impl Shard {
    /// The latest version of the shard. An unchanged shard needs one list request and no read.
    async fn latest(&self) -> Result<Arc<Dataset>> {
        let known = Arc::clone(&self.dataset.lock().expect("no panic with the lock"));
        let mut dataset = known.as_ref().clone();
        if let Err(error) = dataset.checkout_latest().await {
            return plan_err!("lance_nd: cannot open `{}`: {error}", self.uri);
        }
        if dataset.manifest_location().version == known.manifest_location().version {
            return Ok(known);
        }
        let dataset = Arc::new(dataset);
        *self.dataset.lock().expect("no panic with the lock") = Arc::clone(&dataset);
        Ok(dataset)
    }
}

/// The columns of the table that `names` name, for the statistics tables. A variable gives its
/// stats, and an attribute must have a scalar type.
fn statistics_columns(
    names: &[String],
    fields: &[Field],
    columns: &[Column],
) -> Result<Vec<Column>> {
    let mut found = Vec::new();
    for name in names {
        let Some(index) = fields.iter().position(|field| field.name() == name) else {
            return plan_err!(
                "lance_nd: {STATISTICS_COLUMNS} names `{name}`, which is not a column of the table"
            );
        };
        let column = &columns[index];
        match column {
            Column::Variable(_) => {}
            Column::Attribute(_) | Column::VariableAttribute { .. } => {
                if fields[index].data_type().is_nested() {
                    return plan_err!(
                        "lance_nd: {STATISTICS_COLUMNS} names `{name}`, an attribute of type {}; only an attribute with a scalar type can be in the statistics",
                        fields[index].data_type()
                    );
                }
            }
            Column::Shard | Column::Absent => {
                return plan_err!("lance_nd: {STATISTICS_COLUMNS} cannot name `{name}`");
            }
        }
        found.push(column.clone());
    }
    Ok(found)
}

/// Fails when a variable of `columns` has no stats column in any of `datasets`. The statistics
/// table takes the bounds of a variable from its stats.
fn check_statistics_stats(columns: &[Column], datasets: &[Dataset]) -> Result<()> {
    for column in columns {
        let Column::Variable(name) = column else {
            continue;
        };
        let stats = lance_nd::stats_column(name);
        if !datasets.iter().any(|dataset| has_column(dataset, &stats)) {
            return plan_err!(
                "lance_nd: {STATISTICS_COLUMNS} names the variable `{name}`, but the table has no stats for it. Write the table with stats, or remove `{name}` from the option"
            );
        }
    }
    Ok(())
}

/// Reads the statistics table of each of `shards`, at most `OPEN_AT_ONCE` at the same time.
/// The read opens each data file, so Lance also keeps the metadata of each file in its cache.
async fn load_statistics(shards: &[Shard]) -> Result<()> {
    for group in shards.chunks(OPEN_AT_ONCE) {
        let mut tasks = Vec::new();
        for shard in group {
            let Some(statistics) = shard.statistics.clone() else {
                continue;
            };
            let dataset = Arc::clone(&shard.dataset.lock().expect("no panic with the lock"));
            let name = shard.name.clone();
            tasks.push(tokio::spawn(async move {
                let loaded = statistics.load(&dataset).await;
                loaded.map_err(|error| error.context(format!("statistics of shard {name}")))
            }));
        }
        for task in tasks {
            task.await.map_err(external)??;
        }
    }
    Ok(())
}

/// The latest version of each of `shards`, at most `OPEN_AT_ONCE` at the same time.
async fn latest_datasets(shards: &[&Shard]) -> Result<Vec<Arc<Dataset>>> {
    let mut datasets = Vec::new();
    for group in shards.chunks(OPEN_AT_ONCE) {
        let mut refreshes = Vec::new();
        for shard in group {
            refreshes.push(shard.latest());
        }
        datasets.extend(try_join_all(refreshes).await?);
    }
    Ok(datasets)
}

/// All of `parts` joined with `AND`, or `None` without a part.
fn and_all(parts: Vec<Expr>) -> Option<Expr> {
    parts.into_iter().reduce(Expr::and)
}

/// The variable `v` of a filter `v IS NOT NULL`.
fn not_null_variable(filter: &Expr) -> Option<&str> {
    let Expr::IsNotNull(inner) = filter else {
        return None;
    };
    match inner.as_ref() {
        Expr::Column(column) => Some(column.name.as_str()),
        _ => None,
    }
}

/// `true` when `dataset` has the stored column `name`.
fn has_column(dataset: &Dataset, name: &str) -> bool {
    dataset
        .schema()
        .fields
        .iter()
        .any(|field| field.name == name)
}

/// A filter on the stats columns that keeps only the rows with each variable `v` of a filter
/// `v IS NOT NULL`. The stats column of `v` is null in a row without `v`.
fn present_filter(shard: &Shard, dataset: &Dataset, filters: &[Expr]) -> Option<Expr> {
    let mut parts = Vec::new();
    for filter in filters {
        let Some(variable) = not_null_variable(filter) else {
            continue;
        };
        let stats = lance_nd::stats_column(variable);
        if shard.variables.contains(variable) && has_column(dataset, &stats) {
            parts.push(Expr::Column(DfColumn::new_unqualified(stats)).is_not_null());
        }
    }
    and_all(parts)
}

/// `true` when `filter` reads a column of `shard` whose type is not the table type.
fn reads_conflict(shard: &Shard, filter: &Expr) -> bool {
    let columns = filter.column_refs();
    columns
        .iter()
        .any(|column| shard.conflicts.contains_key(&column.name))
}

/// The filter of `filters` on the Lance columns of `shard`.
fn lance_filter(shard: &Shard, filters: &[Expr]) -> Option<Expr> {
    let mut parts = Vec::new();
    for filter in filters {
        // Lance filters on the stored type, so a conflict column gets no filter.
        if reads_conflict(shard, filter) {
            continue;
        }
        if let Some(part) = to_lance(filter, &shard.columns) {
            parts.push(part);
        }
    }
    and_all(parts)
}

/// The source of each of `columns` in `shard`.
fn shard_columns(shard: &Shard, columns: &Arc<[Column]>) -> Arc<[Column]> {
    // Most shards have no conflict and share the columns.
    if shard.conflicts.is_empty() {
        return Arc::clone(columns);
    }
    let mut own = Vec::new();
    for column in columns.iter() {
        match shard.conflicts.get(&column.name()) {
            // Arrow has no cast to the table type, so the column is null.
            Some(false) => own.push(Column::Absent),
            _ => own.push(column.clone()),
        }
    }
    own.into()
}

/// What a scan of `columns` with `filters` reads from `shard`, with no fragment yet.
fn shard_part(
    shard: &Shard,
    dataset: &Arc<Dataset>,
    columns: &Arc<[Column]>,
    filters: &[Expr],
) -> ShardPart {
    let columns = shard_columns(shard, columns);
    let mut read = Vec::new();
    for variable in variables_to_read(&columns) {
        if shard.variables.contains(&variable) {
            read.push(variable);
        }
    }
    ShardPart {
        name: Arc::from(shard.name.as_str()),
        dataset: Arc::clone(dataset),
        fragments: Vec::new(),
        present: present_filter(shard, dataset, filters),
        filter: lance_filter(shard, filters),
        rows: None,
        read,
        columns,
    }
}

/// The fragments that the scan reads, each with the index of its shard. A shard with a
/// statistics table that covers a part of its filter reads only the rows that the table
/// selects. In another shard, a fragment whose stats bounds cannot match the filter gets no scan.
async fn kept_fragments(
    shards: &[&Shard],
    datasets: &[Arc<Dataset>],
    parts: &mut [ShardPart],
) -> Result<Vec<(usize, Fragment)>> {
    let mut found = Vec::new();
    {
        let mut checks = Vec::new();
        for ((shard, dataset), part) in shards.iter().zip(datasets).zip(parts.iter()) {
            checks.push(shard_fragments(shard, dataset, part));
        }
        let mut checks = checks.into_iter();
        loop {
            let group: Vec<_> = checks.by_ref().take(OPEN_AT_ONCE).collect();
            if group.is_empty() {
                break;
            }
            found.extend(try_join_all(group).await?);
        }
    }
    let mut items = Vec::new();
    for (index, (fragments, rows)) in found.into_iter().enumerate() {
        parts[index].rows = rows;
        for fragment in fragments {
            items.push((index, fragment));
        }
    }
    Ok(items)
}

/// The fragments of one shard that the scan reads, and the rows of each fragment when the
/// statistics table of the shard selects them.
async fn shard_fragments(
    shard: &Shard,
    dataset: &Dataset,
    part: &ShardPart,
) -> Result<(Vec<Fragment>, Option<RowSelection>)> {
    if let Some(statistics) = &shard.statistics {
        let parts = statistics_parts(dataset, part)?;
        if let Some(selection) = statistics.select(dataset, &parts).await? {
            let mut fragments = Vec::new();
            let mut rows = HashMap::new();
            for (fragment, addresses) in selection {
                rows.insert(fragment.id, addresses);
                fragments.push(fragment);
            }
            return Ok((fragments, Some(Arc::new(rows))));
        }
    }
    let filter = part.filter.as_ref();
    let fragments = kept(dataset, &shard.summaries, filter, part.present.as_ref()).await?;
    Ok((fragments, None))
}

/// The parts of the filters of `part` that a statistics table can evaluate: the present
/// filter, the stats form of the filter, and the filter itself for the attributes.
fn statistics_parts(dataset: &Dataset, part: &ShardPart) -> Result<Vec<Expr>> {
    let mut parts = and_parts(part.present.as_ref());
    if let Some(filter) = &part.filter {
        parts.extend(and_parts(pruned(dataset, filter)?.as_ref()));
        parts.extend(and_parts(Some(filter)));
    }
    Ok(parts)
}

/// The shard parts of one partition, from its fragments in `group`.
fn partition_parts(group: Vec<(usize, Fragment)>, parts: &[ShardPart]) -> Vec<ShardPart> {
    let mut own: Vec<ShardPart> = Vec::new();
    let mut last = None;
    for (index, fragment) in group {
        // Each group is sorted by shard, so a new shard starts a new part.
        match own.last_mut() {
            Some(part) if last == Some(index) => part.fragments.push(fragment),
            _ => own.push(ShardPart {
                fragments: vec![fragment],
                ..parts[index].clone()
            }),
        }
        last = Some(index);
    }
    own
}

/// A lance-nd table, or a set of shards. Each scan reads the latest version of each shard.
pub struct LanceNdTable {
    location: String,
    shards: Vec<Shard>,
    /// `true` when the LOCATION has a wildcard. The table then has the `__shard` column.
    sharded: bool,
    schema: SchemaRef,
    columns: Arc<[Column]>,
    partitions: Option<usize>,
    scan: ScanOptions,
}

impl fmt::Debug for LanceNdTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LanceNdTable")
            .field("location", &self.location)
            .finish()
    }
}

impl LanceNdTable {
    /// How the scan can use `filter`.
    fn pushdown(&self, filter: &Expr) -> TableProviderFilterPushDown {
        if to_lance(filter, &self.columns).is_some() {
            // DataFusion applies an Inexact filter again, so Lance may keep extra rows.
            return TableProviderFilterPushDown::Inexact;
        }
        // All rows of a shard have the same `__shard`, so the shard selection is exact.
        if self.sharded && on_shard_only(filter) {
            return TableProviderFilterPushDown::Exact;
        }
        TableProviderFilterPushDown::Unsupported
    }

    /// The shards that `filters` select.
    fn selected_shards(&self, filters: &[Expr]) -> Result<Vec<&Shard>> {
        // In a table without shards, `__shard` can be an ordinary variable.
        if !self.sharded {
            return Ok(self.shards.iter().collect());
        }
        selected(&self.shards, &shard_filter(filters))
    }

    /// The columns of `indices`, as a schema and as their sources.
    fn projected(&self, indices: &[usize]) -> Result<(SchemaRef, Arc<[Column]>)> {
        let schema = Arc::new(self.schema.project(indices)?);
        let mut columns = Vec::new();
        for index in indices {
            columns.push(self.columns[*index].clone());
        }
        Ok((schema, columns.into()))
    }
}

#[async_trait]
impl TableProvider for LanceNdTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> DfTableType {
        DfTableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        let mut answers = Vec::new();
        for filter in filters {
            answers.push(self.pushdown(filter));
        }
        Ok(answers)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // A scan of no column, such as `count(*)`, has no grid to count.
        let Some(indices) = projection.filter(|indices| !indices.is_empty()) else {
            return plan_err!(
                "lance_nd: the query selects no column of the table. Select one column or more. \
                 `count(*)` is not available, use `count(<variable>)`"
            );
        };
        let (schema, columns) = self.projected(indices)?;
        let shards = self.selected_shards(filters)?;
        let datasets = latest_datasets(&shards).await?;

        let mut parts = Vec::new();
        for (shard, dataset) in shards.iter().zip(&datasets) {
            parts.push(shard_part(shard, dataset, &columns, filters));
        }
        let items = kept_fragments(&shards, &datasets, &mut parts).await?;

        let count = match self.partitions {
            Some(count) => count,
            None => state.config().target_partitions(),
        };
        let mut partitions: Vec<Arc<dyn PartitionStream>> = Vec::new();
        for group in fragment_groups(items, count) {
            partitions.push(Arc::new(LanceNdPartition {
                parts: partition_parts(group, &parts),
                schema: Arc::clone(&schema),
                scan: self.scan,
            }));
        }
        let exec = StreamingTableExec::try_new(
            schema,
            partitions,
            None,
            Vec::<LexOrdering>::new(),
            false,
            limit,
        )?;
        Ok(Arc::new(exec))
    }
}

/// `true` when `expr` uses columns, and only the column `__shard`.
fn on_shard_only(expr: &Expr) -> bool {
    let columns = expr.column_refs();
    !columns.is_empty() && columns.iter().all(|c| c.name == SHARD_COLUMN)
}

/// The filters that use only the column `__shard`.
fn shard_filter(filters: &[Expr]) -> Vec<&Expr> {
    let mut found = Vec::new();
    for filter in filters {
        if on_shard_only(filter) {
            found.push(filter);
        }
    }
    found
}

/// The shards whose name makes each of `filters` true. A null result skips the shard.
fn selected<'a>(shards: &'a [Shard], filters: &[&Expr]) -> Result<Vec<&'a Shard>> {
    if filters.is_empty() {
        return Ok(shards.iter().collect());
    }
    let schema = Schema::new(vec![Field::new(SHARD_COLUMN, DataType::Utf8, false)]);
    let names = StringArray::from_iter_values(shards.iter().map(|s| s.name.as_str()));
    let batch = RecordBatch::try_new(Arc::new(schema.clone()), vec![Arc::new(names)])?;
    let df_schema = DFSchema::try_from(schema)?;
    let props = ExecutionProps::new();
    let planning = PhysicalPlanningContext::default();
    let mut keep = vec![true; shards.len()];
    for filter in filters {
        let filter = (*filter).clone().transform(unqualified)?.data;
        let result = create_physical_expr(&filter, &df_schema, &props, &planning)?
            .evaluate(&batch)?
            .into_array(batch.num_rows())?;
        let result = result.as_boolean();
        for (index, kept) in keep.iter_mut().enumerate() {
            *kept &= result.is_valid(index) && result.value(index);
        }
    }
    let mut found = Vec::new();
    for (shard, kept) in shards.iter().zip(keep) {
        if kept {
            found.push(shard);
        }
    }
    Ok(found)
}

/// `expr` with no table name, when `expr` is a column.
fn unqualified(expr: Expr) -> Result<Transformed<Expr>> {
    match expr {
        Expr::Column(column) => {
            let column = DfColumn::new_unqualified(column.name);
            Ok(Transformed::yes(Expr::Column(column)))
        }
        other => Ok(Transformed::no(other)),
    }
}

/// `items` round robin over at most `count` groups, each group sorted by shard. Always at least
/// one group.
fn fragment_groups(items: Vec<(usize, Fragment)>, count: usize) -> Vec<Vec<(usize, Fragment)>> {
    let mut groups = vec![Vec::new(); count.min(items.len()).max(1)];
    let len = groups.len();
    for (index, item) in items.into_iter().enumerate() {
        groups[index % len].push(item);
    }
    for group in &mut groups {
        group.sort_by_key(|(shard, _)| *shard);
    }
    groups
}

/// The variables that `columns` read: each variable, and each variable with a selected
/// attribute. Each name comes once, in column order.
fn variables_to_read(columns: &[Column]) -> Vec<String> {
    let mut read: Vec<String> = Vec::new();
    let mut seen: HashSet<&str> = HashSet::new();
    for column in columns {
        let name = match column {
            Column::Variable(name) => name,
            Column::VariableAttribute { variable, .. } => variable,
            Column::Attribute(_) | Column::Shard | Column::Absent => continue,
        };
        if seen.insert(name) {
            read.push(name.clone());
        }
    }
    read
}

/// The table options that go to Lance as storage options.
pub fn storage_options(options: &HashMap<String, String>) -> HashMap<String, String> {
    let mut storage = HashMap::new();
    for (key, value) in options {
        let key = key.strip_prefix("format.").unwrap_or(key);
        if !PLUGIN_OPTIONS.contains(&key) {
            storage.insert(key.to_string(), value.clone());
        }
    }
    storage
}

/// A Lance session whose metadata cache holds at most `metadata_cache` bytes.
fn lance_session(metadata_cache: usize) -> Arc<LanceSession> {
    // lance-nd uses no Lance index, so the index cache gets the same small limit.
    Arc::new(LanceSession::new(
        metadata_cache,
        metadata_cache,
        Arc::new(ObjectStoreRegistry::default()),
    ))
}

/// Opens the latest version of the Lance table at `uri`.
async fn open(
    uri: &str,
    storage: &HashMap<String, String>,
    session: Arc<LanceSession>,
) -> Result<Dataset> {
    let builder = DatasetBuilder::from_uri(uri)
        .with_storage_options(storage.clone())
        .with_session(session);
    match builder.load().await {
        Ok(dataset) => Ok(dataset),
        Err(error) => plan_err!("lance_nd: cannot open `{uri}`: {error}"),
    }
}

/// Returns every table type of the plugin.
pub fn tables() -> Vec<TableType> {
    vec![TableType::new("lance_nd", Arc::new(LanceNdFactory))]
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use beacon_plugin_sdk::datafusion::arrow::array::{
        BooleanArray, Int32Array, RecordBatchIterator, TimestampNanosecondArray,
        TimestampSecondArray,
    };
    use beacon_plugin_sdk::datafusion::arrow::datatypes::{Float64Type, Int64Type, TimeUnit};
    use beacon_plugin_sdk::datafusion::physical_plan::collect;
    use beacon_plugin_sdk::datafusion::prelude::SessionContext;
    use futures::stream;
    use nd_arrow_array::Attributes;
    use tempfile::{TempDir, tempdir};

    use super::*;
    use crate::fixture::{
        array, field_type, floats, row, row0, row1, row2, session, write_fixture, write_pair,
        write_rows, write_rows_with, write_shards, write_split_variable,
    };

    /// The CREATE statement of table `t` at `location`. `options` is the text in `OPTIONS (...)`.
    fn create_sql(location: &str, options: &str) -> String {
        let options = match options {
            "" => String::new(),
            options => format!(" OPTIONS ({options})"),
        };
        format!("CREATE EXTERNAL TABLE t STORED AS lance_nd LOCATION '{location}'{options}")
    }

    /// A session with table `t` at `location`.
    async fn open(location: &str, options: &str) -> SessionContext {
        let ctx = session();
        ctx.sql(&create_sql(location, options)).await.unwrap();
        ctx
    }

    /// A session with table `t` over the fixture.
    async fn table(dir: &TempDir, options: &str) -> SessionContext {
        open(&write_fixture(dir.path()).await, options).await
    }

    /// A session with table `t` over the fixture with stats, and one scan partition.
    async fn stats_table(dir: &TempDir) -> SessionContext {
        let uri = write_rows_with(dir.path(), vec![row0(), row1(), row2()], true).await;
        open(&uri, "'partitions' '1'").await
    }

    /// The error of the CREATE at `location`.
    async fn create_error(location: &str, options: &str) -> String {
        let result = session().sql(&create_sql(location, options)).await;
        result.unwrap_err().to_string()
    }

    /// The error of the query `sql`.
    async fn query_error(ctx: &SessionContext, sql: &str) -> String {
        let result = ctx.sql(sql).await.unwrap().collect().await;
        result.unwrap_err().to_string()
    }

    async fn rows(ctx: &SessionContext, sql: &str) -> usize {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        batches.iter().map(|b| b.num_rows()).sum()
    }

    async fn number(ctx: &SessionContext, sql: &str) -> f64 {
        let sql = format!("SELECT CAST(({sql}) AS DOUBLE)");
        let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
        batches[0].column(0).as_primitive::<Float64Type>().value(0)
    }

    async fn column_type(ctx: &SessionContext, name: &str) -> DataType {
        field_type(ctx.table("t").await.unwrap().schema().as_arrow(), name)
    }

    /// The first `StreamingTableExec` in `plan`.
    fn scan_node(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
        if plan.downcast_ref::<StreamingTableExec>().is_some() {
            return Some(Arc::clone(plan));
        }
        plan.children().into_iter().find_map(scan_node)
    }

    /// The scan node of `sql`.
    async fn scan(ctx: &SessionContext, sql: &str) -> Arc<dyn ExecutionPlan> {
        let frame = ctx.sql(sql).await.unwrap();
        scan_node(&frame.create_physical_plan().await.unwrap()).unwrap()
    }

    /// The flat rows of the scan node alone, without the filter of DataFusion.
    async fn scan_rows(ctx: &SessionContext, sql: &str) -> usize {
        let batches = collect(scan(ctx, sql).await, ctx.task_ctx()).await.unwrap();
        batches.iter().map(|b| b.num_rows()).sum()
    }

    /// The scan partitions of `sql` as debug text: the fragments of each shard.
    async fn scan_partitions(ctx: &SessionContext, sql: &str) -> Vec<String> {
        let scan = scan(ctx, sql).await;
        let exec = scan.downcast_ref::<StreamingTableExec>().unwrap();
        exec.partitions().iter().map(|p| format!("{p:?}")).collect()
    }

    /// Checks each case: a query, the rows of its scan node alone, and the rows of its result.
    async fn check(ctx: &SessionContext, cases: &[(&str, usize, usize)]) {
        for (sql, scanned, result) in cases {
            assert_eq!(scan_rows(ctx, sql).await, *scanned, "scan of {sql}");
            assert_eq!(rows(ctx, sql).await, *result, "{sql}");
        }
    }

    /// Adds `row` to the table at `uri` in a new commit.
    async fn append(uri: &str, row: nd_arrow_array::NdRecordBatch, stats: bool) {
        let options = lance_nd::WriteOptions {
            mode: lance_nd::WriteMode::Append,
            stats,
            ..lance_nd::WriteOptions::default()
        };
        Box::pin(lance_nd::write(uri, stream::iter([Ok(row)]), &options))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn query_reads_a_variable_in_two_data_files() {
        let dir = tempdir().unwrap();
        let ctx = open(&write_split_variable(dir.path()).await, "").await;
        // Each row has two cells.
        assert_eq!(rows(&ctx, "SELECT temperature FROM t").await, 4);
        let units = "SELECT temperature FROM t WHERE \"temperature.units\" = 'K'";
        assert_eq!(rows(&ctx, units).await, 2);
    }

    #[tokio::test]
    async fn query_reads_an_attribute_that_a_fragment_lacks() {
        let dir = tempdir().unwrap();
        let make = |key: &str, id: &str| {
            let attributes = Attributes::new().with(key, "K");
            let temperature = floats(&[1.0, 2.0], "x").with_attributes(attributes);
            row(vec![("temperature", temperature)], id)
        };
        // The data file of row `a` has no `units` key.
        let rows_written = vec![make("long_name", "a"), make("units", "b")];
        let ctx = open(&write_rows(dir.path(), rows_written).await, "").await;
        let units = "SELECT temperature, \"temperature.units\" FROM t";
        assert_eq!(rows(&ctx, units).await, 4);
        let filtered = "SELECT temperature FROM t WHERE \"temperature.units\" = 'K'";
        assert_eq!(rows(&ctx, filtered).await, 2);
    }

    #[tokio::test]
    async fn create_infers_the_schema() {
        let dir = tempdir().unwrap();
        let ctx = table(&dir, "").await;
        let schema = ctx.table("t").await.unwrap().schema().as_arrow().clone();
        let mut names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names.pop(), Some(".id"));
        assert_eq!(names.pop(), Some("temperature.units"));
        names.sort();
        // One location has no `__shard` column.
        assert_eq!(names, ["pressure", "temperature", "x", "y"]);
        assert_eq!(field_type(&schema, ".id"), DataType::Utf8);
        assert_eq!(field_type(&schema, "temperature.units"), DataType::Utf8);
        assert_eq!(field_type(&schema, "temperature"), DataType::Float32);
        assert_eq!(field_type(&schema, "x"), DataType::Float64);
    }

    #[tokio::test]
    async fn bad_create_is_an_error() {
        let dir = tempdir().unwrap();
        let uri = write_fixture(dir.path()).await;
        let cases = [
            ("'partitions' '0'", "partitions must be 1 to 512"),
            (
                "'metadata_cache_mb' 'big'",
                "metadata_cache_mb must be 0 to",
            ),
            ("'read_ahead' '0'", "read_ahead must be 1 to 16, not `0`"),
            (
                "'batch_rows' '2000'",
                "batch_rows must be 1 to 1024, not `2000`",
            ),
            (
                "'skip_unbroadcastable' 'maybe'",
                "skip_unbroadcastable must be true or false",
            ),
            ("'widen_types' 'yes'", "widen_types must be true or false"),
            (
                "'type_widening_on_conflict' 'numpy'",
                "must be fail or take_first",
            ),
        ];
        for (options, expected) in cases {
            let error = create_error(&uri, options).await;
            assert!(error.contains(expected), "{error}");
        }
        let sql = create_sql(&uri, "").replace("TABLE t", "TABLE t (a INT)");
        let error = session().sql(&sql).await.unwrap_err().to_string();
        assert!(error.contains("infers its columns"), "{error}");
    }

    #[tokio::test]
    async fn create_error_names_the_table() {
        let dir = tempdir().unwrap();
        let path = |name: &str| dir.path().join(name).to_str().unwrap().to_string();
        let error = create_error(&path("none.lance"), "").await;
        assert!(error.contains("none.lance"), "{error}");
        // A Lance table that is not a lance-nd table.
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let values = Arc::new(Int32Array::from(vec![1]));
        let batch = RecordBatch::try_new(schema.clone(), vec![values]).unwrap();
        let reader = RecordBatchIterator::new([Ok(batch)], schema);
        Dataset::write(reader, &path("plain.lance"), None)
            .await
            .unwrap();
        let error = create_error(&path("plain.lance"), "").await;
        assert!(error.contains("plain.lance"), "{error}");
        // The same table as a shard that matches the wildcard.
        let location = write_shards(dir.path()).await;
        let error = create_error(&location, "").await;
        assert!(error.contains("plain.lance"), "{error}");
    }

    #[tokio::test]
    async fn options_give_the_same_result() {
        for options in [
            "",
            "'partitions' '4'",
            "'metadata_cache_mb' '0', 'partitions' '3'",
            "'read_ahead' '4', 'batch_rows' '2'",
        ] {
            let dir = tempdir().unwrap();
            let ctx = table(&dir, options).await;
            let count = number(&ctx, r#"SELECT count(".id") FROM t"#).await;
            assert_eq!(count, 3.0, "{options}");
            let sum = number(&ctx, "SELECT sum(temperature) FROM t").await;
            assert_eq!(sum, 66.0 + 828.0, "{options}");
        }
    }

    #[tokio::test]
    async fn scan_of_no_column_is_an_error() {
        let dir = tempdir().unwrap();
        let ctx = table(&dir, "").await;
        for sql in ["SELECT count(*) FROM t", "SELECT 1 FROM t"] {
            let error = query_error(&ctx, sql).await;
            assert!(error.contains("selects no column"), "{error}");
        }
        // A filter on a variable gives the scan a column.
        let sql = "SELECT count(*) FROM t WHERE temperature > 50";
        assert_eq!(number(&ctx, sql).await, 8.0);
    }

    #[tokio::test]
    async fn selected_variables_set_the_grid() {
        let dir = tempdir().unwrap();
        let ctx = table(&dir, "").await;
        let cases = [
            (r#"SELECT x FROM t WHERE ".id" = 'a'"#, 3),
            (r#"SELECT x, temperature FROM t WHERE ".id" = 'a'"#, 12),
            // An attribute of a variable does not add the dimensions of the variable.
            (
                r#"SELECT x, "temperature.units" FROM t WHERE ".id" = 'a'"#,
                3,
            ),
            // Row 1 has no temperature, so the attribute is one null.
            (r#"SELECT "temperature.units" FROM t WHERE ".id" = 'b'"#, 1),
            ("SELECT * FROM t LIMIT 5", 5),
        ];
        for (sql, expected) in cases {
            assert_eq!(rows(&ctx, sql).await, expected, "{sql}");
        }
        let cases = [
            ("SELECT sum(pressure) FROM t", 6.0),
            (r#"SELECT count(".id") FROM t"#, 3.0),
            // Row 1 has no temperature: one cell with a null.
            (
                r#"SELECT count(".id") FROM t WHERE temperature IS NOT NULL"#,
                20.0,
            ),
            (
                r#"SELECT count("temperature.units") FROM t WHERE ".id" = 'b'"#,
                0.0,
            ),
        ];
        for (sql, expected) in cases {
            assert_eq!(number(&ctx, sql).await, expected, "{sql}");
        }
    }

    #[tokio::test]
    async fn skip_unbroadcastable_skips_a_row_with_no_common_grid() {
        let dir = tempdir().unwrap();
        let ctx = table(&dir, "'skip_unbroadcastable' 'true'").await;
        // Rows 0 and 2 have `x` and `y` on different grids. Row 1 has no `x` and no `y`.
        assert_eq!(rows(&ctx, "SELECT x, y FROM t").await, 1);
        // A row with a common grid stays.
        assert_eq!(rows(&ctx, "SELECT x, temperature FROM t").await, 12 + 1 + 8);
        let sql = "SELECT count(*) FROM t WHERE x IS NOT NULL AND y IS NOT NULL";
        assert_eq!(number(&ctx, sql).await, 0.0);
    }

    #[tokio::test]
    async fn filters_without_stats_read_whole_rows() {
        let dir = tempdir().unwrap();
        let ctx = table(&dir, "'partitions' '1'").await;
        let cases = [
            (r#"SELECT ".id" FROM t WHERE ".id" IN ('a', 'c')"#, 2, 2),
            (r#"SELECT ".id" FROM t WHERE NOT (".id" = 'a')"#, 2, 2),
            (
                r#"SELECT "temperature.units" FROM t WHERE "temperature.units" = 'C'"#,
                1,
                1,
            ),
            // 12 and 8 cells, and one cell for row 1, which has no temperature.
            ("SELECT temperature FROM t WHERE temperature > 50", 21, 8),
        ];
        check(&ctx, &cases).await;
        let sql = "SELECT temperature FROM t WHERE temperature > 50";
        let partitions = scan_partitions(&ctx, sql).await;
        assert!(partitions[0].contains("[0, 1, 2]"), "{partitions:?}");
    }

    #[tokio::test]
    async fn filters_with_stats_skip_rows() {
        let dir = tempdir().unwrap();
        let ctx = stats_table(&dir).await;
        let schema = ctx.table("t").await.unwrap().schema().as_arrow().clone();
        let stats = |f: &Arc<Field>| f.name().contains("__stats__");
        assert!(!schema.fields().iter().any(stats), "{schema:?}");
        let cases = [
            // Only row 2 has a temperature above 50. Row 1 has no temperature.
            ("SELECT temperature FROM t WHERE temperature > 50", 8, 8),
            // The scan reads row 0 whole.
            ("SELECT temperature FROM t WHERE temperature < 5", 12, 5),
            // DataFusion pushes `temperature <= 50`.
            (
                "SELECT temperature FROM t WHERE NOT (temperature > 50)",
                12,
                12,
            ),
            (
                "SELECT temperature FROM t WHERE temperature BETWEEN 50 AND 200",
                8,
                8,
            ),
            // The attribute part keeps rows 0 and 2. The stats part keeps row 2.
            (
                r#"SELECT temperature FROM t WHERE ".id" IN ('a', 'c') AND temperature > 50"#,
                8,
                8,
            ),
            // Row 1 (one cell) by its id, row 2 (8 cells) by its stats.
            (
                r#"SELECT ".id", temperature FROM t WHERE ".id" = 'b' OR temperature > 50"#,
                9,
                9,
            ),
            (r#"SELECT ".id" FROM t WHERE ".id" LIKE 'c%'"#, 1, 1),
            (
                r#"SELECT ".id" FROM t WHERE CAST(".id" AS VARCHAR) = 'a'"#,
                1,
                1,
            ),
            // Row 1 has no temperature.
            (
                "SELECT temperature FROM t WHERE temperature IS NOT NULL",
                20,
                20,
            ),
            (
                "SELECT x FROM t WHERE pressure IS NOT NULL AND pressure > 1",
                3,
                2,
            ),
        ];
        check(&ctx, &cases).await;
    }

    #[tokio::test]
    async fn fragment_without_a_match_gets_no_scan() {
        let dir = tempdir().unwrap();
        let ctx = stats_table(&dir).await;
        let cases = [
            ("SELECT temperature FROM t", "[0, 1, 2]"),
            // Only the fragment of row 2 has a temperature above 50.
            ("SELECT temperature FROM t WHERE temperature > 50", "[2]"),
            // The bounds of the scan before are in memory for this scan.
            ("SELECT temperature FROM t WHERE temperature < 5", "[0]"),
            // Only the fragment of row 1 has a pressure.
            ("SELECT pressure FROM t WHERE pressure IS NOT NULL", "[1]"),
            // An attribute has no bounds, so all fragments stay.
            (
                r#"SELECT temperature FROM t WHERE ".id" = 'c'"#,
                "[0, 1, 2]",
            ),
        ];
        for (sql, fragments) in cases {
            let partitions = scan_partitions(&ctx, sql).await;
            assert_eq!(partitions.len(), 1, "{sql}");
            assert!(partitions[0].contains(fragments), "{sql}: {partitions:?}");
        }
    }

    #[tokio::test]
    async fn query_reads_a_row_added_after_create() {
        let dir = tempdir().unwrap();
        let uri = write_rows_with(dir.path(), vec![row0(), row1()], true).await;
        let ctx = open(&uri, "'partitions' '1'").await;
        let all = "SELECT temperature FROM t";
        let high = "SELECT temperature FROM t WHERE temperature > 50";
        assert_eq!(rows(&ctx, all).await, 12 + 1);
        assert_eq!(rows(&ctx, high).await, 0);
        append(&uri, row2(), true).await;
        // The table keeps the open shard, and each query gets its latest version.
        assert_eq!(rows(&ctx, all).await, 12 + 1 + 8);
        // The new fragment gets bounds.
        let partitions = scan_partitions(&ctx, high).await;
        assert!(partitions[0].contains("[2]"), "{partitions:?}");
        assert_eq!(rows(&ctx, high).await, 8);
    }

    #[tokio::test]
    async fn keyword_attribute_is_pushed() {
        let dir = tempdir().unwrap();
        let attributes = Attributes::new().with("id", "a").with("null", "k");
        let uri = write_rows(dir.path(), vec![row0().with_attributes(attributes), row1()]).await;
        let ctx = open(&uri, "").await;
        check(
            &ctx,
            &[(r#"SELECT ".id" FROM t WHERE ".null" = 'k'"#, 1, 1)],
        )
        .await;
    }

    #[tokio::test]
    async fn cloud_schemes_have_a_store() {
        let s3 = "'aws_endpoint' 'http://127.0.0.1:9', 'aws_allow_http' 'true', \
                  'aws_region' 'us-east-1', 'aws_access_key_id' 'k', \
                  'aws_secret_access_key' 's', 'client_max_retries' '0'";
        let azure = "'azure_storage_account_name' 'account', \
                     'azure_storage_account_key' 'a2V5', 'client_max_retries' '0'";
        let cases = [
            ("s3://bucket/t.lance", s3),
            ("az://container/t.lance", azure),
            ("gs://bucket/t.lance", "'client_max_retries' '0'"),
        ];
        for (location, options) in cases {
            // A CREATE that runs past 20 seconds has a store.
            let run = create_error(location, options);
            if let Ok(error) = tokio::time::timeout(Duration::from_secs(20), run).await {
                assert!(
                    !error.contains("No object store provider"),
                    "{location}: {error}"
                );
            }
        }
    }

    #[test]
    fn storage_options_skip_plugin_keys() {
        let mut options = HashMap::new();
        for key in PLUGIN_OPTIONS {
            options.insert(format!("format.{key}"), "1".to_string());
        }
        options.insert("format.aws_region".to_string(), "eu-west-1".to_string());
        options.insert("aws_endpoint".to_string(), "http://minio:9000".to_string());
        let storage = storage_options(&options);
        assert_eq!(storage.len(), 2);
        assert_eq!(storage["aws_region"], "eu-west-1");
        assert_eq!(storage["aws_endpoint"], "http://minio:9000");
    }

    #[tokio::test]
    async fn shards_read_as_one_table() {
        let dir = tempdir().unwrap();
        let ctx = open(&write_shards(dir.path()).await, "'partitions' '3'").await;
        let sql = r#"SELECT "__shard", count(".id") FROM t GROUP BY 1 ORDER BY 1"#;
        // The partitions spread the fragments of all shards.
        assert_eq!(scan_partitions(&ctx, sql).await.len(), 3);
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let shards: Vec<_> = batches[0].column(0).as_string::<i32>().iter().collect();
        assert_eq!(shards, [Some("a.lance"), Some("b.lance")]);
        let counts = batches[0].column(1).as_primitive::<Int64Type>();
        assert_eq!(counts.values().to_vec(), [2, 1]);
        let sum = number(&ctx, "SELECT sum(temperature) FROM t").await;
        assert_eq!(sum, 66.0 + 828.0);
        // `pressure` is in a.lance only: row 0 (one cell, no pressure) and row 1 (3 cells).
        // b.lance gets no filter: one cell.
        let sql = "SELECT pressure FROM t WHERE pressure > 1";
        check(&ctx, &[(sql, 1 + 3 + 1, 2)]).await;
    }

    #[tokio::test]
    async fn columns_of_one_shard_are_null_in_the_other() {
        let dir = tempdir().unwrap();
        let attributes = Attributes::new().with("id", "c").with("station", "s1");
        let b = vec![row2().with_attributes(attributes)];
        let location = write_pair(dir.path(), vec![row0(), row1()], b, false).await;
        let ctx = open(&location, "").await;
        let stations = number(&ctx, r#"SELECT count(".station") FROM t"#).await;
        assert_eq!(stations, 1.0);
        assert_eq!(number(&ctx, r#"SELECT count(".id") FROM t"#).await, 3.0);
    }

    #[tokio::test]
    async fn shard_filter_selects_shards() {
        let dir = tempdir().unwrap();
        let ctx = open(&write_shards(dir.path()).await, "").await;
        let count =
            |filter: &str| format!(r#"SELECT count(".id") FROM t WHERE "__shard" {filter}"#);
        let only_b = count("= 'b.lance'");
        assert_eq!(scan_rows(&ctx, &only_b).await, 1);
        assert_eq!(number(&ctx, &only_b).await, 1.0);
        assert_eq!(number(&ctx, &count("LIKE 'a%'")).await, 2.0);
        let both = count("IN ('a.lance', 'b.lance')");
        assert_eq!(number(&ctx, &both).await, 3.0);
        // A scan does not open a shard that the filter skips.
        std::fs::remove_dir_all(dir.path().join("a.lance")).unwrap();
        assert_eq!(number(&ctx, &only_b).await, 1.0);
        let error = query_error(&ctx, r#"SELECT count(".id") FROM t"#).await;
        assert!(error.contains("a.lance"), "{error}");
    }

    #[tokio::test]
    async fn shard_name_is_reserved_in_a_sharded_table_only() {
        let named = || vec![row(vec![("__shard", floats(&[1.0, 0.0], "n"))], "z")];
        // In one location, `__shard` is an ordinary variable.
        let dir = tempdir().unwrap();
        let ctx = open(&write_rows(dir.path(), named()).await, "").await;
        let sql = r#"SELECT count(*) FROM t WHERE "__shard" > 0.5"#;
        assert_eq!(number(&ctx, sql).await, 1.0);
        let dir = tempdir().unwrap();
        let location = write_pair(dir.path(), vec![row0()], named(), false).await;
        let error = create_error(&location, "").await;
        assert!(
            error.contains("__shard") && error.contains("reserved"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn read_error_names_the_shard() {
        let dir = tempdir().unwrap();
        let ctx = open(&write_shards(dir.path()).await, "'partitions' '1'").await;
        // x and y have no common grid in row 0 of a.lance.
        let sql = r#"SELECT x, y FROM t WHERE "__shard" = 'a.lance'"#;
        let error = query_error(&ctx, sql).await;
        assert!(error.contains("no common grid"), "{error}");
        assert!(error.contains("a.lance"), "{error}");
    }

    #[tokio::test]
    async fn float_shards_widen() {
        // `temperature` is Float32 in a.lance (row 0) and Float64 in b.lance: 100 and 101.
        let dir = tempdir().unwrap();
        let b = vec![row(
            vec![("temperature", floats(&[100.0, 101.0], "x"))],
            "c",
        )];
        let location = write_pair(dir.path(), vec![row0()], b, true).await;
        let error = create_error(&location, "").await;
        assert!(
            error.contains("widen_types") && error.contains("temperature"),
            "{error}"
        );
        for options in [
            "'widen_types' 'true'",
            "'type_widening_on_conflict' 'take_first'",
        ] {
            let ctx = open(&location, options).await;
            assert_eq!(column_type(&ctx, "temperature").await, DataType::Float64);
            let sum = number(&ctx, "SELECT sum(temperature) FROM t").await;
            assert_eq!(sum, 66.0 + 201.0, "{options}");
            // Lance gets a Float64 literal for the Float32 shard and for the Float64 shard.
            let cases = [
                (
                    "SELECT temperature FROM t WHERE temperature > 10.5",
                    12 + 2,
                    1 + 2,
                ),
                ("SELECT temperature FROM t WHERE temperature > 100.5", 2, 1),
            ];
            check(&ctx, &cases).await;
        }
    }

    #[tokio::test]
    async fn take_first_casts_the_other_type() {
        // `temperature` is Float32 in a.lance (row 0) and text in b.lance. `x` is in both.
        let dir = tempdir().unwrap();
        let text = array(Arc::new(StringArray::from(vec!["7", "warm"])), &[("x", 2)]);
        let b = vec![row(
            vec![("temperature", text), ("x", floats(&[1.0, 2.0], "x"))],
            "c",
        )];
        let location = write_pair(dir.path(), vec![row0()], b, true).await;
        let error = create_error(&location, "").await;
        assert!(error.contains("type_widening_on_conflict"), "{error}");
        for value in ["take_first", "keep_first"] {
            let options = format!("'type_widening_on_conflict' '{value}'");
            let ctx = open(&location, &options).await;
            assert_eq!(column_type(&ctx, "temperature").await, DataType::Float32);
            // b.lance has the text values `7` and `warm`: 7 and null.
            let sum = number(&ctx, "SELECT sum(temperature) FROM t").await;
            assert_eq!(sum, 66.0 + 7.0);
            let sql =
                r#"SELECT count(*) FROM t WHERE "__shard" = 'b.lance' AND temperature IS NULL"#;
            assert_eq!(number(&ctx, sql).await, 1.0);
            // b.lance gets no Lance filter on temperature. Beacon filters its cast values.
            let sql = "SELECT temperature FROM t WHERE temperature > 5";
            check(&ctx, &[(sql, 12 + 2, 6 + 1)]).await;
        }
    }

    #[tokio::test]
    async fn take_first_reads_a_type_with_no_cast_as_null() {
        let dir = tempdir().unwrap();
        let flag = array(Arc::new(BooleanArray::from(vec![true, false])), &[("x", 2)]);
        let time = array(
            Arc::new(TimestampNanosecondArray::from(vec![1, 2])),
            &[("x", 2)],
        );
        let x = || floats(&[1.0, 2.0], "x");
        let a = vec![row(vec![("flag", flag), ("x", x())], "a")];
        let b = vec![row(vec![("flag", time), ("x", x())], "b")];
        let location = write_pair(dir.path(), a, b, false).await;
        let ctx = open(&location, "'type_widening_on_conflict' 'take_first'").await;
        assert_eq!(column_type(&ctx, "flag").await, DataType::Boolean);
        assert_eq!(number(&ctx, "SELECT count(flag) FROM t").await, 2.0);
        let sql = "SELECT count(x) FROM t WHERE flag IS NULL";
        assert_eq!(number(&ctx, sql).await, 2.0);
    }

    #[tokio::test]
    async fn widened_timestamps_filter_both_shards() {
        let dir = tempdir().unwrap();
        let second = 1_000_000_000;
        let seconds = Arc::new(TimestampSecondArray::from(vec![100, 200]));
        let nanos = Arc::new(TimestampNanosecondArray::from(vec![
            1000 * second,
            2000 * second,
        ]));
        let a = vec![row(vec![("time", array(seconds, &[("time", 2)]))], "a")];
        let b = vec![row(vec![("time", array(nanos, &[("time", 2)]))], "b")];
        let location = write_pair(dir.path(), a, b, true).await;
        let ctx = open(&location, "'widen_types' 'true'").await;
        let nanosecond = DataType::Timestamp(TimeUnit::Nanosecond, None);
        assert_eq!(column_type(&ctx, "time").await, nanosecond);
        let cases = [
            // a.lance: 200 s matches. b.lance: both values match.
            (
                "SELECT time FROM t WHERE time > TIMESTAMP '1970-01-01T00:02:30'",
                4,
                3,
            ),
            // The stats skip the row of a.lance.
            (
                "SELECT time FROM t WHERE time > TIMESTAMP '1970-01-01T00:08:20'",
                2,
                2,
            ),
        ];
        check(&ctx, &cases).await;
    }

    /// Writes `rows` with stats in one commit, so they share one fragment. Returns the URI.
    async fn write_one_commit(dir: &TempDir, rows: Vec<nd_arrow_array::NdRecordBatch>) -> String {
        let uri = dir.path().join("one.lance").to_str().unwrap().to_string();
        let options = lance_nd::WriteOptions {
            stats: true,
            ..lance_nd::WriteOptions::default()
        };
        let rows: Vec<_> = rows.into_iter().map(Ok).collect();
        Box::pin(lance_nd::write(&uri, stream::iter(rows), &options))
            .await
            .unwrap();
        uri
    }

    /// The options of a table with a statistics table and one scan partition.
    const WITH_STATISTICS: &str =
        "'partitions' '1', 'statistics_columns' 'temperature, .id, temperature.units'";

    #[tokio::test]
    async fn statistics_select_rows() {
        let dir = tempdir().unwrap();
        let uri = write_one_commit(&dir, vec![row0(), row1(), row2()]).await;
        let plain = open(&uri, "'partitions' '1'").await;
        let ctx = open(&uri, WITH_STATISTICS).await;
        let cases = [
            // Only row 2 has a temperature above 50. Row 1 has no temperature.
            ("SELECT temperature FROM t WHERE temperature > 50", 8, 8),
            // The scan reads row 0 whole.
            ("SELECT temperature FROM t WHERE temperature < 5", 12, 5),
            (
                r#"SELECT temperature FROM t WHERE ".id" IN ('a', 'c') AND temperature > 50"#,
                8,
                8,
            ),
            (
                r#"SELECT temperature FROM t WHERE "temperature.units" = 'K'"#,
                12,
                12,
            ),
            (r#"SELECT pressure FROM t WHERE ".id" = 'b'"#, 3, 3),
            // A query of attributes only takes the global attributes.
            (r#"SELECT ".id" FROM t WHERE ".id" = 'a'"#, 1, 1),
        ];
        check(&ctx, &cases).await;
        for (sql, _, result) in cases {
            assert_eq!(rows(&plain, sql).await, result, "{sql}");
        }
        // The statistics table selects one row of the fragment.
        let sql = r#"SELECT temperature FROM t WHERE ".id" = 'c'"#;
        let partitions = scan_partitions(&ctx, sql).await;
        assert_eq!(partitions.len(), 1, "{partitions:?}");
        assert_eq!(selected_rows(&partitions[0]), 1, "{partitions:?}");
    }

    /// The number of rows that the statistics table selects in the debug text of a partition.
    fn selected_rows(partition: &str) -> usize {
        let start = partition.rfind("Some([").expect("selected rows") + "Some([".len();
        let end = start + partition[start..].find(']').unwrap();
        partition[start..end]
            .split(',')
            .filter(|s| !s.trim().is_empty())
            .count()
    }

    #[tokio::test]
    async fn statistics_without_a_covered_filter_scan() {
        let dir = tempdir().unwrap();
        let uri = write_one_commit(&dir, vec![row0(), row1(), row2()]).await;
        let ctx = open(&uri, WITH_STATISTICS).await;
        // `pressure` is not in the statistics, so the scan uses the stats of Lance.
        let sql = "SELECT pressure FROM t WHERE pressure > 2";
        let partitions = scan_partitions(&ctx, sql).await;
        assert!(partitions[0].contains("None)"), "{partitions:?}");
        assert_eq!(rows(&ctx, sql).await, 1);
        assert_eq!(rows(&ctx, r#"SELECT ".id" FROM t"#).await, 3);
    }

    #[tokio::test]
    async fn statistics_read_new_fragments() {
        let dir = tempdir().unwrap();
        let uri = write_one_commit(&dir, vec![row0(), row1()]).await;
        let ctx = open(&uri, WITH_STATISTICS).await;
        let sql = r#"SELECT temperature FROM t WHERE ".id" = 'c'"#;
        assert_eq!(rows(&ctx, sql).await, 0);
        append(&uri, row2(), true).await;
        assert_eq!(rows(&ctx, sql).await, 8);
        let partitions = scan_partitions(&ctx, sql).await;
        assert_eq!(selected_rows(&partitions[0]), 1, "{partitions:?}");
    }

    #[tokio::test]
    async fn statistics_columns_must_be_columns() {
        let dir = tempdir().unwrap();
        let uri = write_fixture(dir.path()).await;
        let error = create_error(&uri, "'statistics_columns' 'temperature, nothing'").await;
        assert!(
            error.contains("`nothing`, which is not a column"),
            "{error}"
        );
        // The fixture has no stats.
        let error = create_error(&uri, "'statistics_columns' 'temperature'").await;
        assert!(error.contains("no stats for it"), "{error}");
        let ctx = open(&uri, "'statistics_columns' '.id'").await;
        assert_eq!(
            rows(&ctx, r#"SELECT ".id" FROM t WHERE ".id" = 'a'"#).await,
            1
        );
    }
}
