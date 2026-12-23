//! One scan partition: groups of Lance fragments of one or more shards, read as flat record batches.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

use beacon_plugin_sdk::datafusion::arrow::array::RecordBatch;
use beacon_plugin_sdk::datafusion::arrow::datatypes::SchemaRef;
use beacon_plugin_sdk::datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use beacon_plugin_sdk::datafusion::common::{DataFusionError, Result};
use beacon_plugin_sdk::datafusion::execution::{SendableRecordBatchStream, TaskContext};
use beacon_plugin_sdk::datafusion::logical_expr::Expr;
use beacon_plugin_sdk::datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use beacon_plugin_sdk::datafusion::physical_plan::streaming::PartitionStream;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt, stream};
use lance::Dataset;
use lance::dataset::{ProjectionRequest, TakeBuilder};
use lance::datatypes::Field as LanceField;
use lance::table::format::Fragment;
use lance_nd::RowDecoder;
use nd_arrow_array::NdRecordBatch;
use nd_arrow_array::extension::{ATTRS_FIELD, GLOBAL_ATTRIBUTES_FIELD};

use crate::external;
use crate::flatten::{FlatBatches, is_no_grid};
use crate::schema::Column;

/// The fragments of one shard that a partition reads.
#[derive(Clone)]
pub struct ShardPart {
    /// The value of the `__shard` column.
    pub name: Arc<str>,
    pub dataset: Arc<Dataset>,
    pub fragments: Vec<Fragment>,
    /// A filter on the Lance columns of this shard. lance-nd prunes its value parts with the stats.
    pub filter: Option<Expr>,
    /// A filter on the stats columns that keeps only the rows with each needed variable.
    pub present: Option<Expr>,
    /// The rows to read from each fragment, by fragment id, when a statistics table selected
    /// them. The part then reads these rows and applies no Lance filter.
    pub rows: Option<RowSelection>,
    /// The variables of this shard that the scan reads.
    pub read: Vec<String>,
    /// The source of each field of the projected schema in this shard.
    pub columns: Arc<[Column]>,
}

/// The row addresses to read from each fragment, by fragment id.
pub type RowSelection = Arc<HashMap<u64, Arc<[u64]>>>;

/// Reads its shard parts one after another and flattens each row onto its grid.
pub struct LanceNdPartition {
    pub parts: Vec<ShardPart>,
    /// The projected schema.
    pub schema: SchemaRef,
    pub scan: ScanOptions,
}

/// How each Lance scan of a partition reads.
#[derive(Clone, Copy, Debug)]
pub struct ScanOptions {
    /// The Lance batches that one scan decodes, and reads, ahead of its consumer.
    pub read_ahead: usize,
    /// The most rows in one Lance batch. Lance decodes and copies each batch whole.
    pub batch_rows: usize,
    /// `true` to skip a row whose selected variables have no common grid.
    pub skip_unbroadcastable: bool,
}

/// The most bytes in one Lance batch. A larger row is a batch of its own.
const BATCH_BYTES: u64 = 8 << 20;

impl Default for ScanOptions {
    // Small rows read together, and `BATCH_BYTES` keeps a large row in a batch of its own.
    fn default() -> Self {
        Self {
            read_ahead: 1,
            batch_rows: 64,
            skip_unbroadcastable: false,
        }
    }
}

impl fmt::Debug for LanceNdPartition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut list = f.debug_list();
        for part in &self.parts {
            let ids: Vec<u64> = part.fragments.iter().map(|fragment| fragment.id).collect();
            let filter = part.filter.as_ref().map(|e| e.to_string());
            // The selected rows, as row offsets in their fragment.
            let rows = part.rows.as_ref().map(|selection| {
                let mut offsets = Vec::new();
                for fragment in &part.fragments {
                    let rows = selection.get(&fragment.id).map_or(&[][..], |r| &r[..]);
                    offsets.extend(rows.iter().map(|address| address & u64::from(u32::MAX)));
                }
                offsets
            });
            list.entry(&(&*part.name, ids, filter, rows));
        }
        list.finish()
    }
}

/// The column and the field names of a column or a `get_field` path.
fn field_path(expr: &Expr) -> Option<(&str, Vec<&str>)> {
    match expr {
        Expr::Column(column) => Some((column.name.as_str(), Vec::new())),
        Expr::ScalarFunction(function) if function.name() == "get_field" => {
            let (base, names) = function.args.split_first()?;
            let (column, mut path) = field_path(base)?;
            for name in names {
                let Expr::Literal(value, _) = name else {
                    return None;
                };
                path.push(value.try_as_str()??);
            }
            Some((column, path))
        }
        _ => None,
    }
}

/// The attribute keys of one struct that a scan reads.
#[derive(Default)]
struct KeySet {
    /// `true` when the scan reads the struct whole.
    all: bool,
    keys: HashSet<String>,
}

impl KeySet {
    /// Adds `key`. Without a key, the scan reads the struct whole.
    fn add(&mut self, key: Option<&str>) {
        match key {
            Some(key) => {
                self.keys.insert(key.to_string());
            }
            None => self.all = true,
        }
    }

    fn is_empty(&self) -> bool {
        !self.all && self.keys.is_empty()
    }

    fn holds(&self, key: &str) -> bool {
        self.all || self.keys.contains(key)
    }
}

/// The attribute keys that a scan reads.
#[derive(Default)]
struct Keys {
    global: KeySet,
    /// The keys of each variable.
    variable: HashMap<String, KeySet>,
}

impl Keys {
    /// The keys that `columns` and `filters` read.
    fn of(columns: &[Column], filters: [Option<&Expr>; 2]) -> Self {
        let mut keys = Self::default();
        for column in columns {
            match column {
                Column::Attribute(key) => keys.global.add(Some(key)),
                Column::VariableAttribute { variable, key } => {
                    keys.of_variable(variable).add(Some(key))
                }
                Column::Variable(_) | Column::Shard | Column::Absent => {}
            }
        }
        for filter in filters.into_iter().flatten() {
            filter
                .apply(|expr| Ok(keys.add_path(expr)))
                .expect("the visit does not fail");
        }
        keys
    }

    fn of_variable(&mut self, variable: &str) -> &mut KeySet {
        self.variable.entry(variable.to_string()).or_default()
    }

    /// Adds the key that `expr` reads, when `expr` is a field path.
    fn add_path(&mut self, expr: &Expr) -> TreeNodeRecursion {
        let Some((column, path)) = field_path(expr) else {
            return TreeNodeRecursion::Continue;
        };
        if column == GLOBAL_ATTRIBUTES_FIELD {
            self.global.add(path.first().copied());
        } else if path.first() == Some(&ATTRS_FIELD) {
            self.of_variable(column).add(path.get(1).copied());
        }
        // The path holds its column, so the visit does not go into it.
        TreeNodeRecursion::Jump
    }
}

/// `field` with only the children that `keys` holds.
fn with_keys(field: &LanceField, keys: &KeySet) -> LanceField {
    let mut kept = Vec::new();
    for child in &field.children {
        if keys.holds(&child.name) {
            kept.push(child.clone());
        }
    }
    // Lance cannot read a struct with no child, so the first child stays.
    if kept.is_empty() {
        kept.extend(field.children.first().cloned());
    }
    let mut field = field.clone();
    field.children = kept;
    field
}

/// The field of the variable `field` with only the attribute keys that `keys` holds.
fn variable_field(field: &LanceField, keys: &KeySet) -> LanceField {
    let mut field = field.clone();
    for child in field.children.iter_mut() {
        if child.name == ATTRS_FIELD {
            *child = with_keys(child, keys);
        }
    }
    field
}

/// The stored columns that the filters read, and the stats column of each of them.
fn filter_columns(filters: [Option<&Expr>; 2]) -> HashSet<String> {
    let mut names = HashSet::new();
    for filter in filters.into_iter().flatten() {
        for column in filter.column_refs() {
            // lance-nd prunes a filter on a variable with the stats column of the variable.
            names.insert(lance_nd::stats_column(&column.name));
            names.insert(column.name.clone());
        }
    }
    names
}

/// A view of `dataset` that has only the columns and the attribute keys that a scan uses.
///
/// Lance makes the plan of each scan from all columns of the table, and lance-nd reads all
/// attributes of a row. A table can have 20,000 variables and hundreds of attribute keys, and
/// a scan reads a small number of them.
fn narrow(
    dataset: &Dataset,
    read: &[String],
    columns: &[Column],
    filters: [Option<&Expr>; 2],
) -> Dataset {
    let mut names = filter_columns(filters);
    names.extend(read.iter().cloned());
    let keys = Keys::of(columns, filters);
    let no_keys = KeySet::default();
    let mut fields = Vec::new();
    for field in &dataset.manifest.schema.fields {
        if field.name == GLOBAL_ATTRIBUTES_FIELD {
            // A scan that reads no global attribute does not read the column.
            if !keys.global.is_empty() {
                fields.push(with_keys(field, &keys.global));
            }
        } else if names.contains(&field.name) {
            let used = keys.variable.get(&field.name).unwrap_or(&no_keys);
            fields.push(variable_field(field, used));
        }
    }
    view(dataset, fields)
}

/// A view of `dataset` whose schema has only `fields`, a part of the stored fields.
///
/// The `attrs` child of each field is nullable in the view. With a non-nullable `attrs`, Lance
/// cannot read a variable when a data file of the fragment lacks the attribute keys of the read.
pub fn view(dataset: &Dataset, mut fields: Vec<LanceField>) -> Dataset {
    for field in &mut fields {
        for child in &mut field.children {
            if child.name == ATTRS_FIELD {
                child.nullable = true;
            }
        }
    }
    // The data files keep all columns. Lance reads a column by its field id.
    let mut manifest = dataset.manifest.as_ref().clone();
    manifest.schema = lance::datatypes::Schema {
        fields,
        metadata: dataset.manifest.schema.metadata.clone(),
    };
    let mut view = dataset.clone();
    view.manifest = Arc::new(manifest);
    view
}

/// Reads one shard part as flat record batches.
struct PartReader {
    part: ShardPart,
    /// The projected schema.
    schema: SchemaRef,
    batch_size: usize,
    scan: ScanOptions,
}

impl PartReader {
    /// The lance-nd rows of the part.
    async fn rows(&self) -> Result<BoxStream<'static, Result<NdRecordBatch>>> {
        let part = &self.part;
        if let Some(selection) = &part.rows {
            let dataset = narrow(&part.dataset, &part.read, &part.columns, [None, None]);
            // Lance cannot take rows without a column, so such a part scans its fragments.
            if !dataset.schema().fields.is_empty() {
                return self.taken(dataset, selection);
            }
        }
        let filters = [part.filter.as_ref(), part.present.as_ref()];
        let dataset = narrow(&part.dataset, &part.read, &part.columns, filters);
        let mut read = Vec::new();
        for name in &part.read {
            read.push(name.as_str());
        }
        let mut scanner = lance_nd::scan(&dataset)
            .project(&read)
            .fragments(part.fragments.clone())
            .batch_size(self.scan.batch_rows)
            .batch_size_bytes(BATCH_BYTES)
            .decode_parallelism(self.scan.read_ahead)
            .batch_readahead(self.scan.read_ahead);
        if let Some(filter) = &part.filter {
            scanner = scanner.filter_expr(filter.clone());
        }
        if let Some(present) = &part.present {
            scanner = scanner.lance_filter(present.clone());
        }
        let rows = scanner.try_into_stream().await.map_err(external)?;
        Ok(rows.map_err(external).boxed())
    }

    /// The rows of `selection` in the fragments of the part, read by row address from `dataset`.
    /// `batch_rows` rows go in one take, and `read_ahead` takes run at the same time.
    fn taken(
        &self,
        dataset: Dataset,
        selection: &RowSelection,
    ) -> Result<BoxStream<'static, Result<NdRecordBatch>>> {
        let dataset = Arc::new(dataset);
        let projection = ProjectionRequest::from_schema(dataset.schema().clone());
        let plan = projection.into_projection_plan(Arc::clone(&dataset));
        let plan = Arc::new(plan.map_err(external)?);
        let mut addresses = Vec::new();
        for fragment in &self.part.fragments {
            if let Some(rows) = selection.get(&fragment.id) {
                addresses.extend(rows.iter().copied());
            }
        }
        let mut chunks = Vec::new();
        for chunk in addresses.chunks(self.scan.batch_rows) {
            chunks.push(chunk.to_vec());
        }
        let rows = stream::iter(chunks)
            .map(move |chunk| {
                let take = TakeBuilder::try_new_from_addresses(
                    Arc::clone(&dataset),
                    chunk,
                    Arc::clone(&plan),
                );
                async move {
                    let batch = take.map_err(external)?.execute().await.map_err(external)?;
                    let rows = RowDecoder::try_new(&batch).map_err(external)?;
                    rows.into_rows()
                        .collect::<lance_nd::Result<Vec<_>>>()
                        .map_err(external)
                }
            })
            .buffered(self.scan.read_ahead)
            .map_ok(|rows| stream::iter(rows.into_iter().map(Ok)))
            .try_flatten();
        Ok(rows.boxed())
    }

    /// The flat batches of `row`, or `None` for a row that the scan skips.
    fn flatten(&self, row: Result<NdRecordBatch>) -> Result<Option<FlatBatches>> {
        let batches = FlatBatches::try_new(
            row?,
            Arc::clone(&self.schema),
            Arc::clone(&self.part.columns),
            Arc::clone(&self.part.name),
            self.batch_size,
        );
        match batches {
            Ok(batches) => Ok(Some(batches)),
            // The row gives no output, and the scan reads on.
            Err(error) if self.scan.skip_unbroadcastable && is_no_grid(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// `error` with the name of the shard.
    fn named(&self, error: DataFusionError) -> DataFusionError {
        error.context(format!("lance-nd table {}", self.part.name))
    }
}

/// The flat record batches of one shard part.
fn read_part(reader: PartReader) -> BoxStream<'static, Result<RecordBatch>> {
    let reader = Arc::new(reader);
    let opener = Arc::clone(&reader);
    let flattener = Arc::clone(&reader);
    stream::once(async move { opener.rows().await })
        .try_flatten()
        .map(move |row| flattener.flatten(row))
        .map_ok(|batches| stream::iter(batches.into_iter().flatten()))
        .try_flatten()
        .map_err(move |error| reader.named(error))
        .boxed()
}

impl PartitionStream for LanceNdPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let mut parts = Vec::new();
        for part in &self.parts {
            parts.push(read_part(PartReader {
                part: part.clone(),
                schema: Arc::clone(&self.schema),
                batch_size: ctx.session_config().batch_size(),
                scan: self.scan,
            }));
        }
        // The parts read one after another.
        let batches = stream::iter(parts).flatten();
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            batches,
        ))
    }
}
