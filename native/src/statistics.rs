//! The statistics table of a shard: for each lance-nd row, its row address and the values of the
//! statistics columns. A scan evaluates the parts of its filter that these columns cover, and
//! reads only the rows that can match. The table stays in memory.
//!
//! A variable gives its stats column, with the minimum and the maximum of each row. An attribute
//! gives its value. The batches keep the names and the nesting of the stored columns, so a
//! filter on the Lance columns works on them unchanged.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use beacon_plugin_sdk::datafusion::arrow::array::{
    AsArray, BooleanArray, RecordBatch, UInt64Array,
};
use beacon_plugin_sdk::datafusion::arrow::compute::{and, filter};
use beacon_plugin_sdk::datafusion::arrow::datatypes::{DataType, Field, Schema, UInt64Type};
use beacon_plugin_sdk::datafusion::common::{DFSchema, Result};
use beacon_plugin_sdk::datafusion::logical_expr::Expr;
use beacon_plugin_sdk::datafusion::physical_expr::PhysicalExpr;
use futures::TryStreamExt;
use lance::Dataset;
use lance::datatypes::Field as LanceField;
use lance::table::format::Fragment;
use nd_arrow_array::extension::{ATTRS_FIELD, GLOBAL_ATTRIBUTES_FIELD};

use crate::external;
use crate::fragments::physical;
use crate::schema::Column;
use crate::stream::view;

/// The row address column of Lance. Its high 32 bits are the fragment id.
const ROW_ADDRESS: &str = "_rowaddr";

/// The state of a fragment that its kept rows belong to. A compaction gives new fragment ids,
/// an added column gives a new data file, and a delete gives a new deletion file.
#[derive(Debug, Clone, PartialEq, Eq)]
struct FragmentState {
    files: usize,
    deletion: Option<u64>,
}

impl FragmentState {
    fn of(fragment: &Fragment) -> Self {
        Self {
            files: fragment.files.len(),
            deletion: fragment.deletion_file.as_ref().map(|file| file.id),
        }
    }
}

/// The kept rows of one fragment.
#[derive(Debug)]
struct Kept {
    state: FragmentState,
    batches: Vec<RecordBatch>,
}

/// The rows that a scan reads from one fragment, as row addresses in table order.
pub type Selection = Vec<(Fragment, Arc<[u64]>)>;

/// The statistics table of one shard.
#[derive(Debug)]
pub struct Statistics {
    /// The stored fields that the table reads, each with only the children that it uses.
    fields: Vec<LanceField>,
    /// The kept rows of each fragment id.
    fragments: Mutex<HashMap<u64, Kept>>,
}

impl Statistics {
    /// The statistics table of `columns` in `dataset`. `None` when the shard stores none of them.
    pub fn new(dataset: &Dataset, columns: &[Column]) -> Option<Self> {
        let fields = stored_fields(dataset, columns);
        if fields.is_empty() {
            return None;
        }
        Some(Self {
            fields,
            fragments: Mutex::default(),
        })
    }

    /// Reads the rows of each fragment of `dataset` that has no kept rows.
    pub async fn load(&self, dataset: &Dataset) -> Result<()> {
        let missing = self.missing(dataset);
        if missing.is_empty() {
            return Ok(());
        }
        let mut found: HashMap<u64, Vec<RecordBatch>> = HashMap::new();
        let view = view(dataset, self.fields.clone());
        let mut names = Vec::new();
        for field in &self.fields {
            names.push(field.name.as_str());
        }
        let mut scanner = view.scan();
        scanner.project(&names).map_err(external)?;
        scanner.with_fragments(missing.clone());
        scanner.with_row_address();
        let mut batches = scanner.try_into_stream().await.map_err(external)?;
        while let Some(batch) = batches.try_next().await.map_err(external)? {
            for (fragment, rows) in split(&batch)? {
                found.entry(fragment).or_default().push(rows);
            }
        }
        let mut kept = self.fragments.lock().expect("no panic with the lock");
        for fragment in missing {
            let state = FragmentState::of(&fragment);
            // A fragment without a live row keeps no batch.
            let batches = found.remove(&fragment.id).unwrap_or_default();
            kept.insert(fragment.id, Kept { state, batches });
        }
        Ok(())
    }

    /// The rows of `dataset` that can match all of `parts`, or `None` when the table covers no
    /// part. Each part is a filter on the Lance columns. A part that the table cannot evaluate
    /// does not select rows.
    pub async fn select(&self, dataset: &Dataset, parts: &[Expr]) -> Result<Option<Selection>> {
        let schema = self.schema();
        let df_schema = DFSchema::try_from(schema.clone())?;
        let mut checks: Vec<Arc<dyn PhysicalExpr>> = Vec::new();
        for part in parts {
            if let Ok(check) = physical(part.clone(), &df_schema) {
                checks.push(check);
            }
        }
        if checks.is_empty() {
            return Ok(None);
        }
        self.load(dataset).await?;
        let kept = self.fragments.lock().expect("no panic with the lock");
        let mut selection = Vec::new();
        for fragment in dataset.fragments().iter() {
            let Some(rows) = kept.get(&fragment.id) else {
                continue;
            };
            let mut addresses: Vec<u64> = Vec::new();
            for batch in &rows.batches {
                let matched = matches(&checks, batch)?;
                let column = batch
                    .column_by_name(ROW_ADDRESS)
                    .expect("each kept batch has row addresses");
                let picked = filter(column, &matched)?;
                addresses.extend(picked.as_primitive::<UInt64Type>().values().iter());
            }
            if !addresses.is_empty() {
                selection.push((fragment.clone(), addresses.into()));
            }
        }
        Ok(Some(selection))
    }

    /// The fragments of `dataset` whose rows are not kept, or kept for another state.
    fn missing(&self, dataset: &Dataset) -> Vec<Fragment> {
        let mut kept = self.fragments.lock().expect("no panic with the lock");
        let live: BTreeSet<u64> = dataset.fragments().iter().map(|f| f.id).collect();
        // A compaction or a delete removes fragments, and their rows go.
        kept.retain(|id, _| live.contains(id));
        let mut missing = Vec::new();
        for fragment in dataset.fragments().iter() {
            match kept.get(&fragment.id) {
                Some(rows) if rows.state == FragmentState::of(fragment) => {}
                _ => missing.push(fragment.clone()),
            }
        }
        missing
    }

    /// The Arrow schema of the kept batches.
    fn schema(&self) -> Schema {
        let mut fields: Vec<Field> = self.fields.iter().map(Field::from).collect();
        fields.push(Field::new(ROW_ADDRESS, DataType::UInt64, true));
        Schema::new(fields)
    }
}

/// The result of all `checks` on `batch`. `filter` keeps only true rows, so a null result skips
/// the row, as the Lance filter does.
fn matches(checks: &[Arc<dyn PhysicalExpr>], batch: &RecordBatch) -> Result<BooleanArray> {
    let mut all: Option<BooleanArray> = None;
    for check in checks {
        let result = check.evaluate(batch)?.into_array(batch.num_rows())?;
        let result = result.as_boolean().clone();
        all = Some(match all {
            Some(before) => and(&before, &result)?,
            None => result,
        });
    }
    Ok(all.expect("at least one check"))
}

/// The rows of `batch` for each fragment id, from its row address column.
fn split(batch: &RecordBatch) -> Result<Vec<(u64, RecordBatch)>> {
    let addresses: &UInt64Array = batch
        .column_by_name(ROW_ADDRESS)
        .expect("the scan reads row addresses")
        .as_primitive();
    let mut parts = Vec::new();
    let mut start = 0;
    for index in 1..=addresses.len() {
        let end = index == addresses.len();
        if end || addresses.value(index) >> 32 != addresses.value(start) >> 32 {
            let fragment = addresses.value(start) >> 32;
            parts.push((fragment, batch.slice(start, index - start)));
            start = index;
        }
    }
    Ok(parts)
}

/// The stored fields of `columns`, each with only the children that the columns use: the
/// stats column of each variable, the global attributes with the selected keys, and each
/// variable with only the selected keys of its attributes.
fn stored_fields(dataset: &Dataset, columns: &[Column]) -> Vec<LanceField> {
    let mut stats = BTreeSet::new();
    let mut global = BTreeSet::new();
    let mut variable: HashMap<&str, BTreeSet<&str>> = HashMap::new();
    for column in columns {
        match column {
            Column::Variable(name) => {
                stats.insert(lance_nd::stats_column(name));
            }
            Column::Attribute(key) => {
                global.insert(key.as_str());
            }
            Column::VariableAttribute {
                variable: name,
                key,
            } => {
                variable
                    .entry(name.as_str())
                    .or_default()
                    .insert(key.as_str());
            }
            Column::Shard | Column::Absent => {}
        }
    }
    let mut fields = Vec::new();
    for field in &dataset.schema().fields {
        if stats.contains(&field.name) {
            fields.push(field.clone());
        } else if field.name == GLOBAL_ATTRIBUTES_FIELD {
            fields.extend(with_children(field, &global));
        } else if let Some(keys) = variable.get(field.name.as_str()) {
            // Only the attributes of the variable, without its values.
            let attrs = field.children.iter().find(|c| c.name == ATTRS_FIELD);
            if let Some(attrs) = attrs.and_then(|attrs| with_children(attrs, keys)) {
                let mut field = field.clone();
                field.children = vec![attrs];
                fields.push(field);
            }
        }
    }
    fields
}

/// `field` with only the children named in `names`. `None` when it has none of them.
fn with_children(field: &LanceField, names: &BTreeSet<&str>) -> Option<LanceField> {
    let children: Vec<LanceField> = field
        .children
        .iter()
        .filter(|child| names.contains(child.name.as_str()))
        .cloned()
        .collect();
    if children.is_empty() {
        return None;
    }
    let mut field = field.clone();
    field.children = children;
    Some(field)
}
