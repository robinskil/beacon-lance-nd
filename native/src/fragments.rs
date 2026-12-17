//! The bounds of the stats columns of each fragment. A scan skips each fragment whose bounds
//! show that no row matches the filter, so Lance does not open the files of that fragment.

use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use beacon_plugin_sdk::datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, RecordBatch, StructArray, new_null_array,
};
use beacon_plugin_sdk::datafusion::arrow::compute::{and, concat, is_null};
use beacon_plugin_sdk::datafusion::arrow::datatypes::{DataType, Field, Schema, UInt64Type};
use beacon_plugin_sdk::datafusion::common::{DFSchema, Result, ScalarValue};
use beacon_plugin_sdk::datafusion::functions_aggregate::min_max::{MaxAccumulator, MinAccumulator};
use beacon_plugin_sdk::datafusion::logical_expr::execution_props::ExecutionProps;
use beacon_plugin_sdk::datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use beacon_plugin_sdk::datafusion::logical_expr::simplify::SimplifyContextBuilder;
use beacon_plugin_sdk::datafusion::logical_expr::utils::split_conjunction_owned;
use beacon_plugin_sdk::datafusion::logical_expr::{Accumulator, Expr};
use beacon_plugin_sdk::datafusion::optimizer::simplify_expressions::ExprSimplifier;
use beacon_plugin_sdk::datafusion::physical_expr::{PhysicalExpr, create_physical_expr};
use futures::TryStreamExt;
use lance::Dataset;
use lance::table::format::Fragment;

use crate::external;
use crate::stream::view;

/// The row address column of Lance. Its high 32 bits are the fragment id.
const ROW_ADDRESS: &str = "_rowaddr";

/// For each stats column and fragment id: the number of data files of the fragment, and one
/// row with the bounds of the fragment. A fragment with more files has new columns.
pub type Summaries = Mutex<Known>;

/// The kept bounds: stats column, then fragment id.
type Known = HashMap<String, HashMap<u64, (usize, ArrayRef)>>;

/// The bounds of one stats column in one fragment.
struct Bounds {
    /// `true` when a row has the variable.
    present: bool,
    /// `true` when a row has the variable and no counted value. Such a row has no bounds.
    open: bool,
    min: MinAccumulator,
    max: MaxAccumulator,
}

impl Bounds {
    fn try_new(value_type: &DataType) -> Result<Self> {
        Ok(Self {
            present: false,
            open: false,
            min: MinAccumulator::try_new(value_type)?,
            max: MaxAccumulator::try_new(value_type)?,
        })
    }

    /// Adds the rows of `stats`, a struct of `min` and `max`.
    fn add(&mut self, stats: &StructArray) -> Result<()> {
        if stats.null_count() == stats.len() {
            return Ok(());
        }
        self.present = true;
        let (min, max) = (stats.column(0), stats.column(1));
        let no_min = is_null(min)?;
        let unbounded = match stats.nulls() {
            Some(nulls) => and(&no_min, &BooleanArray::new(nulls.inner().clone(), None))?,
            None => no_min,
        };
        self.open |= unbounded.true_count() > 0;
        self.min.update_batch(std::slice::from_ref(min))?;
        self.max.update_batch(std::slice::from_ref(max))?;
        Ok(())
    }

    /// One bound of the fragment. An open fragment has a null bound.
    fn bound(&self, value: ScalarValue, child: &Field) -> Result<ArrayRef> {
        if self.open {
            return Ok(new_null_array(child.data_type(), 1));
        }
        value.to_array()
    }

    /// One row of `field`: null without the variable, and null bounds for an open fragment.
    fn row(mut self, field: &Field) -> Result<ArrayRef> {
        let DataType::Struct(children) = field.data_type() else {
            return Ok(new_null_array(field.data_type(), 1));
        };
        if !self.present {
            return Ok(new_null_array(field.data_type(), 1));
        }
        let (min, max) = (self.min.evaluate()?, self.max.evaluate()?);
        let min = self.bound(min, &children[0])?;
        let max = self.bound(max, &children[1])?;
        let row = StructArray::try_new(children.clone(), vec![min, max], None)?;
        Ok(Arc::new(row))
    }
}

/// `true` for a stats column of `min` and `max`.
fn is_bounds(field: &Field) -> bool {
    match field.data_type() {
        DataType::Struct(children) => {
            children.len() == 2 && children[0].name() == "min" && children[1].name() == "max"
        }
        _ => false,
    }
}

/// The stats field `name` of `dataset`.
fn stats_field(dataset: &Dataset, name: &str) -> Option<Field> {
    for field in &dataset.schema().fields {
        if field.name == name {
            return Some(Field::from(field));
        }
    }
    None
}

/// The parts of `expr` that `AND` joins.
pub(crate) fn and_parts(expr: Option<&Expr>) -> Vec<Expr> {
    match expr {
        Some(expr) => split_conjunction_owned(expr.clone()),
        None => Vec::new(),
    }
}

/// `true` when `expr` reads columns, and only stats columns.
fn reads_only_stats(expr: &Expr) -> bool {
    let columns = expr.column_refs();
    if columns.is_empty() {
        return false;
    }
    for column in columns {
        if lance_nd::stats_variable(&column.name).is_none() {
            return false;
        }
    }
    true
}

/// `filter` as a filter on the stats columns of its variables. `None` when no part of the
/// filter has bounds.
pub(crate) fn pruned(dataset: &Dataset, filter: &Expr) -> Result<Option<Expr>> {
    let mut fields = Vec::new();
    for column in filter.column_refs() {
        let name = lance_nd::stats_column(&column.name);
        if let Some(field) = stats_field(dataset, &name) {
            fields.push(field);
        }
    }
    lance_nd::prune_filter(filter, &Schema::new(fields)).map_err(external)
}

/// The parts of the scan filters that read only stats columns, as one expression.
fn stats_expr(
    dataset: &Dataset,
    filter: Option<&Expr>,
    present: Option<&Expr>,
) -> Result<Option<Expr>> {
    let mut parts = and_parts(present);
    if let Some(filter) = filter {
        parts.extend(and_parts(pruned(dataset, filter)?.as_ref()));
    }
    let mut kept = Vec::new();
    for part in parts {
        // A part on an attribute is exact for a row, and a fragment has no bounds for it.
        if reads_only_stats(&part) {
            kept.push(part);
        }
    }
    Ok(kept.into_iter().reduce(Expr::and))
}

/// The stats fields that `expr` reads, in name order. `None` when one of them has no bounds.
fn bounds_fields(dataset: &Dataset, expr: &Expr) -> Option<Vec<Field>> {
    let mut names = BTreeSet::new();
    for column in expr.column_refs() {
        names.insert(column.name.clone());
    }
    let mut fields = Vec::new();
    for name in names {
        let field = stats_field(dataset, &name)?;
        if !is_bounds(&field) {
            return None;
        }
        fields.push(field);
    }
    Some(fields)
}

/// A view of `dataset` that has only the stats columns `fields`.
fn stats_view(dataset: &Dataset, fields: &[Field]) -> Dataset {
    let mut stored = Vec::new();
    for column in &dataset.schema().fields {
        if fields.iter().any(|field| *field.name() == column.name) {
            stored.push(column.clone());
        }
    }
    view(dataset, stored)
}

/// The rows of one fragment that are next to each other in a batch.
struct Run {
    fragment: u64,
    start: usize,
    len: usize,
}

/// The runs of `batch`, from its row address column. A batch without that column has no run.
fn runs(batch: &RecordBatch) -> Vec<Run> {
    let Some(addresses) = batch.column_by_name(ROW_ADDRESS) else {
        return Vec::new();
    };
    let mut runs: Vec<Run> = Vec::new();
    for (index, address) in addresses
        .as_primitive::<UInt64Type>()
        .values()
        .iter()
        .enumerate()
    {
        let fragment = address >> 32;
        match runs.last_mut() {
            Some(run) if run.fragment == fragment => run.len += 1,
            _ => runs.push(Run {
                fragment,
                start: index,
                len: 1,
            }),
        }
    }
    runs
}

/// The bounds of one stats column, for each fragment id.
struct ColumnBounds {
    field: Field,
    fragments: HashMap<u64, Bounds>,
}

impl ColumnBounds {
    /// Adds the rows of `run` in `batch`.
    fn add(&mut self, batch: &RecordBatch, run: &Run) -> Result<()> {
        let Some(column) = batch.column_by_name(self.field.name()) else {
            return Ok(());
        };
        let DataType::Struct(children) = self.field.data_type() else {
            return Ok(());
        };
        let bounds = match self.fragments.entry(run.fragment) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(Bounds::try_new(children[0].data_type())?),
        };
        let rows = column.slice(run.start, run.len);
        bounds.add(rows.as_struct())
    }

    /// One row with the bounds of `fragment`.
    fn row(&mut self, fragment: &Fragment) -> Result<ArrayRef> {
        match self.fragments.remove(&fragment.id) {
            Some(bounds) => bounds.row(&self.field),
            // The fragment has no row.
            None => Ok(new_null_array(self.field.data_type(), 1)),
        }
    }
}

/// For each of `fields`: one row with the bounds of each of `fragments`, in fragment order.
/// Reads the stats columns of these fragments.
async fn summarize(
    dataset: &Dataset,
    fields: &[Field],
    fragments: &[Fragment],
) -> Result<Vec<Vec<ArrayRef>>> {
    let mut names = Vec::new();
    let mut columns = Vec::new();
    for field in fields {
        names.push(field.name().as_str());
        columns.push(ColumnBounds {
            field: field.clone(),
            fragments: HashMap::new(),
        });
    }
    // Lance makes the scan plan from all columns, so it gets only the stats columns.
    let dataset = stats_view(dataset, fields);
    let mut scanner = dataset.scan();
    scanner.project(&names).map_err(external)?;
    scanner.with_fragments(fragments.to_vec());
    scanner.with_row_address();
    let mut batches = scanner.try_into_stream().await.map_err(external)?;
    while let Some(batch) = batches.try_next().await.map_err(external)? {
        for run in runs(&batch) {
            for column in &mut columns {
                column.add(&batch, &run)?;
            }
        }
    }
    let mut all = Vec::new();
    for column in &mut columns {
        let mut rows = Vec::new();
        for fragment in fragments {
            rows.push(column.row(fragment)?);
        }
        all.push(rows);
    }
    Ok(all)
}

/// The kept bounds of `field` in `fragment`. `None` when the fragment has new data files.
fn known(known: &Known, field: &Field, fragment: &Fragment) -> Option<ArrayRef> {
    let (files, row) = known.get(field.name())?.get(&fragment.id)?;
    if *files != fragment.files.len() {
        return None;
    }
    Some(Arc::clone(row))
}

/// The fragments that have no kept bounds for one of `fields`.
fn missing(summaries: &Summaries, fields: &[Field], fragments: &[Fragment]) -> Vec<Fragment> {
    let summaries = summaries.lock().expect("no panic with the lock");
    let mut missing = Vec::new();
    for fragment in fragments {
        for field in fields {
            if known(&summaries, field, fragment).is_none() {
                missing.push(fragment.clone());
                break;
            }
        }
    }
    missing
}

/// Keeps `rows`, the result of `summarize` for `fields` and `fragments`.
fn keep(summaries: &Summaries, fields: &[Field], fragments: &[Fragment], rows: Vec<Vec<ArrayRef>>) {
    let mut summaries = summaries.lock().expect("no panic with the lock");
    for (field, rows) in fields.iter().zip(rows) {
        let column = summaries.entry(field.name().clone()).or_default();
        for (fragment, row) in fragments.iter().zip(rows) {
            column.insert(fragment.id, (fragment.files.len(), row));
        }
    }
}

/// One column for each of `fields`, with one row of bounds for each of `fragments`. `None`
/// when a fragment has no kept bounds.
fn bounds_columns(
    summaries: &Summaries,
    fields: &[Field],
    fragments: &[Fragment],
) -> Option<Vec<ArrayRef>> {
    let summaries = summaries.lock().expect("no panic with the lock");
    let mut columns = Vec::new();
    for field in fields {
        let mut rows = Vec::new();
        for fragment in fragments {
            rows.push(known(&summaries, field, fragment)?);
        }
        let mut parts: Vec<&dyn Array> = Vec::new();
        for row in &rows {
            parts.push(row.as_ref());
        }
        columns.push(concat(&parts).ok()?);
    }
    Some(columns)
}

/// The fragments of `dataset` that can have a row for `filter` and `present`, the filters of a
/// scan on the Lance columns. The first scan with a filter on a variable reads the stats
/// column of that variable in each fragment. `summaries` keeps the result for the next scans.
pub async fn kept(
    dataset: &Dataset,
    summaries: &Summaries,
    filter: Option<&Expr>,
    present: Option<&Expr>,
) -> Result<Vec<Fragment>> {
    let fragments = dataset.fragments().as_ref().clone();
    if fragments.is_empty() {
        return Ok(fragments);
    }
    let Some(expr) = stats_expr(dataset, filter, present)? else {
        return Ok(fragments);
    };
    let Some(fields) = bounds_fields(dataset, &expr) else {
        return Ok(fragments);
    };
    let new = missing(summaries, &fields, &fragments);
    if !new.is_empty() {
        let rows = summarize(dataset, &fields, &new).await?;
        keep(summaries, &fields, &new, rows);
    }
    let Some(columns) = bounds_columns(summaries, &fields, &fragments) else {
        return Ok(fragments);
    };
    // A filter that DataFusion cannot plan on the bounds keeps all fragments.
    let Ok(results) = matches(expr, fields, columns) else {
        return Ok(fragments);
    };
    let mut kept = Vec::new();
    for (fragment, result) in fragments.into_iter().zip(results.iter()) {
        // A null result gives no proof, so the fragment stays.
        if result != Some(false) {
            kept.push(fragment);
        }
    }
    Ok(kept)
}

/// The result of `expr` for each row of `columns`, one row per fragment.
fn matches(expr: Expr, fields: Vec<Field>, columns: Vec<ArrayRef>) -> Result<BooleanArray> {
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns)?;
    let df_schema = DFSchema::try_from(schema)?;
    let result = physical(expr, &df_schema)?
        .evaluate(&batch)?
        .into_array(batch.num_rows())?;
    Ok(result.as_boolean().clone())
}

/// `expr` as a physical expression on `df_schema`.
pub(crate) fn physical(expr: Expr, df_schema: &DFSchema) -> Result<Arc<dyn PhysicalExpr>> {
    let df_schema = Arc::new(df_schema.clone());
    let props = ExecutionProps::new();
    // The types of a shard can differ from the types of the literals.
    let context = SimplifyContextBuilder::default()
        .with_schema(Arc::clone(&df_schema))
        .build();
    let expr = ExprSimplifier::new(context).coerce(expr, &df_schema)?;
    let planning = PhysicalPlanningContext::default();
    create_physical_expr(&expr, &df_schema, &props, &planning)
}
