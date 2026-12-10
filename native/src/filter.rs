//! Translates DataFusion filters on the table columns into a filter on the Lance columns.

use std::collections::HashMap;

use beacon_plugin_sdk::datafusion::common::Column as DfColumn;
use beacon_plugin_sdk::datafusion::common::tree_node::{Transformed, TreeNode};
use beacon_plugin_sdk::datafusion::functions::core::expr_fn::get_field;
use beacon_plugin_sdk::datafusion::logical_expr::{BinaryExpr, Expr, Operator};
use nd_arrow_array::extension::{ATTRS_FIELD, GLOBAL_ATTRIBUTES_FIELD, VALUES_FIELD};

use crate::schema::Column;

/// The filter of `expr` on the Lance columns, or `None` when Lance cannot use `expr`.
///
/// A variable becomes `<variable>.values`, which lance-nd prunes with the stats. An attribute
/// becomes the path of its struct field, which filters a row exactly.
pub fn to_lance(expr: &Expr, columns: &[Column]) -> Option<Expr> {
    if !supported(expr) {
        return None;
    }
    let mut paths = HashMap::new();
    for column in expr.column_refs() {
        // Lance cannot use a filter that reads a column with no path.
        let path = path_of(&column.name, columns)?;
        paths.insert(column.name.clone(), path);
    }
    let lance = expr.clone().transform(|node| Ok(with_path(node, &paths)));
    Some(lance.ok()?.data)
}

/// The Lance column path of the table column `name`.
fn path_of(name: &str, columns: &[Column]) -> Option<Expr> {
    for column in columns {
        if column.name() == name {
            return lance_path(column);
        }
    }
    None
}

/// The path of `paths` in place of `expr`, when `expr` is a column.
fn with_path(expr: Expr, paths: &HashMap<String, Expr>) -> Transformed<Expr> {
    let Expr::Column(column) = &expr else {
        return Transformed::no(expr);
    };
    match paths.get(&column.name) {
        Some(path) => Transformed::yes(path.clone()),
        None => Transformed::no(expr),
    }
}

/// The stored column `name` as an expression.
fn root(name: &str) -> Expr {
    Expr::Column(DfColumn::new_unqualified(name))
}

/// The Lance column path of a table column, or `None` for a column that Lance does not store.
fn lance_path(column: &Column) -> Option<Expr> {
    match column {
        Column::Variable(name) => Some(get_field(root(name), VALUES_FIELD)),
        Column::Attribute(key) => Some(get_field(root(GLOBAL_ATTRIBUTES_FIELD), key.as_str())),
        Column::VariableAttribute { variable, key } => {
            let attrs = get_field(root(variable), ATTRS_FIELD);
            Some(get_field(attrs, key.as_str()))
        }
        Column::Shard | Column::Absent => None,
    }
}

/// `true` when Lance can plan the comparison or the logic operator `op`.
fn operator_supported(op: &Operator) -> bool {
    matches!(
        op,
        Operator::And
            | Operator::Or
            | Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
    )
}

/// `true` when Lance can plan the node `expr`. The check does not look at its children.
fn node_supported(expr: &Expr) -> bool {
    match expr {
        Expr::BinaryExpr(BinaryExpr { op, .. }) => operator_supported(op),
        Expr::Column(_)
        | Expr::Literal(..)
        | Expr::Not(_)
        | Expr::IsNull(_)
        | Expr::IsNotNull(_)
        | Expr::InList(_)
        | Expr::Between(_)
        | Expr::Like(_)
        | Expr::Cast(_)
        | Expr::TryCast(_) => true,
        _ => false,
    }
}

/// `true` when each node of `expr` is one that Lance can plan.
fn supported(expr: &Expr) -> bool {
    let unsupported = expr.exists(|node| Ok(!node_supported(node)));
    !unsupported.expect("the visit does not fail")
}

#[cfg(test)]
mod tests {
    use beacon_plugin_sdk::datafusion::functions::string::expr_fn::upper;
    use beacon_plugin_sdk::datafusion::prelude::{in_list, lit};

    use super::*;

    /// A column expression with `name` as it is, without a table qualifier.
    fn c(name: &str) -> Expr {
        Expr::Column(DfColumn::from_name(name))
    }

    fn lance(expr: &Expr) -> Option<Expr> {
        let columns = [
            Column::Variable("temperature".into()),
            Column::Attribute("id".into()),
            Column::Attribute("null".into()),
            Column::VariableAttribute {
                variable: "temperature".into(),
                key: "units".into(),
            },
            Column::Shard,
        ];
        to_lance(expr, &columns)
    }

    /// The field `names` of the stored column `column`.
    fn path(column: &str, names: &[&str]) -> Expr {
        let mut path = root(column);
        for name in names {
            path = get_field(path, *name);
        }
        path
    }

    #[test]
    fn supported_filters_map_to_lance_paths() {
        let id = || path("__global_attrs__", &["id"]);
        let values = || path("temperature", &["values"]);
        let units = path("temperature", &["attrs", "units"]);
        let ids = vec![lit("b"), lit("c")];
        let cases = [
            (c(".id").eq(lit("a")), id().eq(lit("a"))),
            (c("temperature.units").eq(lit("K")), units.eq(lit("K"))),
            (c("temperature").gt(lit(5.0)), values().gt(lit(5.0))),
            // A column with a table qualifier.
            (
                Expr::Column(DfColumn::new(Some("t"), ".id")).eq(lit("a")),
                id().eq(lit("a")),
            ),
            (
                c(".id").eq(lit("a")).or(c("temperature").gt(lit(5.0))),
                id().eq(lit("a")).or(values().gt(lit(5.0))),
            ),
            (
                !in_list(c(".id"), ids.clone(), false),
                !in_list(id(), ids, false),
            ),
            // A key that is a keyword.
            (
                c(".null").eq(lit("k")),
                path("__global_attrs__", &["null"]).eq(lit("k")),
            ),
        ];
        for (expr, expected) in cases {
            assert_eq!(lance(&expr), Some(expected), "{expr}");
        }
    }

    #[test]
    fn other_filters_are_not_pushed() {
        let cases = [
            upper(c(".id")).eq(lit("A")),
            (c("temperature") + lit(1.0)).gt(lit(5.0)),
            // `id` is not a column of the table.
            c("id").eq(lit("a")),
            c("__shard").eq(lit("a.lance")),
            c("__shard").eq(lit("a.lance")).or(c(".id").eq(lit("a"))),
        ];
        for expr in cases {
            assert_eq!(lance(&expr), None, "{expr}");
        }
    }
}
