//! Beacon plugin with the table type `lance_nd`: it reads a lance-nd table as flat rows.

mod filter;
#[cfg(test)]
mod fixture;
mod flatten;
mod fragments;
mod location;
mod schema;
mod shard;
mod statistics;
mod stream;
mod table;

use beacon_plugin_sdk::datafusion::common::DataFusionError;

/// `error` of another library as a DataFusion error.
fn external(error: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

beacon_plugin_sdk::export_plugin!(tables = table::tables);
