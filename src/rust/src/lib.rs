use arrow_ipc::writer::StreamWriter;
use extendr_api::prelude::*;
use futures::TryStreamExt;

use lancedb::index::scalar::FullTextSearchQuery;
use lancedb::query::{ExecutableQuery, QueryBase, Select};
use lancedb::rerankers::NormalizeMethod;

mod runtime;
use runtime::get_runtime;

// ---------------------------------------------------------------------------
// Connection wrapper
// ---------------------------------------------------------------------------

struct LanceConnection {
    inner: lancedb::Connection,
}

#[extendr]
impl LanceConnection {
    fn uri(&self) -> String {
        self.inner.uri().to_string()
    }
}

/// Connect to a LanceDB database at the given URI (directory path or cloud URI).
#[extendr]
fn rust_connect(uri: &str) -> ExternalPtr<LanceConnection> {
    let rt = get_runtime();
    let conn = rt
        .block_on(lancedb::connect(uri).execute())
        .expect("Failed to connect to LanceDB");
    ExternalPtr::new(LanceConnection { inner: conn })
}

/// Whether this build includes object-storage support.
#[extendr]
fn rust_has_cloud() -> bool {
    cfg!(feature = "cloud")
}

/// Connect with storage options and an optional read-consistency interval.
/// `storage_json`: JSON object of string options (e.g. region, endpoint).
/// `read_consistency_secs`: 0 = always check for new versions; NULL = default.
#[extendr]
fn rust_connect_opts(
    uri: &str,
    storage_json: &str,
    read_consistency_secs: Nullable<f64>,
) -> ExternalPtr<LanceConnection> {
    let rt = get_runtime();
    let opts: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(storage_json).expect("Invalid storage options JSON");
    let mut builder = lancedb::connect(uri);
    for (k, v) in &opts {
        builder = builder.storage_option(k.clone(), v.as_str().unwrap_or_default().to_string());
    }
    if let Nullable::NotNull(secs) = read_consistency_secs {
        builder = builder.read_consistency_interval(std::time::Duration::from_secs_f64(secs));
    }
    let conn = rt
        .block_on(builder.execute())
        .expect("Failed to connect to LanceDB");
    ExternalPtr::new(LanceConnection { inner: conn })
}

/// Return the URI of an open connection.
#[extendr]
fn rust_connection_uri(conn: &LanceConnection) -> String {
    conn.uri()
}

/// List table names in a connection.
#[extendr]
fn rust_table_names(conn: &LanceConnection) -> Vec<String> {
    let rt = get_runtime();
    rt.block_on(conn.inner.table_names().execute())
        .expect("Failed to list table names")
}

/// Drop a table from the database.
#[extendr]
fn rust_drop_table(conn: &LanceConnection, name: &str) {
    let rt = get_runtime();
    rt.block_on(conn.inner.drop_table(name, &[]))
        .expect("Failed to drop table");
}

// ---------------------------------------------------------------------------
// Table wrapper
// ---------------------------------------------------------------------------

struct LanceTable {
    inner: lancedb::Table,
}

#[extendr]
impl LanceTable {}

/// Open an existing table by name.
#[extendr]
fn rust_open_table(conn: &LanceConnection, name: &str) -> ExternalPtr<LanceTable> {
    let rt = get_runtime();
    let table = rt
        .block_on(conn.inner.open_table(name).execute())
        .expect("Failed to open table");
    ExternalPtr::new(LanceTable { inner: table })
}

/// Open a table with table-level storage options (override the connection's).
#[extendr]
fn rust_open_table_opts(
    conn: &LanceConnection,
    name: &str,
    storage_json: &str,
) -> ExternalPtr<LanceTable> {
    let rt = get_runtime();
    let opts: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(storage_json).expect("Invalid storage options JSON");
    let mut builder = conn.inner.open_table(name);
    for (k, v) in &opts {
        builder = builder.storage_option(k.clone(), v.as_str().unwrap_or_default().to_string());
    }
    let table = rt.block_on(builder.execute()).expect("Failed to open table");
    ExternalPtr::new(LanceTable { inner: table })
}

/// Create a table from Arrow IPC bytes (serialised RecordBatch stream from R).
#[extendr]
fn rust_create_table(
    conn: &LanceConnection,
    name: &str,
    ipc_bytes: Raw,
    mode: &str,
) -> ExternalPtr<LanceTable> {
    let rt = get_runtime();
    let (schema, batches) = ipc_to_batches(ipc_bytes.as_slice());
    let batch_reader =
        arrow_array::RecordBatchIterator::new(batches.into_iter().map(Ok), schema);

    let mut builder = conn.inner.create_table(
        name,
        Box::new(batch_reader) as Box<dyn arrow_array::RecordBatchReader + Send>,
    );
    if mode == "overwrite" {
        builder = builder.mode(lancedb::database::CreateTableMode::Overwrite);
    }

    let table = rt
        .block_on(builder.execute())
        .expect("Failed to create table");
    ExternalPtr::new(LanceTable { inner: table })
}

/// Return the table name.
#[extendr]
fn rust_table_name(table: &LanceTable) -> String {
    table.inner.name().to_string()
}

/// Return the schema as a JSON string.
#[extendr]
fn rust_table_schema_json(table: &LanceTable) -> String {
    let rt = get_runtime();
    let schema = rt.block_on(table.inner.schema()).expect("Failed to get schema");
    let fields: Vec<serde_json::Value> = schema
        .fields()
        .iter()
        .map(|f| {
            serde_json::json!({
                "name": f.name(),
                "type": format!("{:?}", f.data_type()),
                "nullable": f.is_nullable()
            })
        })
        .collect();
    serde_json::to_string(&fields).unwrap()
}

/// Count rows in the table, optionally with a filter.
#[extendr]
fn rust_count_rows(table: &LanceTable, filter: Nullable<String>) -> i64 {
    let rt = get_runtime();
    let f = match filter {
        Nullable::NotNull(s) => Some(s),
        _ => None,
    };
    rt.block_on(table.inner.count_rows(f))
        .expect("Failed to count rows") as i64
}

/// Rename a table (support depends on the database's catalog; local
/// listing databases may refuse).
#[extendr]
fn rust_rename_table(conn: &LanceConnection, old_name: &str, new_name: &str) {
    let rt = get_runtime();
    rt.block_on(conn.inner.rename_table(old_name, new_name, &[], &[]))
        .expect("Failed to rename table");
}

/// Create a shallow clone of a table at a version or tag.
/// `source_version` / `source_tag`: at most one may be set.
#[extendr]
fn rust_clone_table(
    conn: &LanceConnection,
    target_name: &str,
    source_uri: &str,
    source_version: Nullable<i64>,
    source_tag: Nullable<String>,
    shallow: bool,
) -> ExternalPtr<LanceTable> {
    let rt = get_runtime();
    let mut builder = conn.inner.clone_table(target_name, source_uri);
    if let Nullable::NotNull(v) = source_version {
        builder = builder.source_version(v as u64);
    }
    if let Nullable::NotNull(t) = source_tag {
        builder = builder.source_tag(t);
    }
    builder = builder.is_shallow(shallow);
    let table = rt
        .block_on(builder.execute())
        .expect("Failed to clone table");
    ExternalPtr::new(LanceTable { inner: table })
}

/// The table's URI (location on disk or object store).
#[extendr]
fn rust_table_uri(table: &LanceTable) -> String {
    let rt = get_runtime();
    rt.block_on(table.inner.uri()).expect("Failed to get table uri")
}

// ---------------------------------------------------------------------------
// Tags
// ---------------------------------------------------------------------------

/// List tags as JSON: [{"tag": "...", "version": N}, ...]
#[extendr]
fn rust_tags_list(table: &LanceTable) -> String {
    let rt = get_runtime();
    let out: Vec<serde_json::Value> = rt.block_on(async {
        let tags = table.inner.tags().await.expect("Failed to open tags");
        let map = tags.list().await.expect("Failed to list tags");
        let mut v: Vec<(String, u64)> =
            map.into_iter().map(|(k, c)| (k, c.version)).collect();
        v.sort_by(|a, b| a.0.cmp(&b.0));
        v.into_iter()
            .map(|(k, ver)| serde_json::json!({"tag": k, "version": ver}))
            .collect()
    });
    serde_json::to_string(&out).unwrap()
}

/// Create (`action` = "create") or move (`action` = "update") a tag.
#[extendr]
fn rust_tag_set(table: &LanceTable, tag: &str, version: i64, action: &str) {
    let rt = get_runtime();
    rt.block_on(async {
        let mut tags = table.inner.tags().await.expect("Failed to open tags");
        match action {
            "create" => tags.create(tag, version as u64).await,
            "update" => tags.update(tag, version as u64).await,
            _ => panic!("Unknown tag action: {}", action),
        }
        .expect("Failed to write tag");
    });
}

/// Delete a tag.
#[extendr]
fn rust_tag_delete(table: &LanceTable, tag: &str) {
    let rt = get_runtime();
    rt.block_on(async {
        let mut tags = table.inner.tags().await.expect("Failed to open tags");
        tags.delete(tag).await.expect("Failed to delete tag");
    });
}

/// Version number a tag points at.
#[extendr]
fn rust_tag_version(table: &LanceTable, tag: &str) -> i64 {
    let rt = get_runtime();
    rt.block_on(async {
        let tags = table.inner.tags().await.expect("Failed to open tags");
        tags.get_version(tag).await.expect("Failed to resolve tag") as i64
    })
}

/// Check out the version a tag points at.
#[extendr]
fn rust_checkout_tag(table: &LanceTable, tag: &str) {
    let rt = get_runtime();
    rt.block_on(table.inner.checkout_tag(tag))
        .expect("Failed to checkout tag");
}

// ---------------------------------------------------------------------------
// Data modification
// ---------------------------------------------------------------------------

/// Add data to an existing table from Arrow IPC bytes.
#[extendr]
fn rust_add_data(table: &LanceTable, ipc_bytes: Raw, mode: &str) {
    let rt = get_runtime();
    let (schema, batches) = ipc_to_batches(ipc_bytes.as_slice());
    let batch_reader =
        arrow_array::RecordBatchIterator::new(batches.into_iter().map(Ok), schema);

    let mut builder = table.inner.add(Box::new(batch_reader) as Box<dyn arrow_array::RecordBatchReader + Send>);
    if mode == "overwrite" {
        builder = builder.mode(lancedb::table::AddDataMode::Overwrite);
    }

    rt.block_on(builder.execute())
        .expect("Failed to add data to table");
}

/// Delete rows matching a predicate.
#[extendr]
fn rust_delete_rows(table: &LanceTable, predicate: &str) {
    let rt = get_runtime();
    rt.block_on(table.inner.delete(predicate))
        .expect("Failed to delete rows");
}

/// Update rows matching an optional predicate with SQL value expressions.
/// `where_clause`: SQL WHERE filter (empty string = all rows)
/// `columns_json`: JSON object mapping column names to SQL expressions
#[extendr]
fn rust_update_rows(table: &LanceTable, where_clause: &str, columns_json: &str) {
    let rt = get_runtime();
    let columns: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(columns_json).expect("Invalid columns JSON");

    let mut builder = table.inner.update();

    if !where_clause.is_empty() {
        builder = builder.only_if(where_clause);
    }

    for (col, val) in &columns {
        let expr = val.as_str().unwrap();
        builder = builder.column(col, expr);
    }

    rt.block_on(builder.execute())
        .expect("Failed to update rows");
}

/// Merge insert (upsert) data into a table.
#[extendr]
fn rust_merge_insert(
    table: &LanceTable,
    on_columns: Vec<String>,
    ipc_bytes: Raw,
    when_matched_update_all: bool,
    when_not_matched_insert_all: bool,
    when_not_matched_by_source_delete: bool,
) {
    let rt = get_runtime();
    let (schema, batches) = ipc_to_batches(ipc_bytes.as_slice());
    let batch_reader =
        arrow_array::RecordBatchIterator::new(batches.into_iter().map(Ok), schema);

    let on_refs: Vec<&str> = on_columns.iter().map(|s| s.as_str()).collect();
    let mut builder = table.inner.merge_insert(&on_refs);

    if when_matched_update_all {
        builder.when_matched_update_all(None);
    }
    if when_not_matched_insert_all {
        builder.when_not_matched_insert_all();
    }
    if when_not_matched_by_source_delete {
        builder.when_not_matched_by_source_delete(None);
    }

    rt.block_on(builder.execute(Box::new(batch_reader) as Box<dyn arrow_array::RecordBatchReader + Send>))
        .expect("Failed to merge insert");
}

// ---------------------------------------------------------------------------
// Indexing
// ---------------------------------------------------------------------------

/// Helper: parse distance metric string to DistanceType.
fn parse_distance_type(metric: &str) -> lancedb::DistanceType {
    match metric.to_lowercase().as_str() {
        "cosine" => lancedb::DistanceType::Cosine,
        "dot" => lancedb::DistanceType::Dot,
        "hamming" => lancedb::DistanceType::Hamming,
        _ => lancedb::DistanceType::L2,
    }
}

/// Create an index on the table with full configuration.
#[extendr]
fn rust_create_index(
    table: &LanceTable,
    columns: Vec<String>,
    index_type: &str,
    replace: bool,
    config_json: &str,
) {
    let rt = get_runtime();
    let cfg: serde_json::Value =
        serde_json::from_str(config_json).unwrap_or(serde_json::json!({}));

    let metric_str = cfg
        .get("metric")
        .and_then(|v| v.as_str())
        .unwrap_or("l2");
    let dist = parse_distance_type(metric_str);

    let get_u32 = |key: &str| -> Option<u32> {
        cfg.get(key).and_then(|v| v.as_u64()).map(|n| n as u32)
    };

    let index = match index_type.to_lowercase().as_str() {
        "btree" => lancedb::index::Index::BTree(Default::default()),
        "bitmap" => lancedb::index::Index::Bitmap(Default::default()),
        "label_list" => lancedb::index::Index::LabelList(Default::default()),
        "fts" => {
            let mut fts = lancedb::index::scalar::FtsIndexBuilder::default();
            if let Some(wp) = cfg.get("with_position").and_then(|v| v.as_bool()) {
                fts = fts.with_position(wp);
            }
            if let Some(bt) = cfg.get("base_tokenizer").and_then(|v| v.as_str()) {
                fts = fts.base_tokenizer(bt.to_string());
            }
            if let Some(lang) = cfg.get("language").and_then(|v| v.as_str()) {
                fts = fts.language(lang).expect("Failed to set FTS language");
            }
            if let Some(s) = cfg.get("stem").and_then(|v| v.as_bool()) {
                fts = fts.stem(s);
            }
            if let Some(rsw) = cfg.get("remove_stop_words").and_then(|v| v.as_bool()) {
                fts = fts.remove_stop_words(rsw);
            }
            if let Some(af) = cfg.get("ascii_folding").and_then(|v| v.as_bool()) {
                fts = fts.ascii_folding(af);
            }
            if let Some(mtl) = get_u32("max_token_length") {
                fts = fts.max_token_length(Some(mtl as usize));
            }
            if let Some(lc) = cfg.get("lower_case").and_then(|v| v.as_bool()) {
                fts = fts.lower_case(lc);
            }
            lancedb::index::Index::FTS(fts)
        }
        "ivf_pq" => {
            let mut b =
                lancedb::index::vector::IvfPqIndexBuilder::default().distance_type(dist);
            if let Some(np) = get_u32("num_partitions") {
                b = b.num_partitions(np);
            }
            if let Some(tps) = get_u32("target_partition_size") {
                b = b.target_partition_size(tps);
            }
            if let Some(nsv) = get_u32("num_sub_vectors") {
                b = b.num_sub_vectors(nsv);
            }
            if let Some(nb) = get_u32("num_bits") {
                b = b.num_bits(nb);
            }
            if let Some(sr) = get_u32("sample_rate") {
                b = b.sample_rate(sr);
            }
            if let Some(mi) = get_u32("max_iterations") {
                b = b.max_iterations(mi);
            }
            lancedb::index::Index::IvfPq(b)
        }
        "ivf_rq" => {
            let mut b =
                lancedb::index::vector::IvfRqIndexBuilder::default().distance_type(dist);
            if let Some(np) = get_u32("num_partitions") {
                b = b.num_partitions(np);
            }
            if let Some(tps) = get_u32("target_partition_size") {
                b = b.target_partition_size(tps);
            }
            if let Some(nb) = get_u32("num_bits") {
                b = b.num_bits(nb);
            }
            if let Some(sr) = get_u32("sample_rate") {
                b = b.sample_rate(sr);
            }
            if let Some(mi) = get_u32("max_iterations") {
                b = b.max_iterations(mi);
            }
            lancedb::index::Index::IvfRq(b)
        }
        "ivf_hnsw_flat" => {
            let mut b = lancedb::index::vector::IvfHnswFlatIndexBuilder::default()
                .distance_type(dist);
            if let Some(np) = get_u32("num_partitions") {
                b = b.num_partitions(np);
            }
            if let Some(sr) = get_u32("sample_rate") {
                b = b.sample_rate(sr);
            }
            if let Some(mi) = get_u32("max_iterations") {
                b = b.max_iterations(mi);
            }
            if let Some(m) = get_u32("m") {
                b = b.num_edges(m);
            }
            if let Some(efc) = get_u32("ef_construction") {
                b = b.ef_construction(efc);
            }
            lancedb::index::Index::IvfHnswFlat(b)
        }
        "ivf_flat" => {
            let mut b =
                lancedb::index::vector::IvfFlatIndexBuilder::default().distance_type(dist);
            if let Some(np) = get_u32("num_partitions") {
                b = b.num_partitions(np);
            }
            if let Some(sr) = get_u32("sample_rate") {
                b = b.sample_rate(sr);
            }
            if let Some(mi) = get_u32("max_iterations") {
                b = b.max_iterations(mi);
            }
            lancedb::index::Index::IvfFlat(b)
        }
        "ivf_hnsw_pq" => {
            let mut b = lancedb::index::vector::IvfHnswPqIndexBuilder::default()
                .distance_type(dist);
            if let Some(np) = get_u32("num_partitions") {
                b = b.num_partitions(np);
            }
            if let Some(nsv) = get_u32("num_sub_vectors") {
                b = b.num_sub_vectors(nsv);
            }
            if let Some(nb) = get_u32("num_bits") {
                b = b.num_bits(nb);
            }
            if let Some(sr) = get_u32("sample_rate") {
                b = b.sample_rate(sr);
            }
            if let Some(mi) = get_u32("max_iterations") {
                b = b.max_iterations(mi);
            }
            if let Some(m) = get_u32("m") {
                b = b.num_edges(m);
            }
            if let Some(efc) = get_u32("ef_construction") {
                b = b.ef_construction(efc);
            }
            lancedb::index::Index::IvfHnswPq(b)
        }
        "ivf_hnsw_sq" => {
            let mut b = lancedb::index::vector::IvfHnswSqIndexBuilder::default()
                .distance_type(dist);
            if let Some(np) = get_u32("num_partitions") {
                b = b.num_partitions(np);
            }
            if let Some(sr) = get_u32("sample_rate") {
                b = b.sample_rate(sr);
            }
            if let Some(mi) = get_u32("max_iterations") {
                b = b.max_iterations(mi);
            }
            if let Some(m) = get_u32("m") {
                b = b.num_edges(m);
            }
            if let Some(efc) = get_u32("ef_construction") {
                b = b.ef_construction(efc);
            }
            lancedb::index::Index::IvfHnswSq(b)
        }
        _ => lancedb::index::Index::Auto,
    };

    let col_refs: Vec<&str> = columns.iter().map(|s| s.as_str()).collect();
    let mut builder = table.inner.create_index(&col_refs, index);
    if replace {
        builder = builder.replace(true);
    }
    if let Some(name) = cfg.get("name").and_then(|v| v.as_str()) {
        builder = builder.name(name.to_string());
    }

    rt.block_on(builder.execute())
        .expect("Failed to create index");
}

/// List all indices on the table. Returns JSON array.
#[extendr]
fn rust_list_indices(table: &LanceTable) -> String {
    let rt = get_runtime();
    let indices = rt
        .block_on(table.inner.list_indices())
        .expect("Failed to list indices");

    let result: Vec<serde_json::Value> = indices
        .iter()
        .map(|idx| {
            serde_json::json!({
                "name": idx.name,
                "index_type": format!("{:?}", idx.index_type),
                "columns": idx.columns,
            })
        })
        .collect();
    serde_json::to_string(&result).unwrap()
}

/// Drop an index by name.
#[extendr]
fn rust_drop_index(table: &LanceTable, name: &str) {
    let rt = get_runtime();
    rt.block_on(table.inner.drop_index(name))
        .expect("Failed to drop index");
}

/// Index statistics as JSON (null if no such index).
#[extendr]
fn rust_index_stats(table: &LanceTable, name: &str) -> String {
    let rt = get_runtime();
    let st = rt
        .block_on(table.inner.index_stats(name))
        .expect("Failed to get index stats");
    match st {
        None => "null".to_string(),
        Some(s) => serde_json::json!({
            "num_indexed_rows": s.num_indexed_rows,
            "num_unindexed_rows": s.num_unindexed_rows,
            "index_type": format!("{:?}", s.index_type),
            "distance_type": s.distance_type.map(|d| format!("{:?}", d)),
            "num_indices": s.num_indices,
        })
        .to_string(),
    }
}

// ---------------------------------------------------------------------------
// Schema evolution
// ---------------------------------------------------------------------------

/// Add columns using SQL expressions.
#[extendr]
fn rust_add_columns(table: &LanceTable, transforms_json: &str) {
    let rt = get_runtime();
    let transforms: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(transforms_json).expect("Invalid transforms JSON");

    let pairs: Vec<(String, String)> = transforms
        .iter()
        .map(|(name, expr)| (name.clone(), expr.as_str().unwrap().to_string()))
        .collect();

    let transform = lancedb::table::NewColumnTransform::SqlExpressions(pairs);

    rt.block_on(table.inner.add_columns().transform(transform).execute())
        .expect("Failed to add columns");
}

/// Alter columns (rename, change nullability).
#[extendr]
fn rust_alter_columns(table: &LanceTable, alterations_json: &str) {
    let rt = get_runtime();
    let alts: Vec<serde_json::Value> =
        serde_json::from_str(alterations_json).expect("Invalid alterations JSON");

    let alterations: Vec<lancedb::table::ColumnAlteration> = alts
        .iter()
        .map(|a| {
            let path = a["path"].as_str().unwrap().to_string();
            let mut alt = lancedb::table::ColumnAlteration::new(path);
            if let Some(rename) = a.get("rename").and_then(|v| v.as_str()) {
                alt = alt.rename(rename.to_string());
            }
            if let Some(nullable) = a.get("nullable").and_then(|v| v.as_bool()) {
                alt = alt.set_nullable(nullable);
            }
            alt
        })
        .collect();

    rt.block_on(table.inner.alter_columns(&alterations))
        .expect("Failed to alter columns");
}

/// Drop columns from the table.
#[extendr]
fn rust_drop_columns(table: &LanceTable, columns: Vec<String>) {
    let rt = get_runtime();
    let col_refs: Vec<&str> = columns.iter().map(|s| s.as_str()).collect();
    rt.block_on(table.inner.drop_columns(&col_refs))
        .expect("Failed to drop columns");
}

// ---------------------------------------------------------------------------
// Versioning
// ---------------------------------------------------------------------------

/// Get the current version of the table.
#[extendr]
fn rust_table_version(table: &LanceTable) -> i64 {
    let rt = get_runtime();
    rt.block_on(table.inner.version())
        .expect("Failed to get table version") as i64
}

/// List all versions of the table. Returns JSON array.
#[extendr]
fn rust_list_versions(table: &LanceTable) -> String {
    let rt = get_runtime();
    let versions = rt
        .block_on(table.inner.list_versions())
        .expect("Failed to list versions");

    let result: Vec<serde_json::Value> = versions
        .iter()
        .map(|v| {
            serde_json::json!({
                "version": v.version,
                "timestamp": v.timestamp.to_string(),
                "metadata": v.metadata,
            })
        })
        .collect();
    serde_json::to_string(&result).unwrap()
}

/// Checkout a specific version by number.
#[extendr]
fn rust_checkout(table: &LanceTable, version: i64) {
    let rt = get_runtime();
    rt.block_on(table.inner.checkout(version as u64))
        .expect("Failed to checkout version");
}

/// Checkout the latest version.
#[extendr]
fn rust_checkout_latest(table: &LanceTable) {
    let rt = get_runtime();
    rt.block_on(table.inner.checkout_latest())
        .expect("Failed to checkout latest version");
}

/// Restore the currently checked-out version as a new version.
#[extendr]
fn rust_restore(table: &LanceTable) {
    let rt = get_runtime();
    rt.block_on(table.inner.restore())
        .expect("Failed to restore version");
}

// ---------------------------------------------------------------------------
// Optimization
// ---------------------------------------------------------------------------

/// Compact files in the table.
#[extendr]
fn rust_compact_files(table: &LanceTable) -> String {
    let rt = get_runtime();
    let _stats = rt
        .block_on(table.inner.optimize(lancedb::table::OptimizeAction::Compact {
            options: Default::default(),
            remap_options: None,
        }))
        .expect("Failed to compact files");
    "Compaction complete".to_string()
}

/// Run table optimization and return stats as JSON.
/// `action`: "all" (compact + prune + index), "compact", "prune", "index".
#[extendr]
fn rust_optimize(table: &LanceTable, action: &str, older_than_days: i64) -> String {
    use lancedb::table::OptimizeAction;
    let rt = get_runtime();
    let act = match action {
        "all" => OptimizeAction::All,
        "compact" => OptimizeAction::Compact {
            options: Default::default(),
            remap_options: None,
        },
        "prune" => OptimizeAction::Prune {
            older_than: if older_than_days > 0 {
                Some(lancedb::table::Duration::try_days(older_than_days).expect("Invalid duration"))
            } else {
                None
            },
            delete_unverified: Some(false),
            error_if_tagged_old_versions: None,
        },
        "index" => OptimizeAction::Index(Default::default()),
        other => panic!("Unknown optimize action: {}", other),
    };
    let st = rt
        .block_on(table.inner.optimize(act))
        .expect("Failed to optimize table");
    serde_json::json!({
        "compaction": st.compaction.map(|c| serde_json::json!({
            "fragments_removed": c.fragments_removed,
            "fragments_added": c.fragments_added,
            "files_removed": c.files_removed,
            "files_added": c.files_added,
        })),
        "prune": st.prune.map(|p| serde_json::json!({
            "bytes_removed": p.bytes_removed,
            "old_versions": p.old_versions,
        })),
    })
    .to_string()
}

/// Prune old versions.
#[extendr]
fn rust_cleanup_old_versions(table: &LanceTable, older_than_days: i64) {
    let rt = get_runtime();
    let days = if older_than_days > 0 { older_than_days } else { 7 };
    let duration = lancedb::table::Duration::try_days(days)
        .expect("Invalid duration");

    rt.block_on(table.inner.optimize(lancedb::table::OptimizeAction::Prune {
        older_than: Some(duration),
        delete_unverified: Some(false),
        error_if_tagged_old_versions: None,
    }))
    .expect("Failed to cleanup old versions");
}

// ---------------------------------------------------------------------------
// Query execution: the heart of lazy collect
// ---------------------------------------------------------------------------

/// Apply common QueryBase operations to any query builder.
fn apply_common_ops<Q: QueryBase>(mut builder: Q, ops: &[serde_json::Value]) -> Q {
    for op in ops {
        let op_type = op["op"].as_str().unwrap();
        match op_type {
            "where" => {
                let expr = op["expr"].as_str().unwrap();
                builder = builder.only_if(expr);
            }
            "select" => {
                let cols: Vec<String> = op["cols"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap().to_string())
                    .collect();
                builder = builder.select(Select::columns(
                    &cols.iter().map(|s| s.as_str()).collect::<Vec<_>>(),
                ));
            }
            "select_expr" => {
                let pairs: Vec<(String, String)> = op["exprs"]
                    .as_object()
                    .expect("select_expr op requires an 'exprs' object")
                    .iter()
                    .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_string()))
                    .collect();
                let refs: Vec<(&str, &str)> =
                    pairs.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
                builder = builder.select(Select::dynamic(&refs));
            }
            "limit" => {
                let n = op["n"].as_u64().unwrap() as usize;
                builder = builder.limit(n);
            }
            "offset" => {
                let n = op["n"].as_u64().unwrap() as usize;
                builder = builder.offset(n);
            }
            "postfilter" => {
                builder = builder.postfilter();
            }
            "fast_search" => {
                builder = builder.fast_search();
            }
            "with_row_id" => {
                builder = builder.with_row_id();
            }
            other => {
                panic!("Unsupported operation '{}'", other);
            }
        }
    }
    builder
}

/// Build a FullTextSearchQuery from the search config.
fn build_fts_query(search_cfg: &serde_json::Value) -> Option<FullTextSearchQuery> {
    search_cfg
        .get("fts_query")
        .and_then(|v| v.as_str())
        .map(|query_text| {
            let mut fts = FullTextSearchQuery::new(query_text.to_string());
            if let Some(cols) = search_cfg.get("fts_columns").and_then(|v| v.as_array()) {
                let col_strings: Vec<String> = cols
                    .iter()
                    .filter_map(|c| c.as_str().map(|s| s.to_string()))
                    .collect();
                if !col_strings.is_empty() {
                    fts = fts
                        .with_columns(&col_strings)
                        .expect("Failed to set FTS columns");
                }
            }
            fts
        })
}

/// Apply vector-search parameters common to "search" and "hybrid" modes.
fn apply_vector_params(
    mut builder: lancedb::query::VectorQuery,
    cfg: &serde_json::Value,
) -> lancedb::query::VectorQuery {
    if let Some(np) = cfg.get("nprobes").and_then(|v| v.as_u64()) {
        builder = builder.nprobes(np as usize).expect("nprobes must be > 0");
    }
    if let Some(n) = cfg.get("minimum_nprobes").and_then(|v| v.as_u64()) {
        builder = builder
            .minimum_nprobes(n as usize)
            .expect("invalid minimum_nprobes");
    }
    if let Some(n) = cfg.get("maximum_nprobes").and_then(|v| v.as_u64()) {
        builder = builder
            .maximum_nprobes(Some(n as usize))
            .expect("invalid maximum_nprobes");
    }
    if let Some(e) = cfg.get("search_effort").and_then(|v| v.as_f64()) {
        builder = builder.search_effort(e).expect("search_effort must be in [0, 1]");
    }
    if let Some(m) = cfg.get("approx_mode").and_then(|v| v.as_str()) {
        let mode = match m.to_lowercase().as_str() {
            "fast" => lancedb::ApproxMode::Fast,
            "accurate" => lancedb::ApproxMode::Accurate,
            _ => lancedb::ApproxMode::Normal,
        };
        builder = builder.approx_mode(mode);
    }
    if let Some(rf) = cfg.get("refine_factor").and_then(|v| v.as_u64()) {
        builder = builder.refine_factor(rf as u32);
    }
    if let Some(ef) = cfg.get("ef").and_then(|v| v.as_u64()) {
        builder = builder.ef(ef as usize);
    }
    if let Some(col) = cfg.get("column").and_then(|v| v.as_str()) {
        builder = builder.column(col);
    }
    if let Some(dt) = cfg.get("distance_type").and_then(|v| v.as_str()) {
        builder = builder.distance_type(parse_distance_type(dt));
    }
    builder
}

use lancedb::arrow::SendableRecordBatchStream;

struct QueryCursor(Option<SendableRecordBatchStream>);

enum Output {
    Bytes(Vec<u8>),
    Plan(String),
    Stream(SendableRecordBatchStream),
}

async fn run_query(
    builder: impl ExecutableQuery,
    action: &str,
) -> std::result::Result<Output, String> {
    match action {
        "explain" | "verbose" => builder.explain_plan(action == "verbose").await
            .map(Output::Plan).map_err(|e| format!("Failed to explain query: {e}")),
        "analyze" => builder.analyze_plan().await
            .map(Output::Plan).map_err(|e| format!("Failed to analyze query: {e}")),
        "collect" | "stream" => {
            let stream = builder.execute().await
                .map_err(|e| format!("Failed to execute query: {e}"))?;
            if action == "stream" {
                Ok(Output::Stream(stream))
            } else {
                stream_to_ipc_bytes(stream).await.map(Output::Bytes)
            }
        }
        _ => Err(format!("Unknown query action: {action}")),
    }
}

// Release the stream on completion, early return or an R callback error.
#[extendr]
fn rust_query_next(cursor: ExternalPtr<QueryCursor>, close: bool) -> Robj {
    let mut cursor = cursor;
    if close {
        cursor.0 = None;
        return ().into();
    }
    let Some(stream) = cursor.0.as_mut() else { return ().into() };
    match get_runtime().block_on(stream.try_next()) {
        Ok(Some(batch)) => {
            let encoded = (|| {
                let mut writer = StreamWriter::try_new(Vec::new(), &batch.schema())?;
                writer.write(&batch)?;
                writer.into_inner()
            })();
            match encoded {
                Ok(bytes) => Raw::from_bytes(&bytes).into(),
                Err(e) => format!("Failed to encode batch: {e}").into(),
            }
        }
        Ok(None) => {
            cursor.0 = None;
            ().into()
        }
        Err(e) => format!("Failed to read query batch: {e}").into(),
    }
}

/// Run the same query builder for all terminal operations.
#[extendr]
fn rust_execute_query(
    table: &LanceTable,
    mode: &str,
    qvec: Nullable<Vec<f64>>,
    ops_json: &str,
    search_config_json: &str,
    action: &str,
) -> Robj {
    let rt = get_runtime();
    let buf = rt.block_on(async {
        let ops: Vec<serde_json::Value> =
            serde_json::from_str(ops_json).map_err(|e| format!("Invalid operations: {e}"))?;
        let search_cfg: serde_json::Value = serde_json::from_str(search_config_json)
            .map_err(|e| format!("Invalid search config: {e}"))?;
        match mode {
            "search" => {
                let query_vec: Vec<f32> = match qvec {
                    Nullable::NotNull(v) => v.iter().map(|x| *x as f32).collect(),
                    _ => return Err("search mode requires a query vector".to_string()),
                };

                let width = search_cfg.get("query_width").and_then(|v| v.as_u64())
                    .map(|n| n as usize).unwrap_or(query_vec.len());
                if width == 0 || query_vec.is_empty() || query_vec.len() % width != 0 {
                    return Err("Invalid query matrix dimensions".to_string());
                }
                let (first, rest) = query_vec.split_at(width);
                let mut builder = table.inner.vector_search(first.to_vec())
                    .map_err(|e| format!("Failed to create vector search: {e}"))?;

                for row in rest.chunks_exact(width) {
                    builder = builder.add_query_vector(row.to_vec())
                        .map_err(|e| format!("Invalid query vector: {e}"))?;
                }
                builder = apply_vector_params(builder, &search_cfg);
                if search_cfg
                    .get("bypass_vector_index")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false)
                {
                    builder = builder.bypass_vector_index();
                }

                let dr_lower = search_cfg
                    .get("distance_range_lower")
                    .and_then(|v| v.as_f64())
                    .map(|v| v as f32);
                let dr_upper = search_cfg
                    .get("distance_range_upper")
                    .and_then(|v| v.as_f64())
                    .map(|v| v as f32);
                if dr_lower.is_some() || dr_upper.is_some() {
                    builder = builder.distance_range(dr_lower, dr_upper);
                }

                builder = apply_common_ops(builder, &ops);

                run_query(builder, action).await
            }
            "hybrid" => {
                let query_vec: Vec<f32> = match qvec {
                    Nullable::NotNull(v) => v.iter().map(|x| *x as f32).collect(),
                    _ => return Err("hybrid mode requires a query vector".to_string()),
                };

                let mut builder = table
                    .inner
                    .vector_search(query_vec)
                    .map_err(|e| format!("Failed to create hybrid search: {e}"))?;

                builder = apply_vector_params(builder, &search_cfg);

                // Add FTS component
                if let Some(fts) = build_fts_query(&search_cfg) {
                    builder = builder.full_text_search(fts);
                }

                // Normalization method for hybrid score merging
                if let Some(norm_str) = search_cfg.get("norm").and_then(|v| v.as_str()) {
                    let norm = match norm_str.to_lowercase().as_str() {
                        "score" => NormalizeMethod::Score,
                        _ => NormalizeMethod::Rank,
                    };
                    builder = builder.norm(norm);
                }

                if let Some(k) = search_cfg.get("rrf_k").and_then(|v| v.as_f64()) {
                    builder = builder.rerank(std::sync::Arc::new(
                        lancedb::rerankers::rrf::RRFReranker::new(k as f32),
                    ));
                }

                builder = apply_common_ops(builder, &ops);

                run_query(builder, action).await
            }
            "fts" | "scan" => {
                let mut builder = table.inner.query();

                if let Some(fts) = build_fts_query(&search_cfg) {
                    builder = builder.full_text_search(fts);
                }

                builder = apply_common_ops(builder, &ops);

                run_query(builder, action).await
            }
            _ => Err(format!("Unknown mode: {mode}")),
        }
    });
    // Signal errors in R after the runtime and IPC writer have unwound.
    match buf {
        Ok(Output::Bytes(bytes)) => Raw::from_bytes(&bytes).into(),
        Ok(Output::Plan(plan)) => list!(plan = plan).into(),
        Ok(Output::Stream(stream)) => ExternalPtr::new(QueryCursor(Some(stream))).into(),
        Err(message) => message.into(),
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Deserialize Arrow IPC stream bytes into schema + record batches.
fn ipc_to_batches(
    bytes: &[u8],
) -> (
    std::sync::Arc<arrow_schema::Schema>,
    Vec<arrow_array::RecordBatch>,
) {
    let cursor = std::io::Cursor::new(bytes);
    let reader = arrow_ipc::reader::StreamReader::try_new(cursor, None)
        .expect("Failed to read Arrow IPC stream");
    let schema = reader.schema();
    let batches: Vec<arrow_array::RecordBatch> = reader
        .into_iter()
        .map(|r| r.expect("Failed to read record batch"))
        .collect();
    (schema, batches)
}

/// Write the schema even when the query yields no batches.
async fn stream_to_ipc_bytes(
    mut stream: lancedb::arrow::SendableRecordBatchStream,
) -> std::result::Result<Vec<u8>, String> {
    let mut buf = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut buf, &stream.schema())
            .map_err(|e| format!("Failed to create IPC writer: {e}"))?;
        while let Some(batch) = stream.try_next().await
            .map_err(|e| format!("Failed to read query results: {e}"))?
        {
            writer.write(&batch).map_err(|e| format!("Failed to write batch: {e}"))?;
        }
        writer.finish().map_err(|e| format!("Failed to finish IPC stream: {e}"))?;
    }
    Ok(buf)
}

// Macro to generate wrappers
#[extendr]
fn rust_table_stats(table: &LanceTable) -> Robj {
    match get_runtime().block_on(table.inner.stats()) {
        Ok(stats) => {
            let fragments = stats.fragment_stats;
            let lengths = fragments.lengths;
            list!(
                total_bytes = stats.total_bytes as f64,
                num_rows = stats.num_rows as f64,
                num_deleted_rows = stats.num_deleted_rows.map_or(f64::na(), |n| n as f64),
                num_indices = stats.num_indices as f64,
                fragment_stats = list!(
                    num_fragments = fragments.num_fragments as f64,
                    num_small_fragments = fragments.num_small_fragments as f64,
                    lengths = list!(
                        min = lengths.min as f64, max = lengths.max as f64,
                        mean = lengths.mean as f64, p25 = lengths.p25 as f64,
                        p50 = lengths.p50 as f64, p75 = lengths.p75 as f64,
                        p99 = lengths.p99 as f64
                    )
                )
            ).into()
        }
        Err(error) => error.to_string().into(),
    }
}

fn maintenance_result(result: lancedb::Result<()>) -> Robj {
    match result {
        Ok(()) => ().into(),
        Err(error) => error.to_string().into(),
    }
}

#[extendr]
fn rust_prewarm_index(table: &LanceTable, index_name: &str) -> Robj {
    maintenance_result(get_runtime().block_on(table.inner.prewarm_index(index_name)))
}

#[extendr]
fn rust_prewarm_data(table: &LanceTable, columns: Nullable<Vec<String>>) -> Robj {
    let columns = match columns {
        Nullable::Null => None,
        Nullable::NotNull(columns) => Some(columns),
    };
    maintenance_result(get_runtime().block_on(table.inner.prewarm_data(columns)))
}

#[extendr]
fn rust_wait_for_index(table: &LanceTable, index_names: Vec<String>, timeout: f64) -> Robj {
    let Ok(timeout) = std::time::Duration::try_from_secs_f64(timeout) else {
        return "Index wait timeout is out of range".into();
    };
    let names: Vec<&str> = index_names.iter().map(String::as_str).collect();
    maintenance_result(get_runtime().block_on(table.inner.wait_for_index(&names, timeout)))
}

extendr_module! {
    mod lancedb;
    fn rust_table_stats;
    fn rust_prewarm_index;
    fn rust_prewarm_data;
    fn rust_wait_for_index;
    impl LanceConnection;
    impl LanceTable;
    fn rust_connect;
    fn rust_connect_opts;
    fn rust_has_cloud;
    fn rust_open_table_opts;
    fn rust_optimize;
    fn rust_connection_uri;
    fn rust_table_names;
    fn rust_drop_table;
    fn rust_open_table;
    fn rust_create_table;
    fn rust_table_name;
    fn rust_rename_table;
    fn rust_clone_table;
    fn rust_table_uri;
    fn rust_tags_list;
    fn rust_tag_set;
    fn rust_tag_delete;
    fn rust_tag_version;
    fn rust_checkout_tag;
    fn rust_index_stats;
    fn rust_table_schema_json;
    fn rust_count_rows;
    fn rust_add_data;
    fn rust_delete_rows;
    fn rust_update_rows;
    fn rust_merge_insert;
    fn rust_create_index;
    fn rust_list_indices;
    fn rust_drop_index;
    fn rust_add_columns;
    fn rust_alter_columns;
    fn rust_drop_columns;
    fn rust_table_version;
    fn rust_list_versions;
    fn rust_checkout;
    fn rust_checkout_latest;
    fn rust_restore;
    fn rust_compact_files;
    fn rust_cleanup_old_versions;
    fn rust_execute_query;
    fn rust_query_next;
}
