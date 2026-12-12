mod acquisition;
mod observation;
mod projection_stage;
mod read_snapshot;

use read_snapshot::SnapshotConnection;

use std::{
    collections::{HashMap, HashSet},
    path::Path,
    str::FromStr,
    time::Duration,
};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use sea_orm::{
    ActiveModelTrait,
    ActiveValue::Set,
    ColumnTrait, Condition, ConnectOptions, ConnectionTrait, Database as SeaDatabase,
    DatabaseTransaction, EntityTrait, IntoActiveModel, ModelTrait, PaginatorTrait, QueryFilter,
    QueryOrder, QuerySelect, SqliteTransactionMode, Statement, TransactionOptions,
    TransactionTrait,
    sea_query::{Expr, OnConflict},
};
use sea_orm_migration::MigratorTrait;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use uuid::Uuid;

use crate::{
    dedupe::{CatalogMembership, RawSingleCoverage, ReleaseTrackIndex},
    entity::{
        artist_source, background_job, canonical_alias, canonical_artist, canonical_backfill_state,
        canonical_release, canonical_release_artist, canonical_release_credit, canonical_torrent,
        change_event, channel_config, channel_pack, channel_pack_item, channel_pack_receipt,
        channel_run, dedupe_catalog_membership, download_client_scan, download_event, download_job,
        download_release_link, external_release_link, import_supersession, import_task,
        library_admission, library_artist_projection, library_artist_release_projection,
        library_asset, library_asset_reference, library_projection_dirty, library_projection_state,
        library_release_projection, match_candidate, provider_state, release_source,
        release_track_index, runtime_preference, single_album_coverage, tracker_snapshot,
    },
    migration::Migrator,
    model::{
        ArtistCatalogPage, ArtistCatalogRole, ArtistCreditSource, ArtistRole, BackgroundJobCounts,
        BackgroundJobState, BackgroundJobStatus, BackgroundJobsOverview, CanonicalTorrent,
        ChannelBatchResult, ChannelConfig, ChannelPack, ChannelPackDecision, ChannelPackItem,
        ChannelPackSummary, ChannelRun, ChannelRunPhase, ChannelRunStatus, ChannelRunTrigger,
        DownloadIndexCounts, DownloadJob, DownloadProfile, DownloadState, ImportCleanupMode,
        ImportSupersession, ImportTask, ImportTaskCounts, ImportTaskState, ImportsPage,
        LibraryArtistSummary, LibraryAvailability, LibraryRelease, LiveDownloadStatus,
        ProviderCircuitState, ReleaseDetail, ReleaseDownload, ReleaseSummary, RuntimePreferences,
        TorrentVariant, TrumpedDownloadRef,
    },
    plex::PlexScanTarget,
};

tokio::task_local! {
    static JOB_CLAIM: (Uuid, String);
}

pub(crate) async fn run_with_job_claim<T>(
    job_id: Uuid,
    owner: String,
    operation: impl std::future::Future<Output = T>,
) -> T {
    JOB_CLAIM.scope((job_id, owner), operation).await
}

#[derive(Clone)]
pub struct Database {
    connection: SnapshotConnection,
    library_status: std::sync::Arc<tokio::sync::Mutex<Option<CachedLibraryStatus>>>,
}

struct CachedLibraryStatus {
    revision: (i64, i64),
    value: crate::model::LibraryIndexStatus,
}

#[derive(Debug, thiserror::Error)]
#[error("This idempotency key is already associated with a different download request")]
pub struct DownloadRequestConflict;

pub enum CleanupScanStatus {
    Complete,
    Pending,
    Failed,
}

pub enum PackDecisionResult {
    Committed(ChannelBatchResult),
    Conflict,
    CapacityChanged(String),
}

pub struct Cached<T> {
    pub value: T,
    pub fetched_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct StoredChangeEvent {
    pub id: i64,
    pub scopes: String,
    pub resources: String,
    pub reason: String,
    pub payload: Option<Value>,
}

#[derive(Debug, Clone, Copy)]
struct ReleaseIdentityMatch {
    release_id: Uuid,
    score: f64,
    auto_merge: bool,
}

fn ordered_uuid_strings(left: &str, right: &str) -> (String, String) {
    if left <= right {
        (left.to_owned(), right.to_owned())
    } else {
        (right.to_owned(), left.to_owned())
    }
}

fn generic_artist_name(name: &str) -> bool {
    matches!(
        name.trim(),
        "" | "various artists" | "various" | "va" | "unknown artist" | "unknown"
    )
}

fn artist_sort_name_for_projection(name: &str) -> String {
    let normalized = name.trim().to_lowercase();
    normalized
        .strip_prefix("the ")
        .unwrap_or(&normalized)
        .to_owned()
}

fn projection_facet<'a>(values: impl IntoIterator<Item = &'a str>) -> String {
    let mut values = values
        .into_iter()
        .map(|value| value.trim().to_lowercase())
        .filter(|value| !value.is_empty())
        .collect::<Vec<_>>();
    values.sort();
    values.dedup();
    format!("|{}|", values.join("|"))
}

fn projection_search_text(release: &LibraryRelease) -> String {
    std::iter::once(release.release.title.as_str())
        .chain(release.release.artist.as_deref())
        .chain(
            release
                .release
                .artists
                .iter()
                .map(|artist| artist.name.as_str()),
        )
        .map(|value| value.trim().to_lowercase())
        .filter(|value| !value.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

fn library_projection_semantic_document(document: &Value) -> Value {
    let mut document = document.clone();
    let Some(root) = document.as_object_mut() else {
        return document;
    };

    // Tracker cache freshness and qBittorrent observation timestamps are telemetry. They can be
    // useful in a detailed response, but neither changes what the local library contains. Ignore
    // them when deciding whether to publish a new projection revision.
    root.remove("provenance");
    if let Some(copies) = root.get_mut("releaseCopies").and_then(Value::as_array_mut) {
        for copy in copies {
            if let Some(copy) = copy.as_object_mut() {
                copy.remove("lastSeenAt");
            }
        }
    }
    if let Some(variants) = root.get_mut("variants").and_then(Value::as_array_mut) {
        for variant in variants {
            let Some(copies) = variant
                .get_mut("library")
                .and_then(|library| library.get_mut("copies"))
                .and_then(Value::as_array_mut)
            else {
                continue;
            };
            for copy in copies {
                if let Some(copy) = copy.as_object_mut() {
                    copy.remove("lastSeenAt");
                }
            }
        }
    }
    document
}

fn find_string_root(parent: &mut HashMap<String, String>, id: &str) -> String {
    let next = parent
        .entry(id.to_owned())
        .or_insert_with(|| id.to_owned())
        .clone();
    if next == id {
        return next;
    }
    let root = find_string_root(parent, &next);
    parent.insert(id.to_owned(), root.clone());
    root
}

fn union_strings(parent: &mut HashMap<String, String>, left: &str, right: &str) {
    let left_root = find_string_root(parent, left);
    let right_root = find_string_root(parent, right);
    if left_root != right_root {
        let (target, source) = if left_root <= right_root {
            (left_root, right_root)
        } else {
            (right_root, left_root)
        };
        parent.insert(source, target);
    }
}

#[derive(Debug, Clone)]
pub struct DownloadReleaseLink {
    pub client: String,
    pub info_hash: String,
    pub announce_host: Option<String>,
    pub torrent_name: Option<String>,
    pub tracker: Option<String>,
    pub torrent_id: Option<i64>,
    pub resolution_state: String,
}

pub struct LibraryRecord {
    pub release: Cached<ReleaseSummary>,
    pub variant: Option<crate::model::TorrentVariant>,
    pub client: String,
    pub info_hash: String,
    pub present: bool,
    pub library_added_at: DateTime<Utc>,
    pub completed_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
    pub missing_since: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct LibraryProjectionDirtyRecord {
    pub release_id: String,
    pub version: i64,
}

#[derive(Debug, Default)]
pub struct LibraryProjectionFilter {
    pub search_terms: Vec<String>,
    pub tracker: Option<String>,
    pub format: Option<String>,
    pub encoding: Option<String>,
    pub media: Option<String>,
    pub year: Option<i64>,
    pub release_type: Option<String>,
    pub availability: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ReleaseInventoryRecord {
    pub tracker: Option<String>,
    pub torrent_id: Option<i64>,
    pub present: bool,
    pub in_library: bool,
    pub live: Option<LiveDownloadStatus>,
}

pub struct IndexedDownload {
    pub release: Cached<ReleaseSummary>,
    pub variant: Option<crate::model::TorrentVariant>,
    #[allow(dead_code)]
    pub info_hash: String,
    pub live: Option<LiveDownloadStatus>,
    pub observed_at: Option<DateTime<Utc>>,
}

struct ResolvedDownloadMetadata {
    canonical_by_identity: HashMap<(String, i64), canonical_torrent::Model>,
    release_by_id: HashMap<String, canonical_release::Model>,
}

pub struct DownloadObservation {
    pub torrent_name: Option<String>,
    pub live: LiveDownloadStatus,
    pub announce_host: Option<String>,
    pub tracker: Option<String>,
    pub plex_target: Option<PlexScanTarget>,
}

// SQLite only permits one writer at a time. qBittorrent snapshots can contain thousands of
// downloads, so keep their transactions short enough for projection maintenance, heartbeats,
// provider state, and foreground mutations to make progress between batches.
const DOWNLOAD_WRITE_BATCH_SIZE: usize = 16;

#[derive(Debug, Clone)]
pub struct UnlinkedDownload {
    pub torrent_name: String,
    pub tracker: Option<String>,
    pub in_library: bool,
    pub live: LiveDownloadStatus,
}

pub struct CreateReplacementImport<'a> {
    pub request_key: Option<&'a str>,
    pub download_job_id: Option<Uuid>,
    pub target_client: Option<&'a str>,
    pub target_info_hash: Option<&'a str>,
    pub release_id: Option<Uuid>,
    pub tracker: &'a str,
    pub torrent_id: i64,
    pub display_name: &'a str,
    pub target_complete: bool,
    pub sources: &'a [TrumpedDownloadRef],
    pub cleanup_mode: ImportCleanupMode,
}

#[derive(Debug, Clone)]
pub struct TrackIndexJob {
    pub tracker: String,
    pub group_id: i64,
}

pub struct StoredTrackIndex {
    pub group_id: i64,
    pub state: String,
    pub index: Option<ReleaseTrackIndex>,
}

#[derive(Clone)]
pub struct StoredCoverage {
    pub state: String,
    pub coverage: Option<RawSingleCoverage>,
}

pub struct TrackIndexProgress {
    pub indexed: usize,
    pub pending: usize,
    pub resolving: usize,
    pub failed: usize,
}

#[derive(Debug, Clone)]
pub struct StoredProviderState {
    pub id: String,
    pub display_name: String,
    pub kind: String,
    pub state: ProviderCircuitState,
    pub reason_code: Option<String>,
    pub message: Option<String>,
    pub last_request_at: Option<DateTime<Utc>>,
    pub last_success_at: Option<DateTime<Utc>>,
    pub last_failure_at: Option<DateTime<Utc>>,
    pub retry_at: Option<DateTime<Utc>>,
    pub last_background_request_at: Option<DateTime<Utc>>,
    pub consecutive_failures: u32,
    pub minimum_interval_ms: u64,
    pub background_minimum_interval_ms: u64,
    pub max_concurrency: u32,
}

#[derive(Debug, Clone)]
pub struct StoredBackgroundJob {
    pub id: Uuid,
    pub kind: String,
    pub payload: Value,
    pub provider_id: Option<String>,
    pub lane: String,
    pub attempts: u32,
    pub max_attempts: u32,
}

pub struct EnqueueBackgroundJob<'a> {
    pub deduplication_key: &'a str,
    pub kind: &'a str,
    pub payload: Value,
    pub provider_id: Option<String>,
    pub lane: &'a str,
    pub priority: i64,
    pub max_attempts: u32,
    pub next_run_at: Option<DateTime<Utc>>,
    pub parent_id: Option<Uuid>,
    pub recurring_interval_seconds: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CanonicalBackfillProgress {
    pub state: String,
    pub processed: i64,
    pub total: i64,
    pub remaining: i64,
    pub last_error: Option<String>,
    pub identity_repair: Option<CanonicalIdentityRepairStatus>,
}

pub const ARTIST_MATCHER_VERSION: i32 = 1;
const CANONICAL_IDENTITY_REPAIR_KEY: &str = "canonical_identity_repair:v1";

#[derive(Debug, Clone, Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArtistRepairComponent {
    pub target_id: Uuid,
    pub member_ids: Vec<Uuid>,
    pub normalized_name: String,
    pub evidence: Vec<String>,
}

#[derive(Debug, Clone, Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CanonicalIdentityRepairPlan {
    pub matcher_version: i32,
    pub fingerprint: String,
    pub components: Vec<ArtistRepairComponent>,
    pub ambiguous_names: usize,
    pub rejected_pairs: usize,
    pub stale_release_snapshots: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CanonicalIdentityRepairStatus {
    pub state: String,
    pub processed: i64,
    pub total: i64,
    pub remaining: i64,
    pub fingerprint: Option<String>,
    pub last_error: Option<String>,
    pub plan: Option<CanonicalIdentityRepairPlan>,
}

impl Database {
    pub async fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent().filter(|path| !path.as_os_str().is_empty()) {
            tokio::fs::create_dir_all(parent).await?;
        }
        let url = format!("sqlite://{}?mode=rwc", path.to_string_lossy());
        let mut options = ConnectOptions::new(url);
        options
            .max_connections(8)
            .sqlx_logging(false)
            .map_sqlx_sqlite_opts(|options| {
                options
                    .journal_mode(sea_orm::sqlx::sqlite::SqliteJournalMode::Wal)
                    .busy_timeout(Duration::from_secs(30))
                    .foreign_keys(true)
            });
        let connection = SeaDatabase::connect(options)
            .await
            .context("connect to SQLite")?;
        // SQLite migrations in SeaORM otherwise run each DDL statement in autocommit.
        // Keep the schema and its migration records consistent across a failed upgrade.
        let migration = connection
            .begin_with_options(TransactionOptions {
                sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await
            .context("begin SQLite schema upgrade")?;
        Migrator::up(&migration, None)
            .await
            .context("run database migrations")?;
        migration
            .commit()
            .await
            .context("commit SQLite schema upgrade")?;
        Ok(Self {
            connection: SnapshotConnection::new(connection),
            library_status: Default::default(),
        })
    }

    pub async fn ping(&self) -> Result<()> {
        self.connection.pool.ping().await?;
        Ok(())
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub async fn append_change_event(&self, scopes: &str, reason: &str) -> Result<i64> {
        self.append_resource_change_event(scopes, "", reason, None)
            .await
    }

    pub async fn append_resource_change_event(
        &self,
        scopes: &str,
        resources: &str,
        reason: &str,
        payload: Option<Value>,
    ) -> Result<i64> {
        let transaction = self.begin_write().await?;
        let cursor = self
            .append_resource_change_event_on(&transaction, scopes, resources, reason, payload)
            .await?;
        transaction.commit().await?;
        Ok(cursor)
    }

    async fn append_resource_change_event_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        scopes: &str,
        resources: &str,
        reason: &str,
        payload: Option<Value>,
    ) -> Result<i64> {
        let event = change_event::ActiveModel {
            id: sea_orm::ActiveValue::NotSet,
            scopes: Set(scopes.to_owned()),
            resources: Set(resources.to_owned()),
            reason: Set(reason.chars().take(200).collect()),
            payload_json: Set(payload),
            created_at: Set(Utc::now().to_rfc3339()),
        }
        .insert(connection)
        .await?;
        Ok(event.id)
    }

    pub async fn change_epoch(&self) -> Result<String> {
        let row = self
            .connection
            .query_one_raw(Statement::from_string(
                self.connection.get_database_backend(),
                "SELECT value FROM change_epoch WHERE id = 1",
            ))
            .await?
            .context("missing change feed epoch")?;
        Ok(row.try_get("", "value")?)
    }

    pub async fn latest_change_cursor(&self) -> Result<i64> {
        read_snapshot::cursor_on(&self.connection).await
    }

    pub async fn read_snapshot<T>(
        &self,
        operation: impl std::future::Future<Output = T>,
    ) -> Result<(i64, T)> {
        self.connection.read_snapshot(operation).await
    }

    pub async fn change_events_after(
        &self,
        cursor: i64,
        limit: u64,
    ) -> Result<Vec<StoredChangeEvent>> {
        change_event::Entity::find()
            .filter(change_event::Column::Id.gt(cursor))
            .order_by_asc(change_event::Column::Id)
            .limit(limit)
            .all(&self.connection)
            .await?
            .into_iter()
            .map(|event| {
                Ok(StoredChangeEvent {
                    id: event.id,
                    scopes: event.scopes,
                    resources: event.resources,
                    reason: event.reason,
                    payload: event.payload_json,
                })
            })
            .collect()
    }

    pub async fn oldest_change_cursor(&self) -> Result<Option<i64>> {
        Ok(change_event::Entity::find()
            .order_by_asc(change_event::Column::Id)
            .one(&self.connection)
            .await?
            .map(|event| event.id))
    }

    pub async fn prune_change_events(&self, before: DateTime<Utc>) -> Result<u64> {
        Ok(change_event::Entity::delete_many()
            .filter(change_event::Column::CreatedAt.lt(before.to_rfc3339()))
            .exec(&self.connection)
            .await?
            .rows_affected)
    }

    #[cfg(test)]
    pub async fn mark_downloads_removed(&self, client: &str, hashes: &[String]) -> Result<()> {
        let transaction = self.begin_write().await?;
        self.remove_observed_downloads_on(&transaction, client, hashes)
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn remove_observed_downloads_on(
        &self,
        transaction: &DatabaseTransaction,
        client: &str,
        hashes: &[String],
    ) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        for batch in hashes.chunks(DOWNLOAD_WRITE_BATCH_SIZE) {
            let models = download_release_link::Entity::find()
                .filter(download_release_link::Column::Client.eq(client))
                .filter(
                    download_release_link::Column::InfoHash
                        .is_in(batch.iter().map(|hash| hash.to_ascii_lowercase())),
                )
                .all(transaction)
                .await?;
            for model in models {
                self.mark_download_link_missing_on(transaction, model, &now)
                    .await?;
            }
        }
        Ok(())
    }

    async fn mark_download_link_missing_on(
        &self,
        transaction: &DatabaseTransaction,
        model: download_release_link::Model,
        now: &str,
    ) -> Result<()> {
        if model.library_added_at.is_some() {
            if model.present {
                let missing_since = model
                    .missing_since
                    .clone()
                    .unwrap_or_else(|| now.to_owned());
                let mut active = model.into_active_model();
                active.present = Set(false);
                active.missing_since = Set(Some(missing_since));
                let link = active.update(transaction).await?;
                self.sync_import_link_on(transaction, link).await?;
            }
        } else {
            model.delete(transaction).await?;
        }
        Ok(())
    }

    async fn begin_write(&self) -> Result<DatabaseTransaction> {
        self.connection.reject_snapshot_write()?;
        let transaction = self
            .connection
            .pool
            .begin_with_options(TransactionOptions {
                sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await?;
        // The write lock makes the claim check and the step's transaction
        // indivisible with respect to cancellation and lease recovery.
        if let Ok((id, owner)) = JOB_CLAIM.try_with(Clone::clone) {
            anyhow::ensure!(
                self.owns_background_job_on(&transaction, id, &owner)
                    .await?,
                "Background job no longer owns its lease"
            );
        }
        Ok(transaction)
    }

    pub async fn get_snapshot<T: DeserializeOwned>(
        &self,
        tracker: &str,
        kind: &str,
        key: &str,
    ) -> Result<Option<Cached<T>>> {
        let model = tracker_snapshot::Entity::find()
            .filter(tracker_snapshot::Column::Tracker.eq(tracker))
            .filter(tracker_snapshot::Column::ResourceKind.eq(kind))
            .filter(tracker_snapshot::Column::ResourceKey.eq(key))
            .one(&self.connection)
            .await?;
        model.map(snapshot_from_model).transpose()
    }

    pub async fn catalog_groups_for_sources(
        &self,
        sources: &[(String, i64)],
    ) -> Result<Vec<crate::model::ArtistCatalogRelease>> {
        let mut groups = Vec::new();
        for chunk in sources.chunks(300) {
            if chunk.is_empty() {
                continue;
            }
            let condition =
                chunk
                    .iter()
                    .fold(Condition::any(), |condition, (tracker, artist_id)| {
                        condition.add(
                            Condition::all()
                                .add(
                                    dedupe_catalog_membership::Column::Tracker
                                        .eq(tracker.to_ascii_lowercase()),
                                )
                                .add(dedupe_catalog_membership::Column::ArtistId.eq(*artist_id)),
                        )
                    });
            for model in dedupe_catalog_membership::Entity::find()
                .filter(condition)
                .all(&self.connection)
                .await?
            {
                groups.push(serde_json::from_value(model.group_json)?);
            }
        }
        Ok(groups)
    }

    pub async fn library_artist_catalogs_due(&self, limit: usize) -> Result<Vec<(String, i64)>> {
        let rows = self
            .connection
            .query_all_raw(Statement::from_string(
                self.connection.get_database_backend(),
                format!(
                    r#"
                    WITH library_artists AS MATERIALIZED (
                        SELECT DISTINCT credit.artist_id
                          FROM download_release_links link
                          CROSS JOIN canonical_release_credits credit ON credit.release_id = link.release_id
                         WHERE link.library_added_at IS NOT NULL AND credit.role = 'primary'
                    )
                    SELECT DISTINCT lower(source.tracker) AS tracker, source.artist_id AS artist_id
                      FROM library_artists library
                      CROSS JOIN artist_sources source ON source.canonical_artist_id = library.artist_id
                      LEFT JOIN tracker_snapshots snapshot
                        ON snapshot.tracker = source.tracker
                       AND snapshot.resource_kind = 'artist'
                       AND snapshot.resource_key = CAST(source.artist_id AS TEXT)
                     WHERE source.artist_id IS NOT NULL
                       AND (snapshot.id IS NULL OR snapshot.expires_at <= '{}')
                     ORDER BY tracker, artist_id
                     LIMIT {}
                    "#,
                    Utc::now().to_rfc3339().replace('\'', "''"),
                    limit
                ),
            ))
            .await?;
        rows.into_iter()
            .map(|row| Ok((row.try_get("", "tracker")?, row.try_get("", "artist_id")?)))
            .collect()
    }

    pub async fn missing_library_artist_album_ids(&self, trackers: &[String]) -> Result<Vec<Uuid>> {
        let rows = self
            .connection
            .query_all_raw(Statement::from_sql_and_values(
                self.connection.get_database_backend(),
                r#"
                SELECT DISTINCT release.id
                  FROM library_artist_projections artist
                  JOIN artist_sources artist_source
                    ON artist_source.canonical_artist_id = artist.canonical_id
                  JOIN dedupe_catalog_memberships catalog
                    ON catalog.tracker = artist_source.tracker
                   AND catalog.artist_id = artist_source.artist_id
                  JOIN release_sources source
                    ON source.tracker = catalog.tracker
                   AND source.group_id = catalog.group_id
                  JOIN canonical_releases release ON release.id = source.release_id
                 WHERE catalog.tracker IN (SELECT value FROM json_each(?))
                   AND lower(release.release_type) = 'album'
                   AND lower(json_extract(catalog.group_json, '$.release.releaseType')) = 'album'
                   AND json_extract(catalog.group_json, '$.listedOnTracker') = 1
                   AND json_array_length(catalog.group_json, '$.variants') > 0
                   AND 'primary' IN (SELECT value FROM json_each(catalog.group_json, '$.roles'))
                   AND NOT EXISTS (
                       SELECT 1 FROM download_release_links link
                        WHERE link.release_id = release.id
                          AND (link.library_added_at IS NOT NULL OR link.present = 1)
                   )
                "#,
                [serde_json::to_string(trackers)?.into()],
            ))
            .await?;
        rows.into_iter()
            .map(|row| Ok(row.try_get::<String>("", "id")?.parse()?))
            .collect()
    }

    #[cfg(test)]
    async fn reconcile_library_asset_references(&self) -> Result<()> {
        for kind in ["release", "artist", "catalog"] {
            self.reconcile_reference_kind(kind).await?;
        }
        Ok(())
    }

    pub async fn reconcile_reference_kind(&self, kind: &str) -> Result<()> {
        const WRITE_BATCH_SIZE: usize = 250;
        // Never delete across ownership domains. A committed diff is itself
        // a checkpoint: after interruption only outstanding changes remain.
        let sql = match kind {
            "release" => {
                r#"
                SELECT 'release' AS owner_kind, release.id AS owner_id,
                       release.artwork AS source_url
                  FROM canonical_releases release
                 WHERE release.artwork LIKE 'https://%'
                   AND EXISTS (
                       SELECT 1 FROM download_release_links link
                        WHERE link.release_id = release.id
                          AND link.library_added_at IS NOT NULL
                   )
                "#
            }
            "artist" => {
                r#"
                SELECT 'artist' AS owner_kind, artist.id AS owner_id, artist.artwork AS source_url
                  FROM canonical_artists artist
                 WHERE artist.artwork LIKE 'https://%'
                   AND EXISTS (
                       SELECT 1
                         FROM canonical_release_credits credit
                         JOIN download_release_links link ON link.release_id = credit.release_id
                        WHERE credit.artist_id = artist.id
                          AND credit.role = 'primary'
                          AND link.library_added_at IS NOT NULL
                   )
                "#
            }
            "catalog" => {
                r#"
                WITH library_sources AS MATERIALIZED (
                    SELECT DISTINCT source.tracker, source.artist_id
                      FROM download_release_links link
                      CROSS JOIN canonical_release_credits credit ON credit.release_id = link.release_id
                      CROSS JOIN artist_sources source ON source.canonical_artist_id = credit.artist_id
                     WHERE link.library_added_at IS NOT NULL AND credit.role = 'primary'
                )
                SELECT 'catalog' AS owner_kind,
                       lower(membership.tracker) || ':' || membership.artist_id || ':' || membership.group_id AS owner_id,
                       json_extract(membership.group_json, '$.release.artwork') AS source_url
                  FROM library_sources source
                  CROSS JOIN dedupe_catalog_memberships membership
                    ON source.tracker = membership.tracker AND source.artist_id = membership.artist_id
                 WHERE json_extract(membership.group_json, '$.release.artwork') LIKE 'https://%'
                "#
            }
            _ => anyhow::bail!("unknown artwork reference domain"),
        };
        let rows = self
            .connection
            .query_all_raw(Statement::from_string(
                self.connection.get_database_backend(),
                sql,
            ))
            .await?;
        let desired = rows
            .into_iter()
            .map(|row| {
                Ok((
                    (row.try_get("", "owner_kind")?, row.try_get("", "owner_id")?),
                    row.try_get("", "source_url")?,
                ))
            })
            .collect::<Result<HashMap<(String, String), String>>>()?;
        let existing = library_asset_reference::Entity::find()
            .filter(library_asset_reference::Column::OwnerKind.eq(kind))
            .all(&self.connection)
            .await?
            .into_iter()
            .map(|reference| {
                (
                    (reference.owner_kind, reference.owner_id),
                    reference.source_url,
                )
            })
            .collect::<HashMap<_, _>>();

        let updates = desired
            .iter()
            .filter(|(owner, url)| existing.get(*owner) != Some(*url))
            .collect::<Vec<_>>();
        for chunk in updates.chunks(WRITE_BATCH_SIZE) {
            let now = Utc::now().to_rfc3339();
            let models = chunk
                .iter()
                .map(
                    |((owner_kind, owner_id), source_url)| library_asset_reference::ActiveModel {
                        owner_kind: Set(owner_kind.clone()),
                        owner_id: Set(owner_id.clone()),
                        source_url: Set((*source_url).clone()),
                        updated_at: Set(now.clone()),
                    },
                )
                .collect::<Vec<_>>();
            library_asset_reference::Entity::insert_many(models)
                .on_conflict(
                    OnConflict::columns([
                        library_asset_reference::Column::OwnerKind,
                        library_asset_reference::Column::OwnerId,
                    ])
                    .update_columns([
                        library_asset_reference::Column::SourceUrl,
                        library_asset_reference::Column::UpdatedAt,
                    ])
                    .to_owned(),
                )
                .exec(&self.connection)
                .await?;
        }

        let obsolete = existing
            .keys()
            .filter(|owner| !desired.contains_key(*owner))
            .collect::<Vec<_>>();
        for chunk in obsolete.chunks(WRITE_BATCH_SIZE) {
            let filter = chunk.iter().fold(Condition::any(), |condition, owner| {
                condition.add(
                    Condition::all()
                        .add(library_asset_reference::Column::OwnerKind.eq(&owner.0))
                        .add(library_asset_reference::Column::OwnerId.eq(&owner.1)),
                )
            });
            library_asset_reference::Entity::delete_many()
                .filter(filter)
                .exec(&self.connection)
                .await?;
        }
        Ok(())
    }

    pub async fn library_artwork_sources(&self, limit: usize) -> Result<Vec<String>> {
        let rows = self
            .connection
            .query_all_raw(Statement::from_string(
                self.connection.get_database_backend(),
                format!(
                    r#"
                    SELECT DISTINCT reference.source_url AS source_url
                      FROM library_asset_references reference
                      LEFT JOIN library_assets asset ON asset.source_url = reference.source_url
                     WHERE asset.source_hash IS NULL
                        OR asset.materializer_version < {}
                        OR (
                            asset.state = 'failed_terminal'
                            AND (asset.retry_after IS NULL OR datetime(asset.retry_after) <= datetime('now'))
                        )
                     ORDER BY reference.source_url
                     LIMIT {}
                    "#,
                    crate::asset::MATERIALIZER_VERSION,
                    limit
                ),
            ))
            .await?;
        rows.into_iter()
            .map(|row| row.try_get("", "source_url").map_err(Into::into))
            .collect()
    }

    pub async fn ensure_library_asset(&self, source_url: &str) -> Result<String> {
        self.ensure_library_asset_inner(source_url, None).await
    }

    pub async fn repair_missing_library_asset(
        &self,
        source_url: &str,
        expected_blob: &str,
    ) -> Result<()> {
        self.ensure_library_asset_inner(source_url, Some(expected_blob))
            .await?;
        Ok(())
    }

    async fn ensure_library_asset_inner(
        &self,
        source_url: &str,
        missing_blob: Option<&str>,
    ) -> Result<String> {
        let source_hash = crate::asset::AssetStore::source_hash(source_url);
        let transaction = self.begin_write().await?;
        let existing = library_asset::Entity::find_by_id(source_hash.clone())
            .one(&transaction)
            .await?;
        if let Some(model) = existing {
            if model.materializer_version < crate::asset::MATERIALIZER_VERSION
                || model.state == "failed_terminal"
                || (model.state == "ready"
                    && missing_blob.is_some()
                    && model.blob_hash.as_deref() == missing_blob)
            {
                let mut active = model.into_active_model();
                active.state = Set("pending".into());
                active.error_code = Set(None);
                active.error_message = Set(None);
                active.retry_after = Set(None);
                active.materializer_version = Set(crate::asset::MATERIALIZER_VERSION);
                active.updated_at = Set(Utc::now().to_rfc3339());
                active.update(&transaction).await?;
            }
        } else {
            let now = Utc::now().to_rfc3339();
            library_asset::ActiveModel {
                source_hash: Set(source_hash.clone()),
                source_url: Set(source_url.to_owned()),
                state: Set("pending".into()),
                blob_hash: Set(None),
                original_extension: Set(None),
                mime_type: Set(None),
                width: Set(None),
                height: Set(None),
                byte_size: Set(None),
                error_code: Set(None),
                error_message: Set(None),
                retry_after: Set(None),
                materializer_version: Set(crate::asset::MATERIALIZER_VERSION),
                fetched_at: Set(None),
                updated_at: Set(now),
            }
            .insert(&transaction)
            .await?;
        }
        let key = format!(
            "materialize-library-asset:{source_hash}:v{}",
            crate::asset::MATERIALIZER_VERSION
        );
        self.enqueue_background_job_on(
            &transaction,
            EnqueueBackgroundJob {
                deduplication_key: &key,
                kind: "materialize_library_asset",
                payload: serde_json::json!({ "sourceHash": source_hash, "sourceUrl": source_url }),
                provider_id: None,
                lane: "media",
                priority: -5,
                max_attempts: 12,
                next_run_at: None,
                parent_id: None,
                recurring_interval_seconds: None,
            },
        )
        .await?;
        self.reactivate_terminal_background_job_on(&transaction, &key)
            .await?;
        transaction.commit().await?;
        Ok(source_hash)
    }

    pub async fn complete_library_asset(
        &self,
        asset: &crate::asset::MaterializedAsset,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        let model = library_asset::Entity::find_by_id(asset.source_hash.clone())
            .one(&transaction)
            .await?
            .context("Library asset disappeared during materialization")?;
        let now = Utc::now().to_rfc3339();
        let mut active = model.into_active_model();
        active.state = Set("ready".into());
        active.blob_hash = Set(Some(asset.blob_hash.clone()));
        active.original_extension = Set(Some(asset.original_extension.clone()));
        active.mime_type = Set(Some(asset.mime_type.clone()));
        active.width = Set(Some(i64::from(asset.width)));
        active.height = Set(Some(i64::from(asset.height)));
        active.byte_size = Set(Some(i64::try_from(asset.byte_size)?));
        active.error_code = Set(None);
        active.error_message = Set(None);
        active.retry_after = Set(None);
        active.materializer_version = Set(crate::asset::MATERIALIZER_VERSION);
        active.fetched_at = Set(Some(now.clone()));
        active.updated_at = Set(now);
        active.update(&transaction).await?;
        transaction.commit().await?;
        Ok(())
    }

    pub async fn set_library_asset_failure(
        &self,
        source_hash: &str,
        state: &str,
        code: &str,
        message: &str,
        retry_after: Option<DateTime<Utc>>,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        if let Some(model) = library_asset::Entity::find_by_id(source_hash)
            .one(&transaction)
            .await?
        {
            let mut active = model.into_active_model();
            active.state = Set(state.into());
            active.error_code = Set(Some(code.into()));
            active.error_message = Set(Some(message.chars().take(500).collect()));
            active.retry_after = Set(retry_after.map(|value| value.to_rfc3339()));
            active.materializer_version = Set(crate::asset::MATERIALIZER_VERSION);
            active.updated_at = Set(Utc::now().to_rfc3339());
            active.update(&transaction).await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    pub async fn library_asset(&self, source_hash: &str) -> Result<Option<library_asset::Model>> {
        Ok(library_asset::Entity::find_by_id(source_hash)
            .filter(library_asset::Column::State.eq("ready"))
            .one(&self.connection)
            .await?)
    }

    pub async fn library_asset_blob(
        &self,
        hash: &str,
        version: i32,
    ) -> Result<Option<library_asset::Model>> {
        Ok(library_asset::Entity::find()
            .filter(library_asset::Column::BlobHash.eq(hash))
            .filter(library_asset::Column::MaterializerVersion.eq(version))
            .filter(library_asset::Column::State.eq("ready"))
            .one(&self.connection)
            .await?)
    }

    pub async fn prune_unreferenced_library_assets(
        &self,
        before: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<(String, String, i32)>> {
        let transaction = self.begin_write().await?;
        let rows = transaction
            .query_all_raw(Statement::from_string(
                transaction.get_database_backend(),
                format!(
                    r#"
                    SELECT asset.source_hash AS source_hash,
                           asset.blob_hash AS blob_hash,
                           asset.original_extension AS original_extension, asset.materializer_version
                      FROM library_assets asset
                     WHERE asset.state IN ('ready', 'absent', 'unsupported', 'failed_terminal')
                       AND asset.updated_at < '{}'
                       AND NOT EXISTS (
                           SELECT 1 FROM library_asset_references reference
                            WHERE reference.source_url = asset.source_url
                       )
                     ORDER BY asset.updated_at
                     LIMIT {}
                    "#,
                    before.to_rfc3339().replace('\'', "''"),
                    limit
                ),
            ))
            .await?;
        let candidates = rows
            .into_iter()
            .map(|row| {
                Ok((
                    row.try_get::<String>("", "source_hash")?,
                    row.try_get::<Option<String>>("", "blob_hash")?,
                    row.try_get::<Option<String>>("", "original_extension")?,
                    row.try_get::<i32>("", "materializer_version")?,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let source_hashes = candidates
            .iter()
            .map(|candidate| candidate.0.clone())
            .collect::<Vec<_>>();
        if !source_hashes.is_empty() {
            library_asset::Entity::delete_many()
                .filter(library_asset::Column::SourceHash.is_in(source_hashes))
                .exec(&transaction)
                .await?;
        }
        for (_, blob_hash, extension, version) in candidates {
            let (Some(blob_hash), Some(extension)) = (blob_hash, extension) else {
                continue;
            };
            if library_asset::Entity::find()
                .filter(library_asset::Column::BlobHash.eq(blob_hash.clone()))
                .filter(library_asset::Column::MaterializerVersion.eq(version))
                .count(&transaction)
                .await?
                == 0
            {
                transaction.execute_raw(Statement::from_sql_and_values(
                    transaction.get_database_backend(),
                    "INSERT OR IGNORE INTO library_blob_tombstones (blob_hash, extension, materializer_version) VALUES (?, ?, ?)",
                    [blob_hash.into(), extension.into(), version.into()],
                )).await?;
            }
        }
        transaction.execute_unprepared(
            "DELETE FROM library_blob_tombstones WHERE EXISTS (
               SELECT 1 FROM library_assets WHERE library_assets.blob_hash = library_blob_tombstones.blob_hash
                 AND library_assets.materializer_version = library_blob_tombstones.materializer_version
             )"
        ).await?;
        let pending = transaction.query_all_raw(Statement::from_sql_and_values(
            transaction.get_database_backend(),
            "SELECT blob_hash, extension, materializer_version FROM library_blob_tombstones ORDER BY blob_hash LIMIT ?",
            [i64::try_from(limit)?.into()],
        )).await?;
        transaction.commit().await?;
        pending
            .into_iter()
            .map(|row| {
                Ok((
                    row.try_get("", "blob_hash")?,
                    row.try_get("", "extension")?,
                    row.try_get("", "materializer_version")?,
                ))
            })
            .collect()
    }

    pub async fn can_prune_library_blob(&self, hash: &str, version: i32) -> Result<bool> {
        let transaction = self.begin_write().await?;
        let row = transaction.query_one_raw(Statement::from_sql_and_values(
            transaction.get_database_backend(),
            "SELECT 1 FROM library_blob_tombstones tombstone WHERE blob_hash = ? AND materializer_version = ?
              AND NOT EXISTS (SELECT 1 FROM library_assets asset WHERE asset.blob_hash = tombstone.blob_hash
                               AND asset.materializer_version = tombstone.materializer_version)",
            [hash.into(), version.into()],
        )).await?;
        transaction.commit().await?;
        Ok(row.is_some())
    }

    pub async fn finish_blob_prune(&self, blob_hash: &str, version: i32) -> Result<()> {
        self.connection
            .execute_raw(Statement::from_sql_and_values(
                self.connection.get_database_backend(),
                "DELETE FROM library_blob_tombstones WHERE blob_hash = ? AND materializer_version = ?",
                [blob_hash.into(), version.into()],
            ))
            .await?;
        Ok(())
    }

    pub async fn library_admission_pass_has_next(&self) -> Result<bool> {
        Ok(self
            .connection
            .query_one_raw(Statement::from_string(
                self.connection.get_database_backend(),
                "SELECT 1 FROM library_admission_dirty
              UNION ALL SELECT 1 FROM download_release_links
              WHERE library_added_at IS NOT NULL
                AND release_id > (SELECT release_id FROM library_admission_cursor WHERE id = 1)
              LIMIT 1",
            ))
            .await?
            .is_some())
    }

    pub async fn reconcile_library_admissions(&self, limit: usize) -> Result<usize> {
        let transaction = self.begin_write().await?;
        let dirty = transaction
            .query_all_raw(Statement::from_sql_and_values(
                transaction.get_database_backend(),
                "SELECT release_id FROM library_admission_dirty ORDER BY release_id LIMIT ?",
                [i64::try_from(limit.clamp(1, 250))?.into()],
            ))
            .await?
            .into_iter()
            .map(|row| row.try_get::<String>("", "release_id"))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let batch = if dirty.is_empty() {
            let cursor = transaction
                .query_one_raw(Statement::from_string(
                    transaction.get_database_backend(),
                    "SELECT release_id FROM library_admission_cursor WHERE id = 1",
                ))
                .await?
                .map(|row| row.try_get::<String>("", "release_id"))
                .transpose()?;
            let query = download_release_link::Entity::find()
                .select_only()
                .column(download_release_link::Column::ReleaseId)
                .distinct()
                .filter(download_release_link::Column::LibraryAddedAt.is_not_null())
                .filter(download_release_link::Column::ReleaseId.is_not_null())
                .order_by_asc(download_release_link::Column::ReleaseId)
                .limit(limit.clamp(1, 250) as u64);
            let mut batch = match cursor.as_deref() {
                Some(cursor) => {
                    query
                        .clone()
                        .filter(download_release_link::Column::ReleaseId.gt(cursor))
                        .into_tuple::<String>()
                        .all(&transaction)
                        .await?
                }
                None => Vec::new(),
            };
            if batch.is_empty() {
                batch = query.into_tuple::<String>().all(&transaction).await?;
            }
            batch
        } else {
            download_release_link::Entity::find()
                .select_only()
                .column(download_release_link::Column::ReleaseId)
                .distinct()
                .filter(download_release_link::Column::LibraryAddedAt.is_not_null())
                .filter(download_release_link::Column::ReleaseId.is_in(dirty.iter().cloned()))
                .into_tuple::<String>()
                .all(&transaction)
                .await?
        };
        let held = batch.iter().cloned().collect::<HashSet<_>>();
        let credits = canonical_release_credit::Entity::find()
            .filter(canonical_release_credit::Column::Role.eq("primary"))
            .filter(canonical_release_credit::Column::ReleaseId.is_in(held.iter().cloned()))
            .all(&transaction)
            .await?
            .into_iter()
            .fold(HashMap::<String, Vec<String>>::new(), |mut map, credit| {
                map.entry(credit.release_id)
                    .or_default()
                    .push(credit.artist_id);
                map
            });
        let artist_ids = credits.values().flatten().cloned().collect::<HashSet<_>>();
        let sources = artist_source::Entity::find()
            .select_only()
            .columns([
                artist_source::Column::CanonicalArtistId,
                artist_source::Column::Tracker,
                artist_source::Column::ArtistId,
            ])
            .filter(artist_source::Column::CanonicalArtistId.is_in(artist_ids))
            .filter(artist_source::Column::ArtistId.is_not_null())
            .into_tuple::<(String, String, Option<i64>)>()
            .all(&transaction)
            .await?
            .into_iter()
            .fold(
                HashMap::<String, Vec<(String, i64)>>::new(),
                |mut map, (canonical_artist_id, tracker, artist_id)| {
                    if let Some(artist_id) = artist_id {
                        map.entry(canonical_artist_id)
                            .or_default()
                            .push((tracker.to_ascii_lowercase(), artist_id));
                    }
                    map
                },
            );
        let catalog_keys = sources.values().flatten().collect::<HashSet<_>>();
        // Materialize each membership set once. Correlated json_each scans
        // hold the SQLite writer for the product of batch and catalog sizes.
        let catalog_identity = serde_json::to_string(
            &catalog_keys
                .iter()
                .map(|(tracker, id)| (tracker, id.to_string()))
                .collect::<Vec<_>>(),
        )?;
        let catalog_prefixes = serde_json::to_string(
            &catalog_keys
                .iter()
                .map(|(tracker, id)| format!("{tracker}:{id}:"))
                .collect::<Vec<_>>(),
        )?;
        let snapshots = tracker_snapshot::Entity::find()
            .select_only()
            .columns([
                tracker_snapshot::Column::Tracker,
                tracker_snapshot::Column::ResourceKey,
            ])
            .filter(tracker_snapshot::Column::ResourceKind.eq("artist"))
            .filter(Expr::cust_with_values(
                "(tracker, resource_key) IN (
                    SELECT json_extract(value, '$[0]'), json_extract(value, '$[1]')
                    FROM json_each(?))",
                [catalog_identity],
            ))
            .into_tuple::<(String, String)>()
            .all(&transaction)
            .await?
            .into_iter()
            .map(|(tracker, resource_key)| (tracker.to_ascii_lowercase(), resource_key))
            .collect::<HashSet<_>>();
        let references = library_asset_reference::Entity::find()
            .select_only()
            .columns([
                library_asset_reference::Column::OwnerKind,
                library_asset_reference::Column::OwnerId,
                library_asset_reference::Column::SourceUrl,
            ])
            .filter(
                Condition::any()
                    .add(
                        Condition::all()
                            .add(library_asset_reference::Column::OwnerKind.eq("release"))
                            .add(
                                library_asset_reference::Column::OwnerId
                                    .is_in(held.iter().cloned()),
                            ),
                    )
                    .add(
                        Condition::all()
                            .add(library_asset_reference::Column::OwnerKind.eq("artist"))
                            .add(library_asset_reference::Column::OwnerId.is_in(
                                credits.values().flatten().cloned().collect::<HashSet<_>>(),
                            )),
                    )
                    .add(
                        Condition::all()
                            .add(library_asset_reference::Column::OwnerKind.eq("catalog"))
                            .add(Expr::cust_with_values(
                                "rtrim(owner_id, '-0123456789') IN (SELECT value FROM json_each(?))",
                                [catalog_prefixes],
                            )),
                    ),
            )
            .into_tuple::<(String, String, String)>()
            .all(&transaction)
            .await?;
        let mut release_artworks = HashMap::new();
        let mut artist_artworks = HashMap::new();
        let mut catalog_artworks = HashMap::<(String, i64), Vec<String>>::new();
        for (owner_kind, owner_id, source_url) in references {
            match owner_kind.as_str() {
                "release" => {
                    release_artworks.insert(owner_id, source_url);
                }
                "artist" => {
                    artist_artworks.insert(owner_id, source_url);
                }
                "catalog" => {
                    let mut parts = owner_id.splitn(3, ':');
                    if let (Some(tracker), Some(artist_id)) = (parts.next(), parts.next())
                        && let Ok(artist_id) = artist_id.parse()
                    {
                        catalog_artworks
                            .entry((tracker.to_owned(), artist_id))
                            .or_default()
                            .push(source_url);
                    }
                }
                _ => {}
            }
        }
        let artwork_urls = release_artworks
            .values()
            .chain(artist_artworks.values())
            .chain(catalog_artworks.values().flatten())
            .collect::<HashSet<_>>();
        let artwork_urls = serde_json::to_string(&artwork_urls)?;
        let assets = library_asset::Entity::find()
            .select_only()
            .columns([
                library_asset::Column::SourceUrl,
                library_asset::Column::State,
            ])
            .filter(Expr::cust_with_values(
                "source_url IN (SELECT value FROM json_each(?))",
                [artwork_urls],
            ))
            .into_tuple::<(String, String)>()
            .all(&transaction)
            .await?
            .into_iter()
            .collect::<HashMap<_, _>>();
        let canonical_releases = canonical_release::Entity::find()
            .select_only()
            .column(canonical_release::Column::Id)
            .filter(canonical_release::Column::Id.is_in(held.iter().cloned()))
            .into_tuple::<String>()
            .all(&transaction)
            .await?
            .into_iter()
            .collect::<HashSet<_>>();
        let existing = library_admission::Entity::find()
            .filter(library_admission::Column::ReleaseId.is_in(held.iter().cloned()))
            .all(&transaction)
            .await?
            .into_iter()
            .map(|admission| (admission.release_id.clone(), admission))
            .collect::<HashMap<_, _>>();
        let mut changed = 0;
        for release_id in &held {
            let mut state = "published";
            let mut error_code = None;
            let mut error_message = None;
            let primary_artists = credits
                .get(release_id)
                .map(Vec::as_slice)
                .unwrap_or_default();
            if !canonical_releases.contains(release_id) {
                state = "preparing";
                error_code = Some("canonical_release_missing".to_owned());
                error_message = Some("Canonical release metadata is not available yet".to_owned());
            } else if primary_artists.is_empty() {
                state = "preparing";
                error_code = Some("primary_credit_missing".to_owned());
                error_message = Some("Primary artist identity is not available yet".to_owned());
            }
            let mut required_artworks = release_artworks
                .get(release_id)
                .into_iter()
                .cloned()
                .collect::<Vec<_>>();
            if state == "published" {
                for artist_id in primary_artists {
                    if let Some(artwork) = artist_artworks.get(artist_id) {
                        required_artworks.push(artwork.clone());
                    }
                    let Some(artist_sources) = sources.get(artist_id) else {
                        state = "preparing";
                        error_code = Some("artist_source_missing".to_owned());
                        error_message = Some(format!(
                            "No stable tracker identity is available for artist {artist_id}"
                        ));
                        break;
                    };
                    for source in artist_sources {
                        if !snapshots.contains(&(source.0.clone(), source.1.to_string())) {
                            state = "preparing";
                            error_code = Some("artist_catalog_missing".to_owned());
                            error_message = Some(format!(
                                "The {} artist catalog has not been stored locally yet",
                                source.0.to_ascii_uppercase()
                            ));
                            break;
                        }
                        if let Some(artworks) = catalog_artworks.get(source) {
                            required_artworks.extend(artworks.iter().cloned());
                        }
                    }
                    if state != "published" {
                        break;
                    }
                }
            }
            if state == "published" {
                for artwork in required_artworks {
                    match assets.get(&artwork).map(String::as_str) {
                        Some("ready" | "absent" | "unsupported") => {}
                        Some("failed_terminal") => {
                            state = "blocked";
                            error_code = Some("artwork_failed".to_owned());
                            error_message = Some(
                                "Artwork could not be stored locally after repeated attempts"
                                    .to_owned(),
                            );
                            break;
                        }
                        _ => {
                            state = "preparing";
                            error_code = Some("artwork_pending".to_owned());
                            error_message =
                                Some("Artwork is still being stored locally".to_owned());
                            break;
                        }
                    }
                }
            }
            let now = Utc::now().to_rfc3339();
            let admitted_at = existing
                .get(release_id)
                .and_then(|admission| admission.admitted_at.clone())
                .or_else(|| (state == "published").then(|| now.clone()));
            let unchanged = existing.get(release_id).is_some_and(|admission| {
                admission.state == state
                    && admission.error_code == error_code
                    && admission.error_message == error_message
                    && admission.admitted_at == admitted_at
            });
            if unchanged {
                continue;
            }
            let active = library_admission::ActiveModel {
                release_id: Set(release_id.clone()),
                state: Set(state.into()),
                error_code: Set(error_code),
                error_message: Set(error_message),
                admitted_at: Set(admitted_at),
                updated_at: Set(now),
            };
            if existing.contains_key(release_id) {
                active.update(&transaction).await?;
            } else {
                active.insert(&transaction).await?;
            }
            changed += 1;
        }
        let removed = transaction.execute_raw(Statement::from_sql_and_values(
            transaction.get_database_backend(),
            r#"
            DELETE FROM library_admissions WHERE release_id IN (
                SELECT admission.release_id FROM library_admissions admission
                 WHERE NOT EXISTS (
                   SELECT 1 FROM download_release_links link
                    WHERE link.release_id = admission.release_id AND link.library_added_at IS NOT NULL
                 )
                 ORDER BY admission.release_id LIMIT ?
            )
            "#,
            [i64::try_from(limit.clamp(1, 250))?.into()],
        )).await?.rows_affected();
        if !dirty.is_empty() {
            transaction.execute_raw(Statement::from_sql_and_values(
                transaction.get_database_backend(),
                "DELETE FROM library_admission_dirty WHERE release_id IN (SELECT value FROM json_each(?))",
                [serde_json::to_string(&dirty)?.into()],
            )).await?;
        } else {
            transaction
                .execute_raw(Statement::from_sql_and_values(
                    transaction.get_database_backend(),
                    "INSERT INTO library_admission_cursor (id, release_id) VALUES (1, ?)
             ON CONFLICT(id) DO UPDATE SET release_id = excluded.release_id",
                    [batch.last().map(String::as_str).unwrap_or_default().into()],
                ))
                .await?;
        }
        transaction.commit().await?;
        Ok(changed + usize::try_from(removed).unwrap_or(usize::MAX))
    }

    pub async fn library_publication_states(
        &self,
        release_ids: &[Uuid],
    ) -> Result<HashMap<Uuid, library_admission::Model>> {
        let mut states = HashMap::new();
        for admission in library_admission::Entity::find()
            .filter(
                library_admission::Column::ReleaseId
                    .is_in(release_ids.iter().map(ToString::to_string)),
            )
            .all(&self.connection)
            .await?
        {
            states.insert(Uuid::parse_str(&admission.release_id)?, admission);
        }
        Ok(states)
    }

    pub async fn get_runtime_preferences(&self) -> Result<RuntimePreferences> {
        self.get_runtime_preferences_on(&self.connection).await
    }

    async fn get_runtime_preferences_on<C: ConnectionTrait>(
        &self,
        connection: &C,
    ) -> Result<RuntimePreferences> {
        let model = runtime_preference::Entity::find_by_id("runtime")
            .one(connection)
            .await?;
        model
            .map(|model| {
                let mut preferences: RuntimePreferences = serde_json::from_value(model.value_json)?;
                preferences.release = preferences.release.migrate_legacy();
                Ok(preferences)
            })
            .unwrap_or_else(|| Ok(RuntimePreferences::default()))
    }

    pub async fn put_runtime_preferences(&self, preferences: &RuntimePreferences) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let value = serde_json::to_value(preferences)?;
        if let Some(model) = runtime_preference::Entity::find_by_id("runtime")
            .one(&self.connection)
            .await?
        {
            let mut active = model.into_active_model();
            active.value_json = Set(value);
            active.updated_at = Set(now);
            active.update(&self.connection).await?;
        } else {
            runtime_preference::ActiveModel {
                key: Set("runtime".into()),
                value_json: Set(value),
                updated_at: Set(now),
            }
            .insert(&self.connection)
            .await?;
        }
        Ok(())
    }

    pub async fn enqueue_background_job(&self, request: EnqueueBackgroundJob<'_>) -> Result<Uuid> {
        let transaction = self.begin_write().await?;
        let id = self
            .enqueue_background_job_on(&transaction, request)
            .await?;
        transaction.commit().await?;
        Ok(id)
    }

    pub async fn enqueue_plex_scan(
        &self,
        target: &PlexScanTarget,
        detected_at: DateTime<Utc>,
    ) -> Result<Uuid> {
        let transaction = self.begin_write().await?;
        let id = self
            .enqueue_plex_scan_on(&transaction, target, detected_at)
            .await?;
        transaction.commit().await?;
        Ok(id)
    }

    async fn enqueue_plex_scan_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        target: &PlexScanTarget,
        detected_at: DateTime<Utc>,
    ) -> Result<Uuid> {
        let bucket = detected_at.timestamp().div_euclid(60);
        let run_at = DateTime::from_timestamp((bucket + 1) * 60 + 15, 0)
            .context("calculate Plex scan debounce")?;
        self.enqueue_background_job_on(
            connection,
            EnqueueBackgroundJob {
                deduplication_key: &target.key_for_bucket(bucket),
                kind: "notify_plex",
                payload: serde_json::json!({
                    "sectionId": target.section_id,
                    "root": target.root,
                }),
                provider_id: Some("plex".into()),
                lane: "event",
                priority: 30,
                max_attempts: 10,
                next_run_at: Some(run_at),
                parent_id: None,
                recurring_interval_seconds: None,
            },
        )
        .await
    }

    async fn enqueue_background_job_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        request: EnqueueBackgroundJob<'_>,
    ) -> Result<Uuid> {
        let now = Utc::now();
        if let Some(model) = background_job::Entity::find()
            .filter(background_job::Column::DeduplicationKey.eq(request.deduplication_key))
            .one(connection)
            .await?
        {
            let id = Uuid::parse_str(&model.id)?;
            let mut active = model.clone().into_active_model();
            active.kind = Set(request.kind.into());
            if request.recurring_interval_seconds.is_some() && model.state == "failed" {
                // Preserve the failure for operations and resume from the last
                // committed batch. Do not reset running, cancelled or one-shot jobs.
                let interval = request
                    .recurring_interval_seconds
                    .unwrap_or(1)
                    .clamp(1, 86400);
                let finished = model
                    .finished_at
                    .as_deref()
                    .map(parse_timestamp)
                    .transpose()?
                    .unwrap_or(now);
                active.state = Set("pending".into());
                active.attempts = Set(0);
                active.deferrals = Set(0);
                active.lease_owner = Set(None);
                active.lease_until = Set(None);
                active.next_run_at = Set(Some(
                    (finished + chrono::Duration::seconds(interval as i64))
                        .max(now)
                        .to_rfc3339(),
                ));
                tracing::warn!(kind = %model.kind, attempts = model.attempts, reason = ?model.last_error_code, "scheduling next execution after failure");
            } else if request.recurring_interval_seconds.is_none() {
                active.payload_json = Set(request.payload);
            }
            active.priority = Set(model.priority.max(request.priority));
            active.max_attempts = Set(i64::from(request.max_attempts.max(1)));
            active.parent_id = Set(request.parent_id.map(|value| value.to_string()));
            active.recurring_interval_seconds = Set(request
                .recurring_interval_seconds
                .map(|value| i64::try_from(value).unwrap_or(i64::MAX)));
            active.provider_id = Set(request.provider_id);
            active.lane = Set(request.lane.into());
            active.updated_at = Set(now.to_rfc3339());
            active.update(connection).await?;
            return Ok(id);
        }
        let id = Uuid::new_v4();
        background_job::ActiveModel {
            id: Set(id.to_string()),
            deduplication_key: Set(request.deduplication_key.into()),
            kind: Set(request.kind.into()),
            payload_json: Set(request.payload),
            state: Set("pending".into()),
            provider_id: Set(request.provider_id),
            lane: Set(request.lane.into()),
            priority: Set(request.priority),
            attempts: Set(0),
            deferrals: Set(0),
            max_attempts: Set(i64::from(request.max_attempts.max(1))),
            next_run_at: Set(request.next_run_at.map(|value| value.to_rfc3339())),
            lease_owner: Set(None),
            lease_until: Set(None),
            progress_completed: Set(0),
            progress_total: Set(None),
            progress_message: Set(None),
            last_error_code: Set(None),
            last_error_message: Set(None),
            parent_id: Set(request.parent_id.map(|value| value.to_string())),
            recurring_interval_seconds: Set(request
                .recurring_interval_seconds
                .map(|value| i64::try_from(value).unwrap_or(i64::MAX))),
            created_at: Set(now.to_rfc3339()),
            updated_at: Set(now.to_rfc3339()),
            started_at: Set(None),
            finished_at: Set(None),
            cancelled_at: Set(None),
        }
        .insert(connection)
        .await?;
        Ok(id)
    }

    async fn reactivate_completed_background_job_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        key: &str,
    ) -> Result<()> {
        let Some(model) = background_job::Entity::find()
            .filter(background_job::Column::DeduplicationKey.eq(key))
            .filter(background_job::Column::State.eq("completed"))
            .one(connection)
            .await?
        else {
            return Ok(());
        };
        let mut active = model.into_active_model();
        active.state = Set("pending".into());
        active.attempts = Set(0);
        active.deferrals = Set(0);
        active.next_run_at = Set(None);
        active.progress_completed = Set(0);
        active.progress_total = Set(None);
        active.progress_message = Set(None);
        active.last_error_code = Set(None);
        active.last_error_message = Set(None);
        active.finished_at = Set(None);
        active.updated_at = Set(Utc::now().to_rfc3339());
        active.update(connection).await?;
        Ok(())
    }

    async fn reactivate_terminal_background_job_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        key: &str,
    ) -> Result<()> {
        let Some(model) = background_job::Entity::find()
            .filter(background_job::Column::DeduplicationKey.eq(key))
            .filter(background_job::Column::State.is_in(["completed", "failed", "cancelled"]))
            .one(connection)
            .await?
        else {
            return Ok(());
        };
        let mut active = model.into_active_model();
        active.state = Set("pending".into());
        active.attempts = Set(0);
        active.deferrals = Set(0);
        active.next_run_at = Set(None);
        active.lease_owner = Set(None);
        active.lease_until = Set(None);
        active.progress_completed = Set(0);
        active.progress_total = Set(None);
        active.progress_message = Set(None);
        active.last_error_code = Set(None);
        active.last_error_message = Set(None);
        active.started_at = Set(None);
        active.finished_at = Set(None);
        active.cancelled_at = Set(None);
        active.updated_at = Set(Utc::now().to_rfc3339());
        active.update(connection).await?;
        Ok(())
    }

    pub async fn recover_expired_background_jobs(&self) -> Result<u64> {
        let now = Utc::now();
        let cutoff = now.to_rfc3339();
        let models = background_job::Entity::find()
            .filter(background_job::Column::State.eq("running"))
            .filter(background_job::Column::LeaseUntil.lte(cutoff.clone()))
            .all(&self.connection)
            .await?;
        let mut count = 0;
        for model in models {
            let attempts = model.attempts + 1;
            let terminal = attempts >= model.max_attempts;
            let result = background_job::Entity::update_many()
                .col_expr(
                    background_job::Column::State,
                    Expr::value(if terminal { "failed" } else { "retrying" }),
                )
                .col_expr(background_job::Column::Attempts, Expr::value(attempts))
                .col_expr(
                    background_job::Column::NextRunAt,
                    Expr::value((!terminal).then(|| now.to_rfc3339())),
                )
                .col_expr(
                    background_job::Column::LeaseOwner,
                    Expr::value(None::<String>),
                )
                .col_expr(
                    background_job::Column::LeaseUntil,
                    Expr::value(None::<String>),
                )
                .col_expr(
                    background_job::Column::LastErrorCode,
                    Expr::value(Some("worker_lease_expired")),
                )
                .col_expr(
                    background_job::Column::LastErrorMessage,
                    Expr::value(Some("Worker stopped before completing the job")),
                )
                .col_expr(
                    background_job::Column::FinishedAt,
                    Expr::value(terminal.then(|| now.to_rfc3339())),
                )
                .col_expr(
                    background_job::Column::ProgressMessage,
                    Expr::value(None::<String>),
                )
                .col_expr(
                    background_job::Column::UpdatedAt,
                    Expr::value(now.to_rfc3339()),
                )
                .filter(background_job::Column::Id.eq(model.id))
                .filter(background_job::Column::State.eq("running"))
                .filter(background_job::Column::LeaseUntil.lte(cutoff.clone()))
                .exec(&self.connection)
                .await?;
            if result.rows_affected > 0 {
                tracing::warn!(kind = %model.kind, attempts, terminal, lease_until = ?model.lease_until, "recovered expired job lease");
            }
            count += result.rows_affected;
        }
        Ok(count)
    }

    pub async fn release_background_job_lease(&self, owner: &str) -> Result<u64> {
        let now = Utc::now();
        Ok(background_job::Entity::update_many()
            .col_expr(background_job::Column::State, Expr::value("retrying"))
            .col_expr(
                background_job::Column::NextRunAt,
                Expr::value(Some(now.to_rfc3339())),
            )
            .col_expr(
                background_job::Column::LeaseOwner,
                Expr::value(None::<String>),
            )
            .col_expr(
                background_job::Column::LeaseUntil,
                Expr::value(None::<String>),
            )
            .col_expr(
                background_job::Column::ProgressMessage,
                Expr::value(None::<String>),
            )
            .col_expr(
                background_job::Column::LastErrorCode,
                Expr::value(Some("service_shutdown")),
            )
            .col_expr(
                background_job::Column::LastErrorMessage,
                Expr::value(Some("Service stopped before the job completed")),
            )
            .col_expr(
                background_job::Column::UpdatedAt,
                Expr::value(now.to_rfc3339()),
            )
            .filter(background_job::Column::State.eq("running"))
            .filter(
                Condition::any()
                    .add(background_job::Column::LeaseOwner.eq(owner))
                    .add(background_job::Column::LeaseOwner.starts_with(format!("{owner}:"))),
            )
            .exec(&self.connection)
            .await?
            .rows_affected)
    }

    pub async fn claim_background_job(
        &self,
        owner: &str,
        lane: &str,
        lease_duration: std::time::Duration,
    ) -> Result<Option<StoredBackgroundJob>> {
        let transaction = self.begin_write().await?;
        let now = Utc::now();
        let selected = transaction.query_one_raw(Statement::from_sql_and_values(
            transaction.get_database_backend(),
            r#"
            SELECT j.id
              FROM background_jobs j
              LEFT JOIN provider_states p ON p.id = j.provider_id
             WHERE j.state IN ('pending', 'retrying')
               AND j.lane = ?
               AND (j.next_run_at IS NULL OR j.next_run_at <= ?)
               AND NOT EXISTS (
                   SELECT 1 FROM background_jobs running
                    WHERE running.state = 'running' AND running.provider_id = j.provider_id
               )
               AND (
                   p.id IS NULL OR p.state IN ('blocked', 'paused')
                   OR (
                       (p.state != 'cooldown' OR p.retry_at IS NULL OR julianday(p.retry_at) <= julianday(?))
                       AND (p.last_background_request_at IS NULL
                            OR (julianday(?) - julianday(p.last_background_request_at)) * 86400000
                                >= p.background_minimum_interval_ms)
                   )
               )
             ORDER BY j.priority DESC, j.created_at ASC, j.id ASC
             LIMIT 1
            "#,
            [lane.into(), now.to_rfc3339().into(), now.to_rfc3339().into(), now.to_rfc3339().into()],
        )).await?;
        let Some(selected) = selected else {
            return Ok(None);
        };
        let id: String = selected.try_get("", "id")?;
        let model = background_job::Entity::find_by_id(id)
            .one(&transaction)
            .await?
            .context("selected background job disappeared")?;
        let stored = stored_background_job(&model)?;
        let result = background_job::Entity::update_many()
            .col_expr(background_job::Column::State, Expr::value("running"))
            .col_expr(
                background_job::Column::LeaseOwner,
                Expr::value(Some(owner.to_owned())),
            )
            .col_expr(
                background_job::Column::LeaseUntil,
                Expr::value(Some(
                    (now + chrono::Duration::from_std(lease_duration)?).to_rfc3339(),
                )),
            )
            .col_expr(
                background_job::Column::StartedAt,
                Expr::value(Some(now.to_rfc3339())),
            )
            .col_expr(
                background_job::Column::UpdatedAt,
                Expr::value(now.to_rfc3339()),
            )
            .filter(background_job::Column::Id.eq(model.id))
            .filter(background_job::Column::State.is_in(["pending", "retrying"]))
            .exec(&transaction)
            .await?;
        transaction.commit().await?;
        Ok((result.rows_affected == 1).then_some(stored))
    }

    pub async fn checkpoint_store_batch(
        &self,
        (id, owner): (Uuid, &str),
        next: &str,
    ) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let changed = background_job::Entity::update_many()
            .col_expr(
                background_job::Column::PayloadJson,
                Expr::value(serde_json::json!({"phase":next})),
            )
            .col_expr(background_job::Column::UpdatedAt, Expr::value(now.clone()))
            .filter(background_job::Column::Id.eq(id.to_string()))
            .filter(background_job::Column::Kind.eq(crate::background::RECONCILE_LIBRARY_STORE))
            .filter(background_job::Column::State.eq("running"))
            .filter(background_job::Column::LeaseOwner.eq(owner))
            .filter(background_job::Column::LeaseUntil.gt(now))
            .exec(&self.connection)
            .await?;
        anyhow::ensure!(
            changed.rows_affected == 1,
            "lost store reconciliation lease"
        );
        Ok(())
    }

    pub async fn heartbeat_background_job(
        &self,
        id: Uuid,
        owner: &str,
        lease_duration: std::time::Duration,
        completed: u64,
        total: Option<u64>,
        message: Option<&str>,
    ) -> Result<bool> {
        let now = Utc::now();
        let result = background_job::Entity::update_many()
            .col_expr(
                background_job::Column::LeaseUntil,
                Expr::value(Some(
                    (now + chrono::Duration::from_std(lease_duration)?).to_rfc3339(),
                )),
            )
            .col_expr(
                background_job::Column::ProgressCompleted,
                Expr::value(i64::try_from(completed).unwrap_or(i64::MAX)),
            )
            .col_expr(
                background_job::Column::ProgressTotal,
                Expr::value(total.map(|value| i64::try_from(value).unwrap_or(i64::MAX))),
            )
            .col_expr(
                background_job::Column::ProgressMessage,
                Expr::value(message.map(|value| value.chars().take(200).collect::<String>())),
            )
            .col_expr(
                background_job::Column::UpdatedAt,
                Expr::value(now.to_rfc3339()),
            )
            .filter(background_job::Column::Id.eq(id.to_string()))
            .filter(background_job::Column::State.eq("running"))
            .filter(background_job::Column::LeaseOwner.eq(owner))
            .filter(background_job::Column::LeaseUntil.gt(now.to_rfc3339()))
            .exec(&self.connection)
            .await?;
        Ok(result.rows_affected == 1)
    }

    pub(crate) async fn check_current_job_claim(&self) -> Result<()> {
        if let Ok((id, owner)) = JOB_CLAIM.try_with(Clone::clone) {
            anyhow::ensure!(
                self.owns_background_job(id, &owner).await?,
                "Background job no longer owns its lease"
            );
        }
        Ok(())
    }

    pub async fn owns_background_job(&self, id: Uuid, owner: &str) -> Result<bool> {
        self.owns_background_job_on(&self.connection, id, owner)
            .await
    }

    async fn owns_background_job_on<C: ConnectionTrait>(
        &self,
        db: &C,
        id: Uuid,
        owner: &str,
    ) -> Result<bool> {
        Ok(background_job::Entity::find_by_id(id.to_string())
            .filter(background_job::Column::State.eq("running"))
            .filter(background_job::Column::LeaseOwner.eq(owner))
            .filter(background_job::Column::LeaseUntil.gt(Utc::now().to_rfc3339()))
            .one(db)
            .await?
            .is_some())
    }

    pub async fn set_background_job_provider(&self, id: Uuid, provider_id: &str) -> Result<()> {
        background_job::Entity::update_many()
            .col_expr(
                background_job::Column::ProviderId,
                Expr::value(Some(provider_id.to_owned())),
            )
            .col_expr(
                background_job::Column::UpdatedAt,
                Expr::value(Utc::now().to_rfc3339()),
            )
            .filter(background_job::Column::Id.eq(id.to_string()))
            .filter(background_job::Column::State.eq("running"))
            .exec(&self.connection)
            .await?;
        Ok(())
    }

    pub async fn complete_background_job(&self, id: Uuid, owner: &str) -> Result<()> {
        let transaction = self.begin_write().await?;
        let Some(model) = background_job::Entity::find_by_id(id.to_string())
            .filter(background_job::Column::LeaseOwner.eq(owner))
            .filter(background_job::Column::State.eq("running"))
            .filter(background_job::Column::LeaseUntil.gt(Utc::now().to_rfc3339()))
            .one(&transaction)
            .await?
        else {
            return Ok(());
        };
        if model.state == "cancelled" {
            return Ok(());
        }
        let now = Utc::now();
        let recurring = model.recurring_interval_seconds;
        let mut active = model.into_active_model();
        if let Some(seconds) = recurring {
            if active.kind.as_ref() == crate::background::RECONCILE_LIBRARY_STORE {
                active.payload_json = Set(serde_json::json!({}));
            }
            active.state = Set("pending".into());
            active.attempts = Set(0);
            active.deferrals = Set(0);
            active.next_run_at = Set(Some(
                (now + chrono::Duration::seconds(seconds.max(1))).to_rfc3339(),
            ));
            active.progress_completed = Set(0);
            active.progress_total = Set(None);
            active.progress_message = Set(None);
        } else {
            active.state = Set("completed".into());
            active.next_run_at = Set(None);
        }
        active.lease_owner = Set(None);
        active.lease_until = Set(None);
        active.progress_message = Set(None);
        active.last_error_code = Set(None);
        active.last_error_message = Set(None);
        active.finished_at = Set(Some(now.to_rfc3339()));
        active.updated_at = Set(now.to_rfc3339());
        active.update(&transaction).await?;
        transaction.commit().await?;
        Ok(())
    }

    pub async fn fail_background_job(
        &self,
        id: Uuid,
        owner: &str,
        code: &str,
        message: &str,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        let Some(model) = background_job::Entity::find_by_id(id.to_string())
            .filter(background_job::Column::LeaseOwner.eq(owner))
            .filter(background_job::Column::State.eq("running"))
            .filter(background_job::Column::LeaseUntil.gt(Utc::now().to_rfc3339()))
            .one(&transaction)
            .await?
        else {
            return Ok(());
        };
        if model.state == "cancelled" {
            return Ok(());
        }
        let now = Utc::now().to_rfc3339();
        let mut active = model.into_active_model();
        active.state = Set("failed".into());
        active.next_run_at = Set(None);
        active.lease_owner = Set(None);
        active.lease_until = Set(None);
        active.last_error_code = Set(Some(code.chars().take(100).collect()));
        active.last_error_message = Set(Some(message.chars().take(500).collect()));
        active.finished_at = Set(Some(now.clone()));
        active.updated_at = Set(now);
        active.update(&transaction).await?;
        transaction.commit().await?;
        Ok(())
    }

    pub async fn wait_background_job(
        &self,
        id: Uuid,
        owner: &str,
        code: &str,
        message: &str,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        let Some(model) = background_job::Entity::find_by_id(id.to_string())
            .filter(background_job::Column::LeaseOwner.eq(owner))
            .filter(background_job::Column::State.eq("running"))
            .filter(background_job::Column::LeaseUntil.gt(Utc::now().to_rfc3339()))
            .one(&transaction)
            .await?
        else {
            return Ok(());
        };
        if model.state == "cancelled" {
            return Ok(());
        }
        let now = Utc::now().to_rfc3339();
        let deferrals = model.deferrals.saturating_add(1);
        let mut active = model.into_active_model();
        active.state = Set("waiting".into());
        active.deferrals = Set(deferrals);
        active.next_run_at = Set(None);
        active.lease_owner = Set(None);
        active.lease_until = Set(None);
        active.progress_message = Set(None);
        active.last_error_code = Set(Some(code.chars().take(100).collect()));
        active.last_error_message = Set(Some(message.chars().take(500).collect()));
        active.finished_at = Set(None);
        active.updated_at = Set(now);
        active.update(&transaction).await?;
        transaction.commit().await?;
        Ok(())
    }

    pub async fn active_background_jobs_by_kind(&self, kind: &str) -> Result<u64> {
        Ok(background_job::Entity::find()
            .filter(background_job::Column::Kind.eq(kind))
            .filter(
                background_job::Column::State.is_in(["pending", "running", "retrying", "waiting"]),
            )
            .count(&self.connection)
            .await?)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn retry_background_job(
        &self,
        id: Uuid,
        owner: &str,
        delay: std::time::Duration,
        increment_attempt: bool,
        code: &str,
        message: &str,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        let Some(model) = background_job::Entity::find_by_id(id.to_string())
            .filter(background_job::Column::LeaseOwner.eq(owner))
            .filter(background_job::Column::State.eq("running"))
            .filter(background_job::Column::LeaseUntil.gt(Utc::now().to_rfc3339()))
            .one(&transaction)
            .await?
        else {
            return Ok(());
        };
        if model.state == "cancelled" {
            return Ok(());
        }
        let attempts = model.attempts + i64::from(increment_attempt);
        let deferrals = model.deferrals + i64::from(!increment_attempt);
        let terminal = increment_attempt && attempts >= model.max_attempts;
        let now = Utc::now();
        let mut active = model.into_active_model();
        active.state = Set(if terminal { "failed" } else { "retrying" }.into());
        active.attempts = Set(attempts);
        active.deferrals = Set(deferrals);
        active.next_run_at = Set((!terminal).then(|| {
            (now + chrono::Duration::from_std(delay).unwrap_or_else(|_| chrono::Duration::hours(1)))
                .to_rfc3339()
        }));
        active.lease_owner = Set(None);
        active.lease_until = Set(None);
        active.progress_message = Set(None);
        active.last_error_code = Set(Some(code.into()));
        active.last_error_message = Set(Some(message.chars().take(500).collect()));
        active.finished_at = Set(terminal.then(|| now.to_rfc3339()));
        active.updated_at = Set(now.to_rfc3339());
        active.update(&transaction).await?;
        transaction.commit().await?;
        Ok(())
    }

    pub async fn background_jobs_overview(&self, limit: u64) -> Result<BackgroundJobsOverview> {
        let mut counts = BackgroundJobCounts::default();
        for (state, count) in [
            ("pending", &mut counts.pending),
            ("running", &mut counts.running),
            ("retrying", &mut counts.retrying),
            ("waiting", &mut counts.waiting),
            ("completed", &mut counts.completed),
            ("failed", &mut counts.failed),
            ("cancelled", &mut counts.cancelled),
        ] {
            *count = background_job::Entity::find()
                .filter(background_job::Column::State.eq(state))
                .count(&self.connection)
                .await?;
        }
        let limit = limit.clamp(1, 500);
        let mut jobs = Vec::new();
        for state in [
            "running",
            "retrying",
            "waiting",
            "failed",
            "pending",
            "completed",
            "cancelled",
        ] {
            let remaining = limit.saturating_sub(jobs.len() as u64);
            if remaining == 0 {
                break;
            }
            let mut query = background_job::Entity::find()
                .filter(background_job::Column::State.eq(state))
                .limit(remaining);
            query = if state == "pending" {
                query
                    .order_by_desc(background_job::Column::Priority)
                    .order_by_asc(background_job::Column::CreatedAt)
            } else if state == "retrying" {
                query
                    .order_by_asc(background_job::Column::NextRunAt)
                    .order_by_desc(background_job::Column::Priority)
            } else {
                query.order_by_desc(background_job::Column::UpdatedAt)
            };
            jobs.extend(
                query
                    .all(&self.connection)
                    .await?
                    .into_iter()
                    .map(background_job_status)
                    .collect::<Result<Vec<_>>>()?,
            );
        }
        Ok(BackgroundJobsOverview { counts, jobs })
    }

    pub async fn prune_background_jobs(&self, retention: chrono::Duration) -> Result<u64> {
        let cutoff = (Utc::now() - retention).to_rfc3339();
        Ok(background_job::Entity::delete_many()
            .filter(background_job::Column::State.is_in(["completed", "cancelled"]))
            .filter(background_job::Column::UpdatedAt.lt(cutoff))
            .filter(Expr::cust("deduplication_key NOT LIKE 'cleanup-plex:%' AND deduplication_key NOT LIKE 'cleanup-target:%'"))
            .exec(&self.connection)
            .await?
            .rows_affected)
    }

    pub async fn cancel_background_job(&self, id: Uuid) -> Result<bool> {
        let transaction = self.begin_write().await?;
        let Some(model) = background_job::Entity::find_by_id(id.to_string())
            .one(&transaction)
            .await?
        else {
            return Ok(false);
        };
        if matches!(model.state.as_str(), "completed" | "failed" | "cancelled") {
            return Ok(false);
        }
        let channel_run_id = (model.kind == crate::background::REFRESH_CHANNEL)
            .then(|| {
                model
                    .payload_json
                    .get("runId")
                    .and_then(Value::as_str)
                    .map(Uuid::parse_str)
            })
            .flatten()
            .transpose()?;
        let download_id = (model.kind == crate::background::SUBMIT_DOWNLOAD)
            .then(|| {
                model
                    .payload_json
                    .get("jobId")
                    .and_then(Value::as_str)
                    .map(Uuid::parse_str)
            })
            .flatten()
            .transpose()?;
        let now = Utc::now();
        let mut active = model.into_active_model();
        active.state = Set("cancelled".into());
        active.cancelled_at = Set(Some(now.to_rfc3339()));
        active.lease_owner = Set(None);
        active.lease_until = Set(None);
        active.progress_message = Set(None);
        active.updated_at = Set(now.to_rfc3339());
        active.update(&transaction).await?;
        if let Some(run_id) = channel_run_id {
            self.finish_channel_run_on(
                &transaction,
                run_id,
                ChannelRunStatus::Failed,
                None,
                Some("Channel refresh cancelled"),
            )
            .await?;
        }
        if let Some(id) = download_id
            && let Some(job) = download_job::Entity::find_by_id(id.to_string())
                .one(&transaction)
                .await?
            && matches!(
                job.state.as_str(),
                "queued" | "fetching_metadata" | "submitting"
            )
        {
            let message = if job.state == "submitting" {
                "Submission cancelled after dispatch may have begun. Review the tracker and client before retrying."
            } else {
                "Submission cancelled before the torrent was added to the client."
            };
            self.set_job_state_on(
                &transaction,
                id,
                DownloadState::Failed,
                Some(("submission_cancelled", message)),
            )
            .await?;
        }
        transaction.commit().await?;
        Ok(true)
    }

    pub async fn retry_failed_background_job(&self, id: Uuid) -> Result<bool> {
        let Some(model) = background_job::Entity::find_by_id(id.to_string())
            .filter(background_job::Column::State.is_in(["failed", "cancelled"]))
            .one(&self.connection)
            .await?
        else {
            return Ok(false);
        };
        let mut active = model.into_active_model();
        active.state = Set("pending".into());
        active.attempts = Set(0);
        active.next_run_at = Set(None);
        active.lease_owner = Set(None);
        active.lease_until = Set(None);
        active.progress_completed = Set(0);
        active.progress_total = Set(None);
        active.progress_message = Set(None);
        active.last_error_code = Set(None);
        active.last_error_message = Set(None);
        active.finished_at = Set(None);
        active.cancelled_at = Set(None);
        active.updated_at = Set(Utc::now().to_rfc3339());
        active.update(&self.connection).await?;
        Ok(true)
    }

    pub async fn retry_background_job_by_key(&self, key: &str) -> Result<bool> {
        let Some(model) = background_job::Entity::find()
            .filter(background_job::Column::DeduplicationKey.eq(key))
            .filter(background_job::Column::State.is_in(["failed", "cancelled", "completed"]))
            .one(&self.connection)
            .await?
        else {
            return Ok(false);
        };
        let mut active = model.into_active_model();
        active.state = Set("pending".into());
        active.attempts = Set(0);
        active.deferrals = Set(0);
        active.next_run_at = Set(None);
        active.lease_owner = Set(None);
        active.lease_until = Set(None);
        active.progress_completed = Set(0);
        active.progress_total = Set(None);
        active.progress_message = Set(None);
        active.last_error_code = Set(None);
        active.last_error_message = Set(None);
        active.finished_at = Set(None);
        active.cancelled_at = Set(None);
        active.updated_at = Set(Utc::now().to_rfc3339());
        active.update(&self.connection).await?;
        Ok(true)
    }

    pub async fn background_job_id_by_key(&self, key: &str) -> Result<Option<Uuid>> {
        background_job::Entity::find()
            .filter(background_job::Column::DeduplicationKey.eq(key))
            .one(&self.connection)
            .await?
            .map(|model| Uuid::parse_str(&model.id).map_err(Into::into))
            .transpose()
    }

    pub async fn background_job_by_key(&self, key: &str) -> Result<Option<BackgroundJobStatus>> {
        background_job::Entity::find()
            .filter(background_job::Column::DeduplicationKey.eq(key))
            .one(&self.connection)
            .await?
            .map(background_job_status)
            .transpose()
    }

    pub async fn retry_completed_background_job_by_key(&self, key: &str) -> Result<bool> {
        let Some(model) = background_job::Entity::find()
            .filter(background_job::Column::DeduplicationKey.eq(key))
            .filter(background_job::Column::State.eq("completed"))
            .one(&self.connection)
            .await?
        else {
            return Ok(false);
        };
        let mut active = model.into_active_model();
        active.state = Set("pending".into());
        active.attempts = Set(0);
        active.deferrals = Set(0);
        active.next_run_at = Set(None);
        active.progress_completed = Set(0);
        active.progress_total = Set(None);
        active.progress_message = Set(None);
        active.last_error_code = Set(None);
        active.last_error_message = Set(None);
        active.finished_at = Set(None);
        active.updated_at = Set(Utc::now().to_rfc3339());
        active.update(&self.connection).await?;
        Ok(true)
    }

    pub async fn resume_waiting_jobs_for_provider(&self, provider_id: &str) -> Result<u64> {
        let now = Utc::now().to_rfc3339();
        Ok(background_job::Entity::update_many()
            .col_expr(background_job::Column::State, Expr::value("pending"))
            .col_expr(
                background_job::Column::NextRunAt,
                Expr::value(Some(now.clone())),
            )
            .col_expr(
                background_job::Column::LastErrorCode,
                Expr::value(None::<String>),
            )
            .col_expr(
                background_job::Column::LastErrorMessage,
                Expr::value(None::<String>),
            )
            .col_expr(background_job::Column::UpdatedAt, Expr::value(now))
            .filter(background_job::Column::State.eq("waiting"))
            .filter(background_job::Column::ProviderId.eq(provider_id))
            .exec(&self.connection)
            .await?
            .rows_affected)
    }

    async fn resume_waiting_single_coverages(
        &self,
        tracker: &str,
        group_ids: &[i64],
    ) -> Result<u64> {
        if group_ids.is_empty() {
            return Ok(0);
        }
        let tracker = tracker.to_ascii_lowercase();
        let keys = group_ids
            .iter()
            .map(|group_id| format!("single-coverage:{tracker}:{group_id}:v2"))
            .collect::<Vec<_>>();
        let now = Utc::now().to_rfc3339();
        Ok(background_job::Entity::update_many()
            .col_expr(background_job::Column::State, Expr::value("pending"))
            .col_expr(
                background_job::Column::NextRunAt,
                Expr::value(Some(now.clone())),
            )
            .col_expr(background_job::Column::UpdatedAt, Expr::value(now))
            .filter(background_job::Column::State.eq("waiting"))
            .filter(background_job::Column::DeduplicationKey.is_in(keys))
            .exec(&self.connection)
            .await?
            .rows_affected)
    }

    pub async fn reconcile_waiting_single_coverages(&self) -> Result<u64> {
        let now = Utc::now().to_rfc3339();
        Ok(background_job::Entity::update_many()
            .col_expr(background_job::Column::State, Expr::value("pending"))
            .col_expr(
                background_job::Column::NextRunAt,
                Expr::value(Some(now.clone())),
            )
            .col_expr(
                background_job::Column::LastErrorCode,
                Expr::value(None::<String>),
            )
            .col_expr(
                background_job::Column::LastErrorMessage,
                Expr::value(None::<String>),
            )
            .col_expr(background_job::Column::UpdatedAt, Expr::value(now))
            .filter(background_job::Column::Kind.eq("compute_single_coverage"))
            .filter(background_job::Column::State.eq("waiting"))
            .exec(&self.connection)
            .await?
            .rows_affected)
    }

    pub async fn reconcile_waiting_single_coverage_track_indexes(&self) -> Result<u64> {
        let jobs = background_job::Entity::find()
            .filter(background_job::Column::Kind.eq("compute_single_coverage"))
            .filter(background_job::Column::State.eq("waiting"))
            .filter(background_job::Column::LastErrorMessage.contains("Single tracklist"))
            .all(&self.connection)
            .await?;
        let mut reconciled = 0;
        for job in jobs {
            let tracker = job
                .payload_json
                .get("tracker")
                .and_then(Value::as_str)
                .context("waiting Single coverage job is missing its tracker")?;
            let group_id = job
                .payload_json
                .get("groupId")
                .and_then(Value::as_i64)
                .context("waiting Single coverage job is missing its group id")?;
            self.enqueue_track_index(tracker, group_id).await?;
            reconciled += 1;
        }
        Ok(reconciled)
    }

    pub async fn provider_state(&self, id: &str) -> Result<Option<StoredProviderState>> {
        provider_state::Entity::find_by_id(id)
            .one(&self.connection)
            .await?
            .map(provider_state_from_model)
            .transpose()
    }

    pub async fn put_provider_state(&self, state: &StoredProviderState) -> Result<()> {
        self.put_provider_state_on(&self.connection, state).await
    }

    pub async fn provider_request_windows(&self, provider: &str) -> Result<Option<String>> {
        let row = self
            .connection
            .query_one_raw(Statement::from_sql_and_values(
                self.connection.get_database_backend(),
                "SELECT windows_json FROM provider_request_windows WHERE provider_id = ?",
                [provider.into()],
            ))
            .await?;
        row.map(|row| row.try_get("", "windows_json"))
            .transpose()
            .map_err(Into::into)
    }

    pub async fn put_provider_state_and_windows(
        &self,
        state: &StoredProviderState,
        windows: String,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        self.put_provider_state_on(&transaction, state).await?;
        transaction
            .execute_raw(Statement::from_sql_and_values(
                transaction.get_database_backend(),
                "INSERT INTO provider_request_windows (provider_id, windows_json) VALUES (?, ?)
             ON CONFLICT(provider_id) DO UPDATE SET windows_json = excluded.windows_json",
                [state.id.clone().into(), windows.into()],
            ))
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn put_provider_state_on<C: ConnectionTrait>(
        &self,
        db: &C,
        state: &StoredProviderState,
    ) -> Result<()> {
        let updated_at = Utc::now().to_rfc3339();
        if let Some(model) = provider_state::Entity::find_by_id(&state.id)
            .one(db)
            .await?
        {
            let mut active = model.into_active_model();
            active.display_name = Set(state.display_name.clone());
            active.kind = Set(state.kind.clone());
            active.state = Set(state.state.as_str().into());
            active.reason_code = Set(state.reason_code.clone());
            active.message = Set(state.message.clone());
            active.last_request_at = Set(state.last_request_at.map(|value| value.to_rfc3339()));
            active.last_success_at = Set(state.last_success_at.map(|value| value.to_rfc3339()));
            active.last_failure_at = Set(state.last_failure_at.map(|value| value.to_rfc3339()));
            active.retry_at = Set(state.retry_at.map(|value| value.to_rfc3339()));
            active.last_background_request_at = Set(state
                .last_background_request_at
                .map(|value| value.to_rfc3339()));
            active.consecutive_failures = Set(i64::from(state.consecutive_failures));
            active.minimum_interval_ms =
                Set(i64::try_from(state.minimum_interval_ms).unwrap_or(i64::MAX));
            active.background_minimum_interval_ms =
                Set(i64::try_from(state.background_minimum_interval_ms).unwrap_or(i64::MAX));
            active.max_concurrency = Set(i64::from(state.max_concurrency));
            active.updated_at = Set(updated_at);
            active.update(db).await?;
        } else {
            provider_state::ActiveModel {
                id: Set(state.id.clone()),
                display_name: Set(state.display_name.clone()),
                kind: Set(state.kind.clone()),
                state: Set(state.state.as_str().into()),
                reason_code: Set(state.reason_code.clone()),
                message: Set(state.message.clone()),
                last_request_at: Set(state.last_request_at.map(|value| value.to_rfc3339())),
                last_success_at: Set(state.last_success_at.map(|value| value.to_rfc3339())),
                last_failure_at: Set(state.last_failure_at.map(|value| value.to_rfc3339())),
                retry_at: Set(state.retry_at.map(|value| value.to_rfc3339())),
                last_background_request_at: Set(state
                    .last_background_request_at
                    .map(|value| value.to_rfc3339())),
                consecutive_failures: Set(i64::from(state.consecutive_failures)),
                minimum_interval_ms: Set(
                    i64::try_from(state.minimum_interval_ms).unwrap_or(i64::MAX)
                ),
                background_minimum_interval_ms: Set(i64::try_from(
                    state.background_minimum_interval_ms,
                )
                .unwrap_or(i64::MAX)),
                max_concurrency: Set(i64::from(state.max_concurrency)),
                updated_at: Set(updated_at),
            }
            .insert(db)
            .await?;
        }
        Ok(())
    }

    pub async fn ensure_default_channels(&self) -> Result<()> {
        let now = Utc::now();
        for channel in [
            ChannelConfig::country_chart_default(now),
            ChannelConfig::lastfm_default(now),
            ChannelConfig::library_albums_default(now),
            ChannelConfig::trumped_downloads_default(now),
        ] {
            if channel_config::Entity::find_by_id(channel.id.clone())
                .one(&self.connection)
                .await?
                .is_none()
            {
                self.put_channel(&channel).await?;
            }
        }
        Ok(())
    }

    pub async fn list_channels(&self) -> Result<Vec<ChannelConfig>> {
        channel_config::Entity::find()
            .order_by_asc(channel_config::Column::Id)
            .all(&self.connection)
            .await?
            .into_iter()
            .map(|model| serde_json::from_value(model.config_json).map_err(Into::into))
            .collect()
    }

    pub async fn get_channel(&self, id: &str) -> Result<Option<ChannelConfig>> {
        channel_config::Entity::find_by_id(id)
            .one(&self.connection)
            .await?
            .map(|model| serde_json::from_value(model.config_json).map_err(Into::into))
            .transpose()
    }

    pub async fn put_channel(&self, channel: &ChannelConfig) -> Result<()> {
        let transaction = self.begin_write().await?;
        self.put_channel_on(&transaction, channel).await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn put_channel_on(
        &self,
        transaction: &DatabaseTransaction,
        channel: &ChannelConfig,
    ) -> Result<()> {
        let value = serde_json::to_value(channel)?;
        let kind = channel.kind.as_str();
        if let Some(model) = channel_config::Entity::find_by_id(channel.id.clone())
            .one(transaction)
            .await?
        {
            let mut active = model.into_active_model();
            active.kind = Set(kind.into());
            active.enabled = Set(channel.enabled);
            active.config_json = Set(value);
            active.last_successful_at =
                Set(channel.last_successful_at.map(|value| value.to_rfc3339()));
            active.last_error = Set(channel.last_error.clone());
            active.updated_at = Set(channel.updated_at.to_rfc3339());
            active.update(transaction).await?;
        } else {
            channel_config::ActiveModel {
                id: Set(channel.id.clone()),
                kind: Set(kind.into()),
                enabled: Set(channel.enabled),
                config_json: Set(value),
                last_successful_at: Set(channel.last_successful_at.map(|value| value.to_rfc3339())),
                last_error: Set(channel.last_error.clone()),
                updated_at: Set(channel.updated_at.to_rfc3339()),
            }
            .insert(transaction)
            .await?;
        }
        Ok(())
    }

    pub async fn active_channel_run(&self, channel_id: &str) -> Result<Option<ChannelRun>> {
        channel_run::Entity::find()
            .filter(channel_run::Column::ChannelId.eq(channel_id))
            .filter(channel_run::Column::Status.eq("running"))
            .order_by_desc(channel_run::Column::StartedAt)
            .one(&self.connection)
            .await?
            .map(channel_run_from_model)
            .transpose()
    }

    pub async fn recover_channel_runs(&self) -> Result<()> {
        for model in channel_run::Entity::find()
            .filter(channel_run::Column::Status.eq("running"))
            .all(&self.connection)
            .await?
        {
            let key = format!("channel-refresh:{}", model.id);
            if self.background_job_by_key(&key).await?.is_some_and(|job| {
                matches!(
                    job.state,
                    BackgroundJobState::Pending
                        | BackgroundJobState::Running
                        | BackgroundJobState::Retrying
                        | BackgroundJobState::Waiting
                )
            }) {
                continue;
            }
            let id = Uuid::parse_str(&model.id)?;
            self.finish_channel_run(
                id,
                ChannelRunStatus::Failed,
                model.pack_id.as_deref().map(Uuid::parse_str).transpose()?,
                Some("Service restarted during channel refresh"),
            )
            .await?;
        }
        Ok(())
    }

    pub async fn create_channel_run(
        &self,
        channel_id: &str,
        trigger: ChannelRunTrigger,
    ) -> Result<Option<ChannelRun>> {
        let transaction = self.begin_write().await?;
        if channel_run::Entity::find()
            .filter(channel_run::Column::ChannelId.eq(channel_id))
            .filter(channel_run::Column::Status.eq("running"))
            .one(&transaction)
            .await?
            .is_some()
        {
            transaction.rollback().await?;
            return Ok(None);
        }
        let now = Utc::now();
        let run = ChannelRun {
            id: Uuid::new_v4(),
            channel_id: channel_id.into(),
            trigger,
            status: ChannelRunStatus::Running,
            phase: Some(ChannelRunPhase::Discovering),
            progress_completed: 0,
            progress_total: None,
            progress_message: Some("Contacting recommendation source".into()),
            retry_at: None,
            pack_id: None,
            error: None,
            started_at: now,
            updated_at: now,
            finished_at: None,
        };
        channel_run::ActiveModel {
            id: Set(run.id.to_string()),
            channel_id: Set(run.channel_id.clone()),
            trigger: Set(channel_run_trigger(&run.trigger).into()),
            status: Set("running".into()),
            phase: Set(Some("discovering".into())),
            progress_completed: Set(0),
            progress_total: Set(None),
            progress_message: Set(run.progress_message.clone()),
            retry_at: Set(None),
            pack_id: Set(None),
            error: Set(None),
            started_at: Set(run.started_at.to_rfc3339()),
            updated_at: Set(run.updated_at.to_rfc3339()),
            finished_at: Set(None),
        }
        .insert(&transaction)
        .await?;
        if let Some(model) = channel_config::Entity::find_by_id(channel_id)
            .one(&transaction)
            .await?
        {
            let mut config: ChannelConfig = serde_json::from_value(model.config_json)?;
            config.last_attempt_at = Some(now);
            config.last_error = None;
            config.updated_at = now;
            self.put_channel_on(&transaction, &config).await?;
        }
        self.enqueue_background_job_on(
            &transaction,
            EnqueueBackgroundJob {
                deduplication_key: &format!("channel-refresh:{}", run.id),
                kind: crate::background::REFRESH_CHANNEL,
                payload: serde_json::json!({ "runId": run.id }),
                provider_id: None,
                lane: "channel",
                priority: 25,
                max_attempts: 8,
                next_run_at: None,
                parent_id: None,
                recurring_interval_seconds: None,
            },
        )
        .await?;
        self.append_resource_change_event_on(
            &transaction,
            "channels,operations",
            "channels,background-jobs",
            "channel_run_started",
            None,
        )
        .await?;
        transaction.commit().await?;
        Ok(Some(run))
    }

    pub async fn get_channel_run(&self, id: Uuid) -> Result<Option<ChannelRun>> {
        channel_run::Entity::find_by_id(id.to_string())
            .one(&self.connection)
            .await?
            .map(channel_run_from_model)
            .transpose()
    }

    pub async fn finish_channel_run(
        &self,
        id: Uuid,
        status: ChannelRunStatus,
        pack_id: Option<Uuid>,
        error: Option<&str>,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        self.finish_channel_run_on(&transaction, id, status, pack_id, error)
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn finish_channel_run_on(
        &self,
        transaction: &DatabaseTransaction,
        id: Uuid,
        status: ChannelRunStatus,
        pack_id: Option<Uuid>,
        error: Option<&str>,
    ) -> Result<()> {
        if let Some(model) = channel_run::Entity::find_by_id(id.to_string())
            .filter(channel_run::Column::Status.eq("running"))
            .one(transaction)
            .await?
        {
            let channel_id = model.channel_id.clone();
            let mut active = model.into_active_model();
            active.status = Set(channel_run_status(&status).into());
            active.pack_id = Set(pack_id.map(|value| value.to_string()));
            active.error = Set(error.map(|value| value.chars().take(500).collect()));
            active.retry_at = Set(None);
            let now = Utc::now().to_rfc3339();
            active.updated_at = Set(now.clone());
            active.finished_at = Set(Some(now));
            active.update(transaction).await?;
            if let Some(model) = channel_config::Entity::find_by_id(channel_id)
                .one(transaction)
                .await?
            {
                let mut channel: ChannelConfig = serde_json::from_value(model.config_json)?;
                if status == ChannelRunStatus::Successful {
                    channel.last_successful_at = Some(Utc::now());
                }
                channel.last_error = error.map(|value| value.chars().take(500).collect());
                channel.failure_count = if error.is_some() {
                    channel.failure_count.saturating_add(1)
                } else {
                    0
                };
                channel.updated_at = Utc::now();
                self.put_channel_on(transaction, &channel).await?;
            }
            self.append_resource_change_event_on(
                transaction,
                "channels,catalog",
                "channels",
                "channel_run_finished",
                None,
            )
            .await?;
        }
        Ok(())
    }

    pub async fn update_channel_run_progress(
        &self,
        id: Uuid,
        phase: ChannelRunPhase,
        completed: u32,
        total: Option<u32>,
        message: Option<&str>,
    ) -> Result<()> {
        if let Some(model) = channel_run::Entity::find_by_id(id.to_string())
            .filter(channel_run::Column::Status.eq("running"))
            .one(&self.connection)
            .await?
        {
            let mut active = model.into_active_model();
            active.phase = Set(Some(channel_run_phase(&phase).into()));
            active.progress_completed = Set(completed.min(i32::MAX as u32) as i32);
            active.progress_total = Set(total.map(|value| value.min(i32::MAX as u32) as i32));
            active.progress_message = Set(message.map(|value| value.chars().take(200).collect()));
            active.retry_at = Set(None);
            active.updated_at = Set(Utc::now().to_rfc3339());
            active.update(&self.connection).await?;
        }
        Ok(())
    }

    pub async fn wait_channel_run_for_provider(
        &self,
        id: Uuid,
        completed: u32,
        total: u32,
        message: &str,
        retry_at: DateTime<Utc>,
    ) -> Result<()> {
        if let Some(model) = channel_run::Entity::find_by_id(id.to_string())
            .filter(channel_run::Column::Status.eq("running"))
            .one(&self.connection)
            .await?
        {
            let mut active = model.into_active_model();
            active.phase = Set(Some(
                channel_run_phase(&ChannelRunPhase::WaitingProvider).into(),
            ));
            active.progress_completed = Set(completed.min(i32::MAX as u32) as i32);
            active.progress_total = Set(Some(total.min(i32::MAX as u32) as i32));
            active.progress_message = Set(Some(message.chars().take(200).collect()));
            active.retry_at = Set(Some(retry_at.to_rfc3339()));
            active.updated_at = Set(Utc::now().to_rfc3339());
            active.update(&self.connection).await?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub async fn create_channel_pack(
        &self,
        channel_id: &str,
        source_title: &str,
        partial: bool,
        preference_fingerprint: &str,
        items: &[ChannelPackItem],
    ) -> Result<Uuid> {
        let transaction = self.begin_write().await?;
        let id = self
            .create_channel_pack_on(
                &transaction,
                channel_id,
                source_title,
                partial,
                preference_fingerprint,
                items,
            )
            .await?;
        transaction.commit().await?;
        Ok(id)
    }

    pub async fn publish_channel_run_pack(
        &self,
        run_id: Uuid,
        source_title: &str,
        partial: bool,
        preference_fingerprint: &str,
        items: &[ChannelPackItem],
    ) -> Result<(Uuid, ChannelRunStatus)> {
        let transaction = self.begin_write().await?;
        let run = channel_run::Entity::find_by_id(run_id.to_string())
            .filter(channel_run::Column::Status.eq("running"))
            .one(&transaction)
            .await?
            .context("channel run no longer owns its publication")?;
        let status = if partial {
            ChannelRunStatus::Partial
        } else {
            ChannelRunStatus::Successful
        };
        let pack_id = self
            .create_channel_pack_on(
                &transaction,
                &run.channel_id,
                source_title,
                partial,
                preference_fingerprint,
                items,
            )
            .await?;
        self.finish_channel_run_on(&transaction, run_id, status.clone(), Some(pack_id), None)
            .await?;
        transaction.commit().await?;
        Ok((pack_id, status))
    }

    async fn create_channel_pack_on(
        &self,
        transaction: &DatabaseTransaction,
        channel_id: &str,
        source_title: &str,
        partial: bool,
        preference_fingerprint: &str,
        items: &[ChannelPackItem],
    ) -> Result<Uuid> {
        let id = Uuid::new_v4();
        channel_pack::ActiveModel {
            id: Set(id.to_string()),
            channel_id: Set(channel_id.into()),
            decision: Set("open".into()),
            partial: Set(partial),
            source_title: Set(source_title.into()),
            plan_version: Set(1),
            preference_fingerprint: Set(preference_fingerprint.into()),
            created_at: Set(Utc::now().to_rfc3339()),
            decided_at: Set(None),
        }
        .insert(transaction)
        .await?;
        for item in items {
            channel_pack_item::ActiveModel {
                pack_id: Set(id.to_string()),
                ordinal: Set(item.ordinal as i32),
                item_json: Set(serde_json::to_value(item)?),
            }
            .insert(transaction)
            .await?;
        }
        Ok(id)
    }

    pub async fn get_channel_pack(
        &self,
        id: Uuid,
        current_fingerprint: &str,
    ) -> Result<Option<ChannelPack>> {
        let Some(model) = channel_pack::Entity::find_by_id(id.to_string())
            .one(&self.connection)
            .await?
        else {
            return Ok(None);
        };
        let items = channel_pack_item::Entity::find()
            .filter(channel_pack_item::Column::PackId.eq(id.to_string()))
            .order_by_asc(channel_pack_item::Column::Ordinal)
            .all(&self.connection)
            .await?
            .into_iter()
            .map(|model| serde_json::from_value(model.item_json).map_err(Into::into))
            .collect::<Result<Vec<ChannelPackItem>>>()?;
        Ok(Some(channel_pack_from_model(
            model,
            items,
            current_fingerprint,
        )?))
    }

    pub async fn list_channel_packs(
        &self,
        channel_id: &str,
        limit: u64,
        offset: u64,
    ) -> Result<Vec<ChannelPackSummary>> {
        let models = channel_pack::Entity::find()
            .filter(channel_pack::Column::ChannelId.eq(channel_id))
            .order_by_desc(channel_pack::Column::CreatedAt)
            .limit(limit.min(100))
            .offset(offset)
            .all(&self.connection)
            .await?;
        let mut result = Vec::with_capacity(models.len());
        for model in models {
            let items = channel_pack_item::Entity::find()
                .filter(channel_pack_item::Column::PackId.eq(model.id.clone()))
                .all(&self.connection)
                .await?
                .into_iter()
                .map(|item| serde_json::from_value(item.item_json).map_err(Into::into))
                .collect::<Result<Vec<ChannelPackItem>>>()?;
            let pack = channel_pack_from_model(model, items, "")?;
            result.push(ChannelPackSummary {
                id: pack.id,
                channel_id: pack.channel_id,
                decision: pack.decision,
                partial: pack.partial,
                source_title: pack.source_title,
                plan_version: pack.plan_version,
                summary: pack.summary,
                created_at: pack.created_at,
            });
        }
        Ok(result)
    }

    pub async fn count_channel_packs(&self, channel_id: &str) -> Result<u64> {
        Ok(channel_pack::Entity::find()
            .filter(channel_pack::Column::ChannelId.eq(channel_id))
            .count(&self.connection)
            .await?)
    }

    pub async fn recent_channel_sources(
        &self,
        channel_id: &str,
        pack_limit: u64,
    ) -> Result<Vec<crate::model::RecommendationSource>> {
        let packs = channel_pack::Entity::find()
            .filter(channel_pack::Column::ChannelId.eq(channel_id))
            .order_by_desc(channel_pack::Column::CreatedAt)
            .limit(pack_limit)
            .all(&self.connection)
            .await?;
        let mut sources = Vec::new();
        for pack in packs {
            for item in channel_pack_item::Entity::find()
                .filter(channel_pack_item::Column::PackId.eq(pack.id))
                .all(&self.connection)
                .await?
            {
                let item: ChannelPackItem = serde_json::from_value(item.item_json)?;
                sources.push(item.source);
            }
        }
        Ok(sources)
    }

    pub async fn handled_channel_sources(
        &self,
        channel_id: &str,
    ) -> Result<Vec<crate::model::RecommendationSource>> {
        let pack_ids = channel_pack::Entity::find()
            .filter(channel_pack::Column::ChannelId.eq(channel_id))
            .filter(channel_pack::Column::Decision.eq("accepted"))
            .all(&self.connection)
            .await?
            .into_iter()
            .map(|pack| pack.id)
            .collect::<Vec<_>>();
        if pack_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut sources_by_job = HashMap::new();
        let mut handled_directly = Vec::new();
        for item in channel_pack_item::Entity::find()
            .filter(channel_pack_item::Column::PackId.is_in(pack_ids))
            .all(&self.connection)
            .await?
        {
            let item: ChannelPackItem = serde_json::from_value(item.item_json)?;
            if let Some(job_id) = item.job_id {
                sources_by_job.insert(job_id.to_string(), item.source);
            } else if item.plan_state == crate::model::PackItemPlanState::Submitted {
                handled_directly.push(item.source);
            }
        }
        if sources_by_job.is_empty() {
            return Ok(handled_directly);
        }
        handled_directly.extend(
            download_job::Entity::find()
                .filter(download_job::Column::Id.is_in(sources_by_job.keys().cloned()))
                .filter(download_job::Column::State.ne("failed"))
                .all(&self.connection)
                .await?
                .into_iter()
                .filter_map(|job| sources_by_job.remove(&job.id)),
        );
        Ok(handled_directly)
    }

    pub async fn external_release_link(
        &self,
        provider: &str,
        source_key: &str,
        identity_fingerprint: &str,
    ) -> Result<Option<Uuid>> {
        let Some(link) = external_release_link::Entity::find_by_id((
            provider.to_ascii_lowercase(),
            source_key.to_owned(),
        ))
        .one(&self.connection)
        .await?
        else {
            return Ok(None);
        };
        let reusable = link.decision == "manual"
            || (link.decision == "auto"
                && link.matcher_version == crate::release_matcher::MATCHER_VERSION
                && link.identity_fingerprint == identity_fingerprint);
        reusable
            .then(|| Uuid::parse_str(&link.release_id))
            .transpose()
            .map_err(Into::into)
    }

    pub async fn external_release_candidates(
        &self,
        normalized_titles: &[String],
    ) -> Result<Vec<ReleaseSummary>> {
        if normalized_titles.is_empty() {
            return Ok(Vec::new());
        }
        canonical_release::Entity::find()
            .filter(canonical_release::Column::NormalizedTitle.is_in(normalized_titles.to_vec()))
            .all(&self.connection)
            .await?
            .into_iter()
            .map(|model| cached_release_from_model(model).map(|cached| cached.value))
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn put_external_release_link(
        &self,
        provider: &str,
        source_key: &str,
        release_id: Uuid,
        decision: &str,
        identity_fingerprint: &str,
        score: Option<f64>,
        evidence_json: Value,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        self.put_external_release_link_on(
            &transaction,
            provider,
            source_key,
            release_id,
            decision,
            identity_fingerprint,
            score,
            evidence_json,
        )
        .await?;
        transaction.commit().await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn put_external_release_link_on(
        &self,
        transaction: &DatabaseTransaction,
        provider: &str,
        source_key: &str,
        release_id: Uuid,
        decision: &str,
        identity_fingerprint: &str,
        score: Option<f64>,
        evidence_json: Value,
    ) -> Result<()> {
        let provider = provider.to_ascii_lowercase();
        let now = Utc::now().to_rfc3339();
        if let Some(model) =
            external_release_link::Entity::find_by_id((provider.clone(), source_key.to_owned()))
                .one(transaction)
                .await?
        {
            if model.decision == "manual" && decision != "manual" {
                return Ok(());
            }
            let mut active = model.into_active_model();
            active.release_id = Set(release_id.to_string());
            active.decision = Set(decision.to_owned());
            active.matcher_version = Set(crate::release_matcher::MATCHER_VERSION);
            active.identity_fingerprint = Set(identity_fingerprint.to_owned());
            active.score = Set(score);
            active.evidence_json = Set(evidence_json);
            active.updated_at = Set(now);
            active.update(transaction).await?;
        } else {
            external_release_link::ActiveModel {
                provider: Set(provider),
                source_key: Set(source_key.to_owned()),
                release_id: Set(release_id.to_string()),
                decision: Set(decision.to_owned()),
                matcher_version: Set(crate::release_matcher::MATCHER_VERSION),
                identity_fingerprint: Set(identity_fingerprint.to_owned()),
                score: Set(score),
                evidence_json: Set(evidence_json),
                created_at: Set(now.clone()),
                updated_at: Set(now),
            }
            .insert(transaction)
            .await?;
        }
        Ok(())
    }

    pub async fn release_download_flags(&self, release_id: Uuid) -> Result<(bool, bool)> {
        let links = download_release_link::Entity::find()
            .filter(download_release_link::Column::ReleaseId.eq(release_id.to_string()))
            .all(&self.connection)
            .await?;
        let owned = links.iter().any(|link| link.library_added_at.is_some());
        let downloading = links
            .iter()
            .any(|link| link.present && link.library_added_at.is_none());
        Ok((owned, downloading))
    }

    pub async fn release_inventory_for(
        &self,
        release_ids: &[Uuid],
    ) -> Result<HashMap<Uuid, Vec<ReleaseInventoryRecord>>> {
        if release_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let links = download_release_link::Entity::find()
            .filter(
                download_release_link::Column::ReleaseId
                    .is_in(release_ids.iter().map(Uuid::to_string).collect::<Vec<_>>()),
            )
            .all(&self.connection)
            .await?;
        let mut inventory = HashMap::new();
        for link in links {
            let Some(release_id) = link.release_id.as_deref() else {
                continue;
            };
            let release_id = Uuid::parse_str(release_id)?;
            let live = link.observed_json.map(serde_json::from_value).transpose()?;
            inventory
                .entry(release_id)
                .or_insert_with(Vec::new)
                .push(ReleaseInventoryRecord {
                    tracker: link.tracker,
                    torrent_id: link.torrent_id,
                    present: link.present,
                    in_library: link.library_added_at.is_some(),
                    live,
                });
        }
        Ok(inventory)
    }

    pub async fn import_states_for_releases(
        &self,
        release_ids: &[Uuid],
    ) -> Result<HashMap<Uuid, Vec<ImportTaskState>>> {
        if release_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let models = import_task::Entity::find()
            .filter(
                import_task::Column::ReleaseId
                    .is_in(release_ids.iter().map(Uuid::to_string).collect::<Vec<_>>()),
            )
            .all(&self.connection)
            .await?;
        let mut states = HashMap::new();
        for model in models {
            let Some(release_id) = model.release_id else {
                continue;
            };
            states
                .entry(Uuid::parse_str(&release_id)?)
                .or_insert_with(Vec::new)
                .push(parse_import_task_state(&model.state)?);
        }
        Ok(states)
    }

    pub async fn list_unlinked_downloads(&self) -> Result<Vec<UnlinkedDownload>> {
        let links = download_release_link::Entity::find()
            .filter(download_release_link::Column::Present.eq(true))
            .filter(download_release_link::Column::ReleaseId.is_null())
            .filter(download_release_link::Column::TorrentName.is_not_null())
            .filter(download_release_link::Column::ObservedJson.is_not_null())
            .all(&self.connection)
            .await?;
        links
            .into_iter()
            .filter_map(|link| {
                let name = link.torrent_name?;
                let observed = link.observed_json?;
                Some((
                    name,
                    link.tracker,
                    link.library_added_at.is_some(),
                    observed,
                ))
            })
            .map(|(torrent_name, tracker, in_library, observed)| {
                Ok(UnlinkedDownload {
                    torrent_name,
                    tracker,
                    in_library,
                    live: serde_json::from_value(observed)?,
                })
            })
            .collect()
    }

    #[cfg(test)]
    pub async fn downloaded_torrent_ids(
        &self,
        tracker: &str,
        torrent_ids: &[i64],
    ) -> Result<Vec<i64>> {
        if torrent_ids.is_empty() {
            return Ok(Vec::new());
        }
        let links = download_release_link::Entity::find()
            .filter(download_release_link::Column::Tracker.eq(tracker.to_ascii_lowercase()))
            .filter(download_release_link::Column::TorrentId.is_in(torrent_ids.iter().copied()))
            .filter(
                Condition::any()
                    .add(download_release_link::Column::Present.eq(true))
                    .add(download_release_link::Column::LibraryAddedAt.is_not_null()),
            )
            .all(&self.connection)
            .await?;
        let mut ids = links
            .into_iter()
            .filter_map(|link| link.torrent_id)
            .collect::<Vec<_>>();
        ids.sort_unstable();
        ids.dedup();
        Ok(ids)
    }

    pub async fn torrent_downloads(
        &self,
        tracker: &str,
        torrent_id: i64,
    ) -> Result<Vec<ReleaseDownload>> {
        let links = download_release_link::Entity::find()
            .filter(download_release_link::Column::Tracker.eq(tracker.to_ascii_lowercase()))
            .filter(download_release_link::Column::TorrentId.eq(torrent_id))
            .filter(download_release_link::Column::Present.eq(true))
            .all(&self.connection)
            .await?;
        release_downloads_from_links(links)
    }

    pub async fn downloads_for_refs(
        &self,
        refs: &[TrumpedDownloadRef],
    ) -> Result<Vec<ReleaseDownload>> {
        if refs.is_empty() {
            return Ok(Vec::new());
        }
        let clients = refs
            .iter()
            .map(|value| value.client.clone())
            .collect::<Vec<_>>();
        let hashes = refs
            .iter()
            .map(|value| value.info_hash.to_ascii_lowercase())
            .collect::<Vec<_>>();
        let wanted = refs
            .iter()
            .map(|value| (value.client.as_str(), value.info_hash.to_ascii_lowercase()))
            .collect::<std::collections::HashSet<_>>();
        let links = download_release_link::Entity::find()
            .filter(download_release_link::Column::Client.is_in(clients))
            .filter(download_release_link::Column::InfoHash.is_in(hashes))
            .all(&self.connection)
            .await?
            .into_iter()
            .filter(|link| {
                wanted.contains(&(link.client.as_str(), link.info_hash.to_ascii_lowercase()))
            })
            .collect();
        release_downloads_from_links(links)
    }

    /// Repair older observations in bounded transactions. Current writes reconcile their
    /// import directly, in the same transaction as the observation.
    pub async fn sync_import_tasks(&self) -> Result<()> {
        let mut after: Option<(String, String)> = None;
        loop {
            let mut query = download_release_link::Entity::find()
                .order_by_asc(download_release_link::Column::Client)
                .order_by_asc(download_release_link::Column::InfoHash)
                .limit(DOWNLOAD_WRITE_BATCH_SIZE as u64);
            if let Some((client, hash)) = &after {
                query = query.filter(
                    Condition::any()
                        .add(download_release_link::Column::Client.gt(client))
                        .add(
                            Condition::all()
                                .add(download_release_link::Column::Client.eq(client))
                                .add(download_release_link::Column::InfoHash.gt(hash)),
                        ),
                );
            }
            let transaction = self.begin_write().await?;
            let links = query.all(&transaction).await?;
            let Some(last) = links.last() else {
                return Ok(());
            };
            after = Some((last.client.clone(), last.info_hash.clone()));
            for link in links {
                self.sync_import_link_on(&transaction, link).await?;
            }
            transaction.commit().await?;
            tokio::task::yield_now().await;
        }
    }

    pub async fn sync_import_link(&self, client: &str, hash: &str) -> Result<()> {
        let transaction = self.begin_write().await?;
        if let Some(link) = download_release_link::Entity::find_by_id((
            client.to_owned(),
            hash.to_ascii_lowercase(),
        ))
        .one(&transaction)
        .await?
        {
            self.sync_import_link_on(&transaction, link).await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    pub async fn sync_client_instances(&self, instances: &HashMap<String, String>) -> Result<()> {
        let transaction = self.begin_write().await?;
        transaction
            .execute_unprepared("DELETE FROM configured_client_instances")
            .await?;
        for (name, instance) in instances {
            transaction
                .execute_raw(Statement::from_sql_and_values(
                    transaction.get_database_backend(),
                    "INSERT INTO configured_client_instances(client, instance) VALUES (?, ?)",
                    [name.as_str().into(), instance.as_str().into()],
                ))
                .await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    async fn ensure_physical_import_target_on<C: ConnectionTrait>(
        &self,
        transaction: &C,
        client: &str,
        hash: &str,
    ) -> Result<()> {
        transaction
            .execute_raw(Statement::from_sql_and_values(
                transaction.get_database_backend(),
                "INSERT INTO physical_import_targets(client, info_hash) VALUES (?, ?)
             ON CONFLICT(client, info_hash) DO NOTHING",
                [client.into(), hash.to_ascii_lowercase().into()],
            ))
            .await?;
        Ok(())
    }

    pub async fn import_client_matches(
        &self,
        id: Uuid,
        client: &str,
        hash: &str,
        source: bool,
        configured: Option<&str>,
    ) -> Result<bool> {
        let sql = if source {
            "SELECT client_instance AS identity FROM import_supersessions
              WHERE import_task_id = ? AND source_client = ? AND source_info_hash = ?"
        } else {
            "SELECT target_instance AS identity FROM import_tasks
              WHERE id = ? AND client = ? AND info_hash = ?"
        };
        let row = self
            .connection
            .query_one_raw(Statement::from_sql_and_values(
                self.connection.get_database_backend(),
                sql,
                [
                    id.to_string().into(),
                    client.into(),
                    hash.to_ascii_lowercase().into(),
                ],
            ))
            .await?;
        let Some(row) = row else { return Ok(false) };
        Ok(row.try_get::<Option<String>>("", "identity")?.as_deref() == configured)
    }

    async fn sync_import_link_on<C: ConnectionTrait>(
        &self,
        transaction: &C,
        link: download_release_link::Model,
    ) -> Result<()> {
        self.ensure_physical_import_target_on(transaction, &link.client, &link.info_hash)
            .await?;
        let existing = import_task::Entity::find()
            .filter(import_task::Column::Client.eq(&link.client))
            .filter(import_task::Column::InfoHash.eq(&link.info_hash))
            .order_by_desc(import_task::Column::DownloadJobId)
            .one(transaction)
            .await?;
        if let Some(task) = &existing {
            if task.state == "dismissed"
                || task.download_job_id.is_some()
                || import_supersession::Entity::find()
                    .filter(
                        Condition::any()
                            .add(import_supersession::Column::ImportTaskId.eq(&task.id))
                            .add(
                                Condition::all()
                                    .add(import_supersession::Column::SourceClient.eq(&link.client))
                                    .add(
                                        import_supersession::Column::SourceInfoHash
                                            .eq(&link.info_hash),
                                    ),
                            ),
                    )
                    .one(transaction)
                    .await?
                    .is_some()
            {
                return Ok(());
            }
        }
        let live = link
            .observed_json
            .clone()
            .map(serde_json::from_value::<LiveDownloadStatus>)
            .transpose()?;
        let (state, reason) = import_state_for_link(&link, live.as_ref());
        let state_name = import_task_state_name(&state);
        let now = Utc::now().to_rfc3339();
        let completed = (state == ImportTaskState::Complete).then(|| {
            link.completed_at
                .clone()
                .or_else(|| existing.as_ref().and_then(|task| task.completed_at.clone()))
                .unwrap_or_else(|| now.clone())
        });
        let name = link.torrent_name.unwrap_or_else(|| link.info_hash.clone());
        if let Some(model) = existing {
            if model.release_id == link.release_id
                && model.tracker == link.tracker
                && model.torrent_id == link.torrent_id
                && model.display_name == name
                && model.state == state_name
                && model.reason == reason
                && model.error_message == link.error_message
                && model.completed_at == completed
            {
                return Ok(());
            }
            let mut active = model.into_active_model();
            active.release_id = Set(link.release_id);
            active.tracker = Set(link.tracker);
            active.torrent_id = Set(link.torrent_id);
            active.display_name = Set(name);
            active.state = Set(state_name.into());
            active.reason = Set(reason);
            active.error_message = Set(link.error_message);
            active.updated_at = Set(now);
            active.completed_at = Set(completed);
            active.update(transaction).await?;
        } else {
            let baseline = state == ImportTaskState::Complete
                && link.release_id.is_some()
                && link.completed_at.is_some();
            import_task::ActiveModel {
                id: Set(Uuid::new_v4().to_string()),
                client: Set(Some(link.client)),
                info_hash: Set(Some(link.info_hash)),
                download_job_id: Set(None),
                release_id: Set(link.release_id),
                tracker: Set(link.tracker),
                torrent_id: Set(link.torrent_id),
                display_name: Set(name),
                state: Set(state_name.into()),
                reason: Set(reason),
                error_message: Set(link.error_message),
                baseline: Set(baseline),
                created_at: Set(link.first_seen_at),
                updated_at: Set(now),
                completed_at: Set(completed),
            }
            .insert(transaction)
            .await?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub async fn create_replacement_import(
        &self,
        request: CreateReplacementImport<'_>,
    ) -> Result<Uuid> {
        let transaction = self.begin_write().await?;
        let id = self
            .create_replacement_import_on(&transaction, request)
            .await?;
        transaction.commit().await?;
        Ok(id)
    }

    async fn create_replacement_import_on(
        &self,
        transaction: &DatabaseTransaction,
        request: CreateReplacementImport<'_>,
    ) -> Result<Uuid> {
        if let Some(key) = request.request_key
            && let Some(row) = transaction
                .query_one_raw(Statement::from_sql_and_values(
                    transaction.get_database_backend(),
                    "SELECT import_id FROM replacement_import_receipts WHERE request_key = ?",
                    [key.into()],
                ))
                .await?
        {
            return Ok(Uuid::parse_str(&row.try_get::<String>("", "import_id")?)?);
        }
        let existing = if let Some(job_id) = request
            .download_job_id
            .filter(|_| request.request_key.is_none())
        {
            import_task::Entity::find()
                .filter(import_task::Column::DownloadJobId.eq(job_id.to_string()))
                .one(transaction)
                .await?
        } else if let (Some(client), Some(info_hash)) =
            (request.target_client, request.target_info_hash)
        {
            import_task::Entity::find()
                .filter(import_task::Column::Client.eq(client))
                .filter(import_task::Column::InfoHash.eq(info_hash.to_ascii_lowercase()))
                .filter(import_task::Column::DownloadJobId.is_null())
                .filter(Expr::cust("NOT EXISTS (SELECT 1 FROM import_supersessions WHERE import_task_id = import_tasks.id)"))
                .one(transaction)
                .await?
        } else {
            None
        };
        let now = Utc::now().to_rfc3339();
        let state = if request.target_complete {
            ImportTaskState::Ready
        } else {
            ImportTaskState::Downloading
        };
        let id = if let Some(model) = existing {
            let id = Uuid::parse_str(&model.id)?;
            let mut active = model.into_active_model();
            active.client = Set(request.target_client.map(str::to_owned));
            active.info_hash = Set(request
                .target_info_hash
                .map(|value| value.to_ascii_lowercase()));
            active.download_job_id = Set(request.download_job_id.map(|value| value.to_string()));
            active.release_id = Set(request.release_id.map(|value| value.to_string()));
            active.tracker = Set(Some(request.tracker.to_ascii_lowercase()));
            active.torrent_id = Set(Some(request.torrent_id));
            active.display_name = Set(request.display_name.into());
            active.state = Set(import_task_state_name(&state).into());
            active.reason = Set(None);
            active.error_message = Set(None);
            active.baseline = Set(false);
            active.updated_at = Set(now.clone());
            active.completed_at = Set(None);
            active.update(transaction).await?;
            id
        } else {
            let id = Uuid::new_v4();
            import_task::ActiveModel {
                id: Set(id.to_string()),
                client: Set(request.target_client.map(str::to_owned)),
                info_hash: Set(request
                    .target_info_hash
                    .map(|value| value.to_ascii_lowercase())),
                download_job_id: Set(request.download_job_id.map(|value| value.to_string())),
                release_id: Set(request.release_id.map(|value| value.to_string())),
                tracker: Set(Some(request.tracker.to_ascii_lowercase())),
                torrent_id: Set(Some(request.torrent_id)),
                display_name: Set(request.display_name.into()),
                state: Set(import_task_state_name(&state).into()),
                reason: Set(None),
                error_message: Set(None),
                baseline: Set(false),
                created_at: Set(now.clone()),
                updated_at: Set(now.clone()),
                completed_at: Set(None),
            }
            .insert(transaction)
            .await?;
            id
        };
        if let (Some(client), Some(hash)) = (request.target_client, request.target_info_hash) {
            self.ensure_physical_import_target_on(transaction, client, hash)
                .await?;
            transaction.execute_raw(Statement::from_sql_and_values(
                transaction.get_database_backend(),
                "UPDATE import_tasks SET target_instance =
                   (SELECT instance FROM configured_client_instances WHERE client = ?) WHERE id = ?",
                [client.into(), id.to_string().into()],
            )).await?;
        }
        if let Some(key) = request.request_key {
            transaction
                .execute_raw(Statement::from_sql_and_values(
                    transaction.get_database_backend(),
                    "INSERT INTO replacement_import_receipts(request_key, import_id) VALUES (?, ?)",
                    [key.into(), id.to_string().into()],
                ))
                .await?;
        }
        for source in request.sources {
            let key = (
                id.to_string(),
                source.client.clone(),
                source.info_hash.to_ascii_lowercase(),
            );
            if import_supersession::Entity::find_by_id(key.clone())
                .one(transaction)
                .await?
                .is_some()
            {
                continue;
            } else {
                import_supersession::ActiveModel {
                    import_task_id: Set(key.0),
                    source_client: Set(key.1),
                    source_info_hash: Set(key.2),
                    tracker: Set(source.tracker.to_ascii_lowercase()),
                    source_name: Set(source.name.clone()),
                    cleanup_mode: Set(request.cleanup_mode.as_str().into()),
                    cleanup_state: Set("pending".into()),
                    reason: Set(None),
                    scan_section: Set(None),
                    scan_root: Set(None),
                    updated_at: Set(now.clone()),
                }
                .insert(transaction)
                .await?;
            }
            transaction
                .execute_raw(Statement::from_sql_and_values(
                    transaction.get_database_backend(),
                    "UPDATE import_supersessions SET client_instance =
                    (SELECT instance FROM configured_client_instances WHERE client = ?)
                 WHERE import_task_id = ? AND source_client = ? AND source_info_hash = ?",
                    [
                        source.client.clone().into(),
                        id.to_string().into(),
                        source.client.clone().into(),
                        source.info_hash.to_ascii_lowercase().into(),
                    ],
                ))
                .await?;
            import_task::Entity::update_many()
                .col_expr(import_task::Column::State, Expr::value("processing"))
                .col_expr(
                    import_task::Column::Reason,
                    Expr::value(Some(format!("Superseded by replacement import {id}"))),
                )
                .col_expr(import_task::Column::UpdatedAt, Expr::value(now.clone()))
                .filter(import_task::Column::Client.eq(&source.client))
                .filter(import_task::Column::InfoHash.eq(source.info_hash.to_ascii_lowercase()))
                .filter(import_task::Column::Id.ne(id.to_string()))
                .filter(Expr::cust("NOT EXISTS (SELECT 1 FROM import_supersessions WHERE import_task_id = import_tasks.id)"))
                .exec(transaction)
                .await?;
        }
        Ok(id)
    }

    pub async fn set_superseded_source_states(
        &self,
        import_id: Uuid,
        state: ImportTaskState,
        reason: &str,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        self.set_superseded_source_states_on(&transaction, import_id, state, reason)
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn set_superseded_source_states_on<C: ConnectionTrait>(
        &self,
        transaction: &C,
        import_id: Uuid,
        state: ImportTaskState,
        reason: &str,
    ) -> Result<()> {
        let sources = import_supersession::Entity::find()
            .filter(import_supersession::Column::ImportTaskId.eq(import_id.to_string()))
            .all(transaction)
            .await?;
        let now = Utc::now().to_rfc3339();
        for source in sources {
            import_task::Entity::update_many()
                .col_expr(
                    import_task::Column::State,
                    Expr::value(import_task_state_name(&state)),
                )
                .col_expr(
                    import_task::Column::Reason,
                    Expr::value(Some(reason.to_owned())),
                )
                .col_expr(import_task::Column::UpdatedAt, Expr::value(now.clone()))
                .col_expr(
                    import_task::Column::CompletedAt,
                    Expr::value(matches!(state, ImportTaskState::Complete).then(|| now.clone())),
                )
                .filter(import_task::Column::Client.eq(source.source_client))
                .filter(import_task::Column::InfoHash.eq(source.source_info_hash))
                .filter(import_task::Column::Id.ne(import_id.to_string()))
                .filter(Expr::cust("NOT EXISTS (SELECT 1 FROM import_supersessions WHERE import_task_id = import_tasks.id)"))
                .exec(transaction)
                .await?;
        }
        Ok(())
    }

    pub async fn bind_import_target(
        &self,
        id: Uuid,
        client: &str,
        info_hash: &str,
    ) -> Result<bool> {
        let transaction = self.begin_write().await?;
        let hash = info_hash.to_ascii_lowercase();
        let Some(model) = import_task::Entity::find_by_id(id.to_string())
            .one(&transaction)
            .await?
        else {
            return Ok(false);
        };
        if model.client.as_deref() == Some(client) && model.info_hash.as_deref() == Some(&hash) {
            return Ok(true);
        }
        self.ensure_physical_import_target_on(&transaction, client, &hash)
            .await?;
        if let Some(observed) = import_task::Entity::find()
            .filter(import_task::Column::Client.eq(client))
            .filter(import_task::Column::InfoHash.eq(&hash))
            .filter(import_task::Column::DownloadJobId.is_null())
            .filter(Expr::cust("NOT EXISTS (SELECT 1 FROM import_supersessions WHERE import_task_id = import_tasks.id)"))
            .one(&transaction)
            .await?
        {
            transaction.execute_raw(Statement::from_sql_and_values(
                transaction.get_database_backend(),
                "INSERT INTO import_observation_aliases(observation_id, import_id) VALUES (?, ?)
                 ON CONFLICT(observation_id) DO NOTHING",
                [observed.id.clone().into(), id.to_string().into()],
            )).await?;
            let mut historical = observed.into_active_model();
            historical.client = Set(None);
            historical.info_hash = Set(None);
            historical.state = Set("dismissed".into());
            historical.reason = Set(Some(format!(
                "Observation adopted by replacement import {id}"
            )));
            historical.update(&transaction).await?;
        }
        let expected_job = model.download_job_id.clone();
        let mut active = model.into_active_model();
        active.client = Set(Some(client.into()));
        active.info_hash = Set(Some(hash));
        active.updated_at = Set(Utc::now().to_rfc3339());
        active.update(&transaction).await?;
        transaction
            .execute_raw(Statement::from_sql_and_values(
                transaction.get_database_backend(),
                "UPDATE import_tasks SET target_instance =
                (SELECT client_instance FROM download_destinations WHERE job_id = ?) WHERE id = ?",
                [expected_job.into(), id.to_string().into()],
            ))
            .await?;
        transaction.commit().await?;
        Ok(true)
    }

    pub async fn set_import_state(
        &self,
        id: Uuid,
        state: ImportTaskState,
        reason: Option<&str>,
        error: Option<&str>,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        self.set_import_state_on(&transaction, id, state, reason, error)
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn set_import_state_on<C: ConnectionTrait>(
        &self,
        transaction: &C,
        id: Uuid,
        state: ImportTaskState,
        reason: Option<&str>,
        error: Option<&str>,
    ) -> Result<()> {
        if let Some(model) = import_task::Entity::find_by_id(id.to_string())
            .one(transaction)
            .await?
        {
            let mut active = model.into_active_model();
            active.state = Set(import_task_state_name(&state).into());
            active.reason = Set(reason.map(str::to_owned));
            active.error_message = Set(error.map(str::to_owned));
            active.updated_at = Set(Utc::now().to_rfc3339());
            active.completed_at =
                Set(matches!(state, ImportTaskState::Complete).then(|| Utc::now().to_rfc3339()));
            active.update(transaction).await?;
        }
        Ok(())
    }

    pub async fn set_supersession_state(
        &self,
        import_id: Uuid,
        client: &str,
        info_hash: &str,
        state: &str,
        reason: Option<&str>,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        if let Some(model) = import_supersession::Entity::find_by_id((
            import_id.to_string(),
            client.to_owned(),
            info_hash.to_ascii_lowercase(),
        ))
        .one(&transaction)
        .await?
        {
            let mut active = model.into_active_model();
            active.cleanup_state = Set(state.into());
            active.reason = Set(reason.map(str::to_owned));
            active.updated_at = Set(Utc::now().to_rfc3339());
            active.update(&transaction).await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    pub async fn record_cleanup_intent(
        &self,
        id: Uuid,
        client: &str,
        hash: &str,
        target: &PlexScanTarget,
    ) -> Result<bool> {
        let transaction = self.begin_write().await?;
        let hash = hash.to_ascii_lowercase();
        if import_supersession::Entity::find()
            .filter(import_supersession::Column::SourceClient.eq(client))
            .filter(import_supersession::Column::SourceInfoHash.eq(&hash))
            .filter(import_supersession::Column::ImportTaskId.ne(id.to_string()))
            .filter(import_supersession::Column::CleanupState.eq("removing"))
            .one(&transaction)
            .await?
            .is_some()
        {
            return Ok(false);
        }
        let row =
            import_supersession::Entity::find_by_id((id.to_string(), client.to_owned(), hash))
                .one(&transaction)
                .await?
                .context("cleanup obligation disappeared")?;
        let mut active = row.into_active_model();
        active.cleanup_state = Set("removing".into());
        active.scan_section = Set(Some(i64::from(target.section_id)));
        active.scan_root = Set(Some(target.root.clone()));
        active.updated_at = Set(Utc::now().to_rfc3339());
        active.update(&transaction).await?;
        transaction.commit().await?;
        Ok(true)
    }

    pub async fn settle_cleanup_removal(
        &self,
        id: Uuid,
        client: &str,
        hash: &str,
        reason: &str,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        let hash = hash.to_ascii_lowercase();
        let row = import_supersession::Entity::find_by_id((
            id.to_string(),
            client.to_owned(),
            hash.clone(),
        ))
        .one(&transaction)
        .await?
        .context("cleanup obligation disappeared")?;
        if row.cleanup_state == "removed" {
            return Ok(());
        }
        if let (Some(section), Some(root)) = (row.scan_section, &row.scan_root) {
            self.enqueue_background_job_on(
                &transaction,
                EnqueueBackgroundJob {
                    deduplication_key: &format!("cleanup-plex:{id}:{client}:{hash}"),
                    kind: crate::background::NOTIFY_PLEX,
                    payload: serde_json::json!({ "sectionId": section, "root": root }),
                    provider_id: Some("plex".into()),
                    lane: "event",
                    priority: 30,
                    max_attempts: 10,
                    next_run_at: None,
                    parent_id: None,
                    recurring_interval_seconds: None,
                },
            )
            .await?;
        }
        let mut active = row.into_active_model();
        active.cleanup_state = Set("removed".into());
        active.reason = Set(Some(reason.into()));
        active.updated_at = Set(Utc::now().to_rfc3339());
        active.update(&transaction).await?;
        transaction.commit().await?;
        Ok(())
    }

    pub async fn cleanup_scan_status(&self, id: Uuid) -> Result<CleanupScanStatus> {
        let sources = import_supersession::Entity::find()
            .filter(import_supersession::Column::ImportTaskId.eq(id.to_string()))
            .filter(import_supersession::Column::CleanupState.eq("removed"))
            .filter(import_supersession::Column::ScanRoot.is_not_null())
            .all(&self.connection)
            .await?;
        let mut status = CleanupScanStatus::Complete;
        for source in sources {
            let key = format!(
                "cleanup-plex:{id}:{}:{}",
                source.source_client, source.source_info_hash
            );
            let job = background_job::Entity::find()
                .filter(background_job::Column::DeduplicationKey.eq(key))
                .one(&self.connection)
                .await?;
            match job.as_ref().map(|job| job.state.as_str()) {
                Some("completed") => {}
                Some("failed" | "cancelled") => return Ok(CleanupScanStatus::Failed),
                Some(_) => status = CleanupScanStatus::Pending,
                None => return Ok(CleanupScanStatus::Failed),
            }
        }
        Ok(status)
    }

    pub async fn finish_import_and_sources(
        &self,
        id: Uuid,
        state: ImportTaskState,
        reason: &str,
        source_state: ImportTaskState,
        source_reason: &str,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        self.set_import_state_on(&transaction, id, state, Some(reason), None)
            .await?;
        self.set_superseded_source_states_on(&transaction, id, source_state, source_reason)
            .await?;
        self.append_resource_change_event_on(
            &transaction,
            "activity,operations",
            "imports,background-jobs",
            "import_transition",
            None,
        )
        .await?;
        transaction.commit().await?;
        Ok(())
    }

    pub async fn import_task_models(
        &self,
        id: Uuid,
    ) -> Result<Option<(import_task::Model, Vec<import_supersession::Model>)>> {
        let Some(task) = import_task::Entity::find_by_id(id.to_string())
            .one(&self.connection)
            .await?
        else {
            return Ok(None);
        };
        let sources = import_supersession::Entity::find()
            .filter(import_supersession::Column::ImportTaskId.eq(id.to_string()))
            .all(&self.connection)
            .await?;
        Ok(Some((task, sources)))
    }

    pub async fn list_imports(&self, limit: u64, offset: u64) -> Result<ImportsPage> {
        let total = import_task::Entity::find().count(&self.connection).await? as i64;
        let models = import_task::Entity::find()
            .order_by_desc(import_task::Column::UpdatedAt)
            .limit(limit.min(500))
            .offset(offset)
            .all(&self.connection)
            .await?;
        let ids = models
            .iter()
            .map(|task| task.id.clone())
            .collect::<Vec<_>>();
        let supersessions = if ids.is_empty() {
            Vec::new()
        } else {
            import_supersession::Entity::find()
                .filter(import_supersession::Column::ImportTaskId.is_in(ids.clone()))
                .all(&self.connection)
                .await?
        };
        let mut supersessions_by_task = HashMap::<String, Vec<_>>::new();
        for value in supersessions {
            supersessions_by_task
                .entry(value.import_task_id.clone())
                .or_default()
                .push(value);
        }
        let mut observed_clients = Vec::new();
        let mut observed_hashes = Vec::new();
        for task in &models {
            if let (Some(client), Some(info_hash)) = (&task.client, &task.info_hash) {
                observed_clients.push(client.clone());
                observed_hashes.push(info_hash.clone());
            }
        }
        for sources in supersessions_by_task.values() {
            for source in sources {
                observed_clients.push(source.source_client.clone());
                observed_hashes.push(source.source_info_hash.clone());
            }
        }
        observed_clients.sort();
        observed_clients.dedup();
        observed_hashes.sort();
        observed_hashes.dedup();
        let mut observed_by_ref = if observed_clients.is_empty() || observed_hashes.is_empty() {
            HashMap::new()
        } else {
            download_release_link::Entity::find()
                .filter(download_release_link::Column::Client.is_in(observed_clients))
                .filter(download_release_link::Column::InfoHash.is_in(observed_hashes))
                .filter(download_release_link::Column::ObservedJson.is_not_null())
                .all(&self.connection)
                .await?
                .into_iter()
                .filter_map(|link| {
                    let live = serde_json::from_value(link.observed_json?).ok()?;
                    Some(((link.client, link.info_hash), live))
                })
                .collect::<HashMap<_, LiveDownloadStatus>>()
        };
        let release_ids = models
            .iter()
            .filter_map(|task| task.release_id.as_deref())
            .filter_map(|value| Uuid::parse_str(value).ok())
            .collect::<Vec<_>>();
        let release_details = self.get_release_details(&release_ids).await?;
        let mut items = Vec::with_capacity(models.len());
        for task in models {
            let download = task.client.as_ref().zip(task.info_hash.as_ref()).and_then(
                |(client, info_hash)| {
                    observed_by_ref
                        .get(&(client.clone(), info_hash.clone()))
                        .cloned()
                },
            );
            let mut task_supersessions = Vec::new();
            for source in supersessions_by_task.remove(&task.id).unwrap_or_default() {
                let source_download = observed_by_ref.remove(&(
                    source.source_client.clone(),
                    source.source_info_hash.clone(),
                ));
                task_supersessions.push(ImportSupersession {
                    source_client: source.source_client,
                    source_info_hash: source.source_info_hash,
                    tracker: source.tracker,
                    source_name: source.source_name,
                    cleanup_mode: parse_cleanup_mode(&source.cleanup_mode)?,
                    cleanup_state: source.cleanup_state,
                    reason: source.reason,
                    download: source_download,
                });
            }
            let release = task
                .release_id
                .as_deref()
                .and_then(|value| Uuid::parse_str(value).ok())
                .and_then(|id| release_details.get(&id))
                .map(|detail| detail.release.clone());
            items.push(ImportTask {
                id: Uuid::parse_str(&task.id)?,
                state: parse_import_task_state(&task.state)?,
                display_name: task.display_name,
                client: task.client,
                info_hash: task.info_hash,
                download_job_id: task
                    .download_job_id
                    .as_deref()
                    .map(Uuid::parse_str)
                    .transpose()?,
                tracker: task.tracker,
                torrent_id: task.torrent_id,
                release,
                reason: task.reason,
                error: task.error_message,
                baseline: task.baseline,
                download,
                supersessions: task_supersessions,
                created_at: parse_timestamp(&task.created_at)?,
                updated_at: parse_timestamp(&task.updated_at)?,
                completed_at: task
                    .completed_at
                    .as_deref()
                    .map(parse_timestamp)
                    .transpose()?,
            });
        }
        let review = import_task::Entity::find()
            .filter(import_task::Column::State.is_in(["needs_review", "blocked", "failed"]))
            .count(&self.connection)
            .await? as i64;
        let complete = import_task::Entity::find()
            .filter(import_task::Column::State.is_in(["complete", "dismissed"]))
            .count(&self.connection)
            .await? as i64;
        Ok(ImportsPage {
            items,
            total,
            counts: ImportTaskCounts {
                active: total.saturating_sub(review).saturating_sub(complete),
                review,
                complete,
            },
        })
    }

    pub async fn enqueue_track_index(&self, tracker: &str, group_id: i64) -> Result<()> {
        self.enqueue_track_index_with_priority(tracker, group_id, 10)
            .await
    }

    pub async fn enqueue_track_index_with_priority(
        &self,
        tracker: &str,
        group_id: i64,
        priority: i64,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        self.ensure_track_index_on(&transaction, tracker, group_id, priority)
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn ensure_track_index_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        tracker: &str,
        group_id: i64,
        priority: i64,
    ) -> Result<()> {
        let now = Utc::now();
        let mut should_enqueue = false;
        let mut refresh_completed = false;
        if let Some(model) = release_track_index::Entity::find_by_id((tracker.to_owned(), group_id))
            .one(connection)
            .await?
        {
            let current_priority = model.priority;
            let current_state = model.state.clone();
            let expired = model
                .expires_at
                .as_deref()
                .map(parse_timestamp)
                .transpose()?
                .is_some_and(|expires_at| expires_at <= now);
            let mut active = model.into_active_model();
            active.priority = Set(current_priority.max(priority));
            if expired {
                active.state = Set("pending".into());
                active.next_retry_at = Set(None);
                active.updated_at = Set(now.to_rfc3339());
                should_enqueue = true;
                refresh_completed = current_state == "indexed";
            }
            should_enqueue |= current_state != "indexed";
            active.update(connection).await?;
        } else {
            should_enqueue = true;
            release_track_index::ActiveModel {
                tracker: Set(tracker.into()),
                group_id: Set(group_id),
                state: Set("pending".into()),
                index_json: Set(None),
                attempts: Set(0),
                next_retry_at: Set(None),
                error_message: Set(None),
                fetched_at: Set(None),
                expires_at: Set(None),
                updated_at: Set(now.to_rfc3339()),
                priority: Set(priority),
            }
            .insert(connection)
            .await?;
        }
        if should_enqueue {
            let key = format!("track-index:{}:{group_id}:v2", tracker.to_ascii_lowercase());
            if refresh_completed {
                self.reactivate_completed_background_job_on(connection, &key)
                    .await?;
            }
            self.enqueue_background_job_on(
                connection,
                EnqueueBackgroundJob {
                    deduplication_key: &key,
                    kind: "index_tracklist",
                    payload: serde_json::json!({ "tracker": tracker, "groupId": group_id }),
                    provider_id: Some(format!("tracker:{tracker}")),
                    lane: "sync",
                    priority,
                    max_attempts: 12,
                    next_run_at: None,
                    parent_id: None,
                    recurring_interval_seconds: None,
                },
            )
            .await?;
        }
        Ok(())
    }

    pub async fn ensure_single_coverage(&self, tracker: &str, group_id: i64) -> Result<()> {
        let transaction = self.begin_write().await?;
        self.ensure_single_coverage_on(&transaction, tracker, group_id)
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn ensure_single_coverage_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        tracker: &str,
        group_id: i64,
    ) -> Result<()> {
        let existing = single_album_coverage::Entity::find_by_id((tracker.to_owned(), group_id))
            .one(connection)
            .await?;
        let should_enqueue = existing.as_ref().is_none_or(|model| model.state != "ready");
        if existing.is_none() {
            single_album_coverage::ActiveModel {
                tracker: Set(tracker.into()),
                single_group_id: Set(group_id),
                state: Set("pending".into()),
                coverage_json: Set(None),
                updated_at: Set(Utc::now().to_rfc3339()),
            }
            .insert(connection)
            .await?;
        }
        if should_enqueue {
            let key = format!(
                "single-coverage:{}:{group_id}:v2",
                tracker.to_ascii_lowercase()
            );
            self.enqueue_background_job_on(
                connection,
                EnqueueBackgroundJob {
                    deduplication_key: &key,
                    kind: "compute_single_coverage",
                    payload: serde_json::json!({ "tracker": tracker, "groupId": group_id }),
                    provider_id: None,
                    lane: "sync",
                    priority: 5,
                    max_attempts: 20,
                    next_run_at: None,
                    parent_id: None,
                    recurring_interval_seconds: None,
                },
            )
            .await?;
        }
        Ok(())
    }

    pub async fn seed_single_deduplications(&self, singles: &[(String, i64)]) -> Result<()> {
        if singles.is_empty() {
            return Ok(());
        }
        let mut singles = singles.to_vec();
        singles.sort_unstable();
        singles.dedup();
        let transaction = self.begin_write().await?;
        for (tracker, group_id) in singles {
            self.ensure_track_index_on(&transaction, &tracker, group_id, 10)
                .await?;
            self.ensure_single_coverage_on(&transaction, &tracker, group_id)
                .await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub async fn ensure_artist_catalog_refreshes(&self, artists: &[(String, i64)]) -> Result<()> {
        if artists.is_empty() {
            return Ok(());
        }
        let mut artists = artists.to_vec();
        artists.sort_unstable();
        artists.dedup();
        let keys = artists
            .iter()
            .map(|(tracker, artist_id)| {
                format!(
                    "refresh-artist-catalog:{}:{artist_id}:v1",
                    tracker.to_ascii_lowercase()
                )
            })
            .collect::<Vec<_>>();
        let transaction = self.begin_write().await?;
        let existing = background_job::Entity::find()
            .select_only()
            .column(background_job::Column::DeduplicationKey)
            .filter(background_job::Column::DeduplicationKey.is_in(keys))
            .into_tuple::<String>()
            .all(&transaction)
            .await?
            .into_iter()
            .collect::<std::collections::HashSet<_>>();
        for (tracker, artist_id) in artists {
            let key = format!(
                "refresh-artist-catalog:{}:{artist_id}:v1",
                tracker.to_ascii_lowercase()
            );
            if existing.contains(&key) {
                continue;
            }
            self.enqueue_background_job_on(
                &transaction,
                EnqueueBackgroundJob {
                    deduplication_key: &key,
                    kind: "refresh_artist_catalog",
                    payload: serde_json::json!({
                        "tracker": tracker,
                        "artistId": artist_id,
                        "interactive": false,
                    }),
                    provider_id: Some(format!("tracker:{tracker}")),
                    lane: "sync",
                    priority: 5,
                    max_attempts: 8,
                    next_run_at: None,
                    parent_id: None,
                    recurring_interval_seconds: None,
                },
            )
            .await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    pub async fn due_track_indexes(&self, limit: i64) -> Result<Vec<TrackIndexJob>> {
        let now = Utc::now().to_rfc3339();
        let models = release_track_index::Entity::find()
            .filter(release_track_index::Column::State.eq("pending"))
            .filter(
                Condition::any()
                    .add(release_track_index::Column::NextRetryAt.is_null())
                    .add(release_track_index::Column::NextRetryAt.lte(now)),
            )
            .order_by_desc(release_track_index::Column::Priority)
            .order_by_asc(release_track_index::Column::UpdatedAt)
            .limit(limit.max(0) as u64)
            .all(&self.connection)
            .await?;
        Ok(models
            .into_iter()
            .map(|model| TrackIndexJob {
                tracker: model.tracker,
                group_id: model.group_id,
            })
            .collect())
    }

    pub async fn set_track_index_resolving(&self, tracker: &str, group_id: i64) -> Result<()> {
        if let Some(model) = release_track_index::Entity::find_by_id((tracker.to_owned(), group_id))
            .one(&self.connection)
            .await?
        {
            let mut active = model.into_active_model();
            active.state = Set("resolving".into());
            active.updated_at = Set(Utc::now().to_rfc3339());
            active.update(&self.connection).await?;
        }
        Ok(())
    }

    pub async fn put_track_index(&self, index: &ReleaseTrackIndex) -> Result<()> {
        self.put_track_index_with_parent(index, None).await
    }

    pub async fn put_track_index_with_parent(
        &self,
        index: &ReleaseTrackIndex,
        parent_id: Option<Uuid>,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        let index_json = serde_json::to_value(index)?;
        let mut changed = false;
        if let Some(model) =
            release_track_index::Entity::find_by_id((index.tracker.clone(), index.group_id))
                .one(&transaction)
                .await?
        {
            changed = model.index_json.as_ref() != Some(&index_json);
            let now = Utc::now();
            let mut active = model.into_active_model();
            active.state = Set("indexed".into());
            active.index_json = Set(Some(index_json));
            active.attempts = Set(0);
            active.next_retry_at = Set(None);
            active.error_message = Set(None);
            active.fetched_at = Set(Some(now.to_rfc3339()));
            active.expires_at = Set(Some((now + chrono::Duration::hours(24)).to_rfc3339()));
            active.updated_at = Set(now.to_rfc3339());
            active.update(&transaction).await?;
        }
        transaction.commit().await?;
        let mut coverage_groups = vec![index.group_id];
        if changed {
            let affected = self
                .affected_single_groups_on(&self.connection, &index.tracker, index.group_id)
                .await?;
            for group_id in &affected {
                self.invalidate_single_coverage(&index.tracker, *group_id, parent_id)
                    .await?;
            }
            coverage_groups.extend(affected);
        }
        coverage_groups.sort_unstable();
        coverage_groups.dedup();
        self.resume_waiting_single_coverages(&index.tracker, &coverage_groups)
            .await?;
        Ok(())
    }

    async fn invalidate_single_coverage(
        &self,
        tracker: &str,
        group_id: i64,
        parent_id: Option<Uuid>,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        let now = Utc::now().to_rfc3339();
        if let Some(model) =
            single_album_coverage::Entity::find_by_id((tracker.to_owned(), group_id))
                .one(&transaction)
                .await?
        {
            let mut active = model.into_active_model();
            active.state = Set("pending".into());
            active.updated_at = Set(now.clone());
            active.update(&transaction).await?;
        } else {
            single_album_coverage::ActiveModel {
                tracker: Set(tracker.into()),
                single_group_id: Set(group_id),
                state: Set("pending".into()),
                coverage_json: Set(None),
                updated_at: Set(now),
            }
            .insert(&transaction)
            .await?;
        }
        let key = format!(
            "single-coverage:{}:{group_id}:v2",
            tracker.to_ascii_lowercase()
        );
        self.reactivate_completed_background_job_on(&transaction, &key)
            .await?;
        self.enqueue_background_job_on(
            &transaction,
            EnqueueBackgroundJob {
                deduplication_key: &key,
                kind: "compute_single_coverage",
                payload: serde_json::json!({ "tracker": tracker, "groupId": group_id }),
                provider_id: None,
                lane: "sync",
                priority: 5,
                max_attempts: 20,
                next_run_at: None,
                parent_id,
                recurring_interval_seconds: None,
            },
        )
        .await?;
        transaction.commit().await?;
        Ok(())
    }

    pub async fn fail_track_index(
        &self,
        tracker: &str,
        group_id: i64,
        message: &str,
    ) -> Result<()> {
        if let Some(model) = release_track_index::Entity::find_by_id((tracker.to_owned(), group_id))
            .one(&self.connection)
            .await?
        {
            let attempts = model.attempts;
            let delay = chrono::Duration::seconds((30_i64 * (1_i64 << attempts.min(7))).min(3600));
            let mut active = model.into_active_model();
            active.state = Set("failed".into());
            active.attempts = Set(attempts + 1);
            active.next_retry_at = Set(Some((Utc::now() + delay).to_rfc3339()));
            active.error_message = Set(Some(message.chars().take(500).collect()));
            active.updated_at = Set(Utc::now().to_rfc3339());
            active.update(&self.connection).await?;
        }
        Ok(())
    }

    pub async fn recover_track_indexes(&self) -> Result<()> {
        let models = release_track_index::Entity::find()
            .filter(release_track_index::Column::State.eq("resolving"))
            .all(&self.connection)
            .await?;
        for model in models {
            let mut active = model.into_active_model();
            active.state = Set("pending".into());
            active.next_retry_at = Set(None);
            active.updated_at = Set(Utc::now().to_rfc3339());
            active.update(&self.connection).await?;
        }
        Ok(())
    }

    pub async fn replace_catalog_memberships(
        &self,
        tracker: &str,
        catalog: &ArtistCatalogPage,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        let mut old_groups = std::collections::HashMap::new();
        let mut old_singles = std::collections::HashSet::new();
        for model in dedupe_catalog_membership::Entity::find()
            .filter(dedupe_catalog_membership::Column::Tracker.eq(tracker))
            .filter(dedupe_catalog_membership::Column::ArtistId.eq(catalog.artist.artist_id))
            .all(&transaction)
            .await?
        {
            old_groups.insert(model.group_id, model.group_json.clone());
            let group: crate::model::ArtistCatalogRelease =
                serde_json::from_value(model.group_json)?;
            if group
                .release
                .release_type
                .as_deref()
                .is_some_and(|kind| kind.eq_ignore_ascii_case("single"))
            {
                old_singles.insert(group.release.group_id);
            }
        }
        dedupe_catalog_membership::Entity::delete_many()
            .filter(dedupe_catalog_membership::Column::Tracker.eq(tracker))
            .filter(dedupe_catalog_membership::Column::ArtistId.eq(catalog.artist.artist_id))
            .exec(&transaction)
            .await?;
        let now = Utc::now().to_rfc3339();
        let mut seen_groups = std::collections::HashSet::new();
        let mut new_groups = std::collections::HashMap::new();
        let mut new_singles = std::collections::HashSet::new();
        for group in &catalog.groups {
            if !seen_groups.insert(group.release.group_id) {
                continue;
            }
            let group_json = serde_json::to_value(group)?;
            new_groups.insert(group.release.group_id, group_json.clone());
            dedupe_catalog_membership::ActiveModel {
                tracker: Set(tracker.into()),
                artist_id: Set(catalog.artist.artist_id),
                group_id: Set(group.release.group_id),
                group_json: Set(group_json),
                updated_at: Set(now.clone()),
            }
            .insert(&transaction)
            .await?;
            let release_type = group.release.release_type.as_deref();
            let is_album = release_type.is_some_and(|kind| kind.eq_ignore_ascii_case("album"));
            let is_single = release_type.is_some_and(|kind| kind.eq_ignore_ascii_case("single"));
            if group
                .roles
                .contains(&crate::model::ArtistCatalogRole::Primary)
                && group.listed_on_tracker
                && !group.variants.is_empty()
                && (is_album || is_single)
            {
                self.ensure_track_index_on(
                    &transaction,
                    tracker,
                    group.release.group_id,
                    if is_album { 20 } else { 0 },
                )
                .await?;
            }
            if is_single {
                new_singles.insert(group.release.group_id);
            }
        }
        let mut dirty_singles = std::collections::HashSet::new();
        if old_groups != new_groups {
            dirty_singles.extend(old_singles);
            dirty_singles.extend(new_singles);
        }
        let dirty_singles = dirty_singles.into_iter().collect::<Vec<_>>();
        for group_id in &dirty_singles {
            if single_album_coverage::Entity::find_by_id((tracker.to_owned(), *group_id))
                .one(&transaction)
                .await?
                .is_none()
            {
                single_album_coverage::ActiveModel {
                    tracker: Set(tracker.into()),
                    single_group_id: Set(*group_id),
                    state: Set("pending".into()),
                    coverage_json: Set(None),
                    updated_at: Set(now.clone()),
                }
                .insert(&transaction)
                .await?;
            } else if let Some(model) =
                single_album_coverage::Entity::find_by_id((tracker.to_owned(), *group_id))
                    .one(&transaction)
                    .await?
            {
                let mut active = model.into_active_model();
                active.state = Set("pending".into());
                active.updated_at = Set(now.clone());
                active.update(&transaction).await?;
            }
            let key = format!(
                "single-coverage:{}:{group_id}:v2",
                tracker.to_ascii_lowercase()
            );
            self.reactivate_completed_background_job_on(&transaction, &key)
                .await?;
            self.enqueue_background_job_on(
                &transaction,
                EnqueueBackgroundJob {
                    deduplication_key: &key,
                    kind: "compute_single_coverage",
                    payload: serde_json::json!({ "tracker": tracker, "groupId": *group_id }),
                    provider_id: None,
                    lane: "sync",
                    priority: 5,
                    max_attempts: 20,
                    next_run_at: None,
                    parent_id: None,
                    recurring_interval_seconds: None,
                },
            )
            .await?;
        }
        transaction.commit().await?;
        self.resume_waiting_single_coverages(tracker, &dirty_singles)
            .await?;
        Ok(())
    }

    pub async fn catalog_memberships_for_single(
        &self,
        tracker: &str,
        single_group_id: i64,
    ) -> Result<Vec<CatalogMembership>> {
        let tracker = tracker.to_ascii_lowercase();
        let target_memberships = dedupe_catalog_membership::Entity::find()
            .filter(dedupe_catalog_membership::Column::Tracker.eq(&tracker))
            .filter(dedupe_catalog_membership::Column::GroupId.eq(single_group_id))
            .all(&self.connection)
            .await?;
        let mut primary_artist_ids = std::collections::HashSet::new();
        for model in target_memberships {
            let group: crate::model::ArtistCatalogRelease =
                serde_json::from_value(model.group_json)?;
            if group.roles.contains(&ArtistCatalogRole::Primary) {
                primary_artist_ids.insert(model.artist_id);
            }
        }
        if primary_artist_ids.is_empty() {
            return Ok(Vec::new());
        }
        dedupe_catalog_membership::Entity::find()
            .filter(dedupe_catalog_membership::Column::Tracker.eq(tracker))
            .filter(dedupe_catalog_membership::Column::ArtistId.is_in(primary_artist_ids))
            .all(&self.connection)
            .await?
            .into_iter()
            .map(|model| {
                Ok(CatalogMembership {
                    artist_id: model.artist_id,
                    group: serde_json::from_value(model.group_json)?,
                })
            })
            .collect()
    }

    async fn affected_single_groups_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        tracker: &str,
        changed_group_id: i64,
    ) -> Result<Vec<i64>> {
        let artist_ids = dedupe_catalog_membership::Entity::find()
            .filter(dedupe_catalog_membership::Column::Tracker.eq(tracker))
            .filter(dedupe_catalog_membership::Column::GroupId.eq(changed_group_id))
            .all(connection)
            .await?
            .into_iter()
            .map(|model| model.artist_id)
            .collect::<std::collections::HashSet<_>>();
        if artist_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut singles = std::collections::HashSet::new();
        for model in dedupe_catalog_membership::Entity::find()
            .filter(dedupe_catalog_membership::Column::Tracker.eq(tracker))
            .filter(dedupe_catalog_membership::Column::ArtistId.is_in(artist_ids))
            .all(connection)
            .await?
        {
            let group: crate::model::ArtistCatalogRelease =
                serde_json::from_value(model.group_json)?;
            if group
                .release
                .release_type
                .as_deref()
                .is_some_and(|kind| kind.eq_ignore_ascii_case("single"))
            {
                singles.insert(group.release.group_id);
            }
        }
        Ok(singles.into_iter().collect())
    }

    pub async fn track_indexes_for_groups(
        &self,
        tracker: &str,
        group_ids: &[i64],
    ) -> Result<Vec<StoredTrackIndex>> {
        if group_ids.is_empty() {
            return Ok(Vec::new());
        }
        release_track_index::Entity::find()
            .filter(release_track_index::Column::Tracker.eq(tracker.to_ascii_lowercase()))
            .filter(release_track_index::Column::GroupId.is_in(group_ids.iter().copied()))
            .all(&self.connection)
            .await?
            .into_iter()
            .map(|model| {
                Ok(StoredTrackIndex {
                    group_id: model.group_id,
                    state: model.state,
                    index: model.index_json.map(serde_json::from_value).transpose()?,
                })
            })
            .collect()
    }

    pub async fn track_index_progress(&self) -> Result<TrackIndexProgress> {
        let count = |state: &'static str| {
            release_track_index::Entity::find()
                .filter(release_track_index::Column::State.eq(state))
                .count(&self.connection)
        };
        let (indexed, pending, resolving, failed) = tokio::try_join!(
            count("indexed"),
            count("pending"),
            count("resolving"),
            count("failed"),
        )?;
        Ok(TrackIndexProgress {
            indexed: indexed as usize,
            pending: pending as usize,
            resolving: resolving as usize,
            failed: failed as usize,
        })
    }

    pub async fn pending_single_coverages(&self) -> Result<Vec<(String, i64)>> {
        Ok(single_album_coverage::Entity::find()
            .filter(single_album_coverage::Column::State.is_in(["pending", "failed"]))
            .all(&self.connection)
            .await?
            .into_iter()
            .map(|model| (model.tracker, model.single_group_id))
            .collect())
    }

    pub async fn put_single_coverage(
        &self,
        tracker: &str,
        group_id: i64,
        state: &str,
        coverage: Option<&RawSingleCoverage>,
    ) -> Result<()> {
        let coverage_json = coverage.map(serde_json::to_value).transpose()?;
        if let Some(model) =
            single_album_coverage::Entity::find_by_id((tracker.to_owned(), group_id))
                .one(&self.connection)
                .await?
        {
            let mut active = model.into_active_model();
            active.state = Set(state.into());
            active.coverage_json = Set(coverage_json);
            active.updated_at = Set(Utc::now().to_rfc3339());
            active.update(&self.connection).await?;
        } else {
            single_album_coverage::ActiveModel {
                tracker: Set(tracker.into()),
                single_group_id: Set(group_id),
                state: Set(state.into()),
                coverage_json: Set(coverage_json),
                updated_at: Set(Utc::now().to_rfc3339()),
            }
            .insert(&self.connection)
            .await?;
        }
        Ok(())
    }

    pub async fn get_single_coverage(
        &self,
        tracker: &str,
        group_id: i64,
    ) -> Result<Option<StoredCoverage>> {
        single_album_coverage::Entity::find_by_id((tracker.to_owned(), group_id))
            .one(&self.connection)
            .await?
            .map(|model| {
                Ok(StoredCoverage {
                    state: model.state,
                    coverage: model
                        .coverage_json
                        .map(serde_json::from_value)
                        .transpose()?,
                })
            })
            .transpose()
    }

    pub async fn get_single_coverages(
        &self,
        releases: &[(String, i64)],
    ) -> Result<HashMap<(String, i64), StoredCoverage>> {
        let mut coverages = HashMap::new();
        for chunk in releases.chunks(300) {
            if chunk.is_empty() {
                continue;
            }
            let condition = chunk
                .iter()
                .fold(Condition::any(), |condition, (tracker, id)| {
                    condition.add(
                        Condition::all()
                            .add(single_album_coverage::Column::Tracker.eq(tracker.clone()))
                            .add(single_album_coverage::Column::SingleGroupId.eq(*id)),
                    )
                });
            for model in single_album_coverage::Entity::find()
                .filter(condition)
                .all(&self.connection)
                .await?
            {
                coverages.insert(
                    (model.tracker, model.single_group_id),
                    StoredCoverage {
                        state: model.state,
                        coverage: model
                            .coverage_json
                            .map(serde_json::from_value)
                            .transpose()?,
                    },
                );
            }
        }
        Ok(coverages)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn put_snapshot<T: Serialize>(
        &self,
        tracker: &str,
        kind: &str,
        key: &str,
        value: &T,
        raw: &Value,
        fetched_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<()> {
        let existing = tracker_snapshot::Entity::find()
            .filter(tracker_snapshot::Column::Tracker.eq(tracker))
            .filter(tracker_snapshot::Column::ResourceKind.eq(kind))
            .filter(tracker_snapshot::Column::ResourceKey.eq(key))
            .one(&self.connection)
            .await?;
        if let Some(model) = existing {
            let mut active = model.into_active_model();
            active.normalized_json = Set(serde_json::to_value(value)?);
            active.sanitized_raw_json = Set(raw.clone());
            active.fetched_at = Set(fetched_at.to_rfc3339());
            active.expires_at = Set(expires_at.to_rfc3339());
            active.schema_version = Set(1);
            active.update(&self.connection).await?;
        } else {
            tracker_snapshot::ActiveModel {
                id: Default::default(),
                tracker: Set(tracker.into()),
                resource_kind: Set(kind.into()),
                resource_key: Set(key.into()),
                normalized_json: Set(serde_json::to_value(value)?),
                sanitized_raw_json: Set(raw.clone()),
                fetched_at: Set(fetched_at.to_rfc3339()),
                expires_at: Set(expires_at.to_rfc3339()),
                schema_version: Set(1),
            }
            .insert(&self.connection)
            .await?;
        }
        Ok(())
    }

    pub async fn ensure_incomplete_download_submissions(&self) -> Result<u64> {
        let transaction = self.begin_write().await?;
        let models = download_job::Entity::find()
            .filter(download_job::Column::State.is_in([
                "queued",
                "fetching_metadata",
                "submitting",
            ]))
            .all(&transaction)
            .await?;
        let count = models.len() as u64;
        for model in models {
            let job = job_from_model(model)?;
            self.ensure_download_submission_on(&transaction, &job, false)
                .await?;
        }
        transaction.commit().await?;
        Ok(count)
    }

    pub async fn update_job_metadata(
        &self,
        id: Uuid,
        group_id: Option<i64>,
        info_hash: &str,
        name: &str,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        if let Some(model) = download_job::Entity::find_by_id(id.to_string())
            .one(&transaction)
            .await?
        {
            let mut active = model.into_active_model();
            active.group_id = Set(group_id);
            active.info_hash = Set(Some(info_hash.into()));
            active.name = Set(Some(name.into()));
            active.updated_at = Set(Utc::now().to_rfc3339());
            active.update(&transaction).await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    #[cfg(test)]
    pub async fn set_job_state(
        &self,
        id: Uuid,
        state: DownloadState,
        error: Option<(&str, &str)>,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        self.set_job_state_on(&transaction, id, state, error)
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    pub async fn set_submission_state(
        &self,
        claim: (Uuid, &str),
        id: Uuid,
        state: DownloadState,
        error: Option<(&str, &str)>,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        anyhow::ensure!(
            self.owns_background_job_on(&transaction, claim.0, claim.1)
                .await?,
            "Submission claim has expired"
        );
        self.set_job_state_on(&transaction, id, state, error)
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn set_job_state_on(
        &self,
        db: &DatabaseTransaction,
        id: Uuid,
        state: DownloadState,
        error: Option<(&str, &str)>,
    ) -> Result<()> {
        if let Some(model) = download_job::Entity::find_by_id(id.to_string())
            .one(db)
            .await?
        {
            let mut active = model.into_active_model();
            active.state = Set(state.as_str().into());
            active.error_code = Set(error.map(|(code, _)| code.to_owned()));
            active.error_message = Set(error.map(|(_, message)| message.to_owned()));
            active.updated_at = Set(Utc::now().to_rfc3339());
            active.update(db).await?;
        }
        self.add_event_on(db, id, &state, error.map(|(_, message)| message))
            .await?;
        Ok(())
    }

    pub async fn confirm_submission(
        &self,
        claim: (Uuid, &str),
        id: Uuid,
        live: &LiveDownloadStatus,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        anyhow::ensure!(
            self.owns_background_job_on(&transaction, claim.0, claim.1)
                .await?,
            "Submission claim has expired"
        );
        let model = download_job::Entity::find_by_id(id.to_string())
            .one(&transaction)
            .await?
            .context("Confirmed download job disappeared")?;
        let state = if live.progress >= 1.0 {
            DownloadState::Complete
        } else {
            DownloadState::Active
        };
        let mut active = model.into_active_model();
        active.state = Set(state.as_str().into());
        active.progress = Set(live.progress);
        active.download_speed = Set(live.download_speed);
        active.upload_speed = Set(live.upload_speed);
        active.eta = Set(live.eta);
        active.error_code = Set(None);
        active.error_message = Set(None);
        active.updated_at = Set(Utc::now().to_rfc3339());
        active.update(&transaction).await?;
        self.add_event_on(&transaction, id, &state, None).await?;
        self.append_resource_change_event_on(
            &transaction,
            "activity,operations",
            "download-jobs",
            "download_confirmed",
            None,
        )
        .await?;
        transaction.commit().await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn update_progress_on<C: ConnectionTrait>(
        &self,
        db: &C,
        id: Uuid,
        state: DownloadState,
        progress: f64,
        download_speed: i64,
        upload_speed: i64,
        eta: Option<i64>,
    ) -> Result<()> {
        if let Some(model) = download_job::Entity::find_by_id(id.to_string())
            .one(db)
            .await?
        {
            let mut active = model.into_active_model();
            active.state = Set(state.as_str().into());
            active.progress = Set(progress);
            active.download_speed = Set(download_speed);
            active.upload_speed = Set(upload_speed);
            active.eta = Set(eta);
            active.updated_at = Set(Utc::now().to_rfc3339());
            active.update(db).await?;
        }
        Ok(())
    }

    async fn jobs_for_client_observation_on(
        &self,
        transaction: &DatabaseTransaction,
        client: &str,
        profiles: &[String],
        hashes: &[String],
        full_update: bool,
    ) -> Result<Vec<DownloadJob>> {
        let destination = Expr::cust_with_values(
            "EXISTS (SELECT 1 FROM download_destinations d WHERE d.job_id = download_jobs.id AND d.client = ?)",
            [client],
        );
        let legacy = Condition::all().add(download_job::Column::Profile.is_in(profiles.iter().cloned()))
            .add(Expr::cust("NOT EXISTS (SELECT 1 FROM download_destinations d WHERE d.job_id = download_jobs.id)"));
        let query = download_job::Entity::find()
            .filter(Condition::any().add(destination).add(legacy))
            .filter(download_job::Column::InfoHash.is_not_null())
            .filter(download_job::Column::State.is_in(["active", "complete", "unknown"]));
        let mut rows = Vec::new();
        if full_update {
            rows = query.all(transaction).await?;
        } else {
            for batch in hashes.chunks(500) {
                rows.extend(
                    query
                        .clone()
                        .filter(download_job::Column::InfoHash.is_in(batch.iter().cloned()))
                        .all(transaction)
                        .await?,
                );
            }
        }
        rows.into_iter().map(job_from_model).collect()
    }

    pub async fn list_jobs(&self) -> Result<Vec<DownloadJob>> {
        download_job::Entity::find()
            .order_by_desc(download_job::Column::CreatedAt)
            .all(&self.connection)
            .await?
            .into_iter()
            .map(job_from_model)
            .collect()
    }

    pub async fn list_jobs_for_variants(
        &self,
        variants: &HashSet<(String, i64)>,
    ) -> Result<Vec<DownloadJob>> {
        if variants.is_empty() {
            return Ok(Vec::new());
        }
        let torrent_ids = variants
            .iter()
            .map(|(_, torrent_id)| *torrent_id)
            .collect::<HashSet<_>>();
        download_job::Entity::find()
            .filter(download_job::Column::TorrentId.is_in(torrent_ids))
            .order_by_desc(download_job::Column::CreatedAt)
            .all(&self.connection)
            .await?
            .into_iter()
            .filter(|job| variants.contains(&(job.tracker.to_ascii_lowercase(), job.torrent_id)))
            .map(job_from_model)
            .collect()
    }

    pub async fn get_job(&self, id: Uuid) -> Result<Option<DownloadJob>> {
        download_job::Entity::find_by_id(id.to_string())
            .one(&self.connection)
            .await?
            .map(job_from_model)
            .transpose()
    }

    pub async fn put_canonical(
        &self,
        canonical: &CanonicalTorrent,
        fetched_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<()> {
        let (mut canonical, existing_torrent) = self.prepare_canonical(canonical).await?;
        let release_id = self
            .ensure_release_identity(&mut canonical.release, fetched_at, expires_at)
            .await?;
        self.upsert_canonical_torrent(
            &canonical,
            existing_torrent,
            release_id,
            fetched_at,
            expires_at,
        )
        .await?;
        self.replace_release_artists(&canonical).await?;
        Ok(())
    }

    pub async fn put_catalog_group(
        &self,
        release: &ReleaseSummary,
        variants: &[TorrentVariant],
        tags: &[String],
        fetched_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<Uuid> {
        let Some((first, remaining)) = variants.split_first() else {
            return self
                .put_release_summary(release, fetched_at, expires_at)
                .await;
        };
        let first = CanonicalTorrent {
            release: release.clone(),
            variant: first.clone(),
            tags: tags.to_vec(),
            description: None,
            record_label: None,
        };
        let (mut first, existing_torrent) = self.prepare_canonical(&first).await?;
        let release_id = self
            .ensure_release_identity(&mut first.release, fetched_at, expires_at)
            .await?;
        self.upsert_canonical_torrent(&first, existing_torrent, release_id, fetched_at, expires_at)
            .await?;
        self.replace_release_artists(&first).await?;

        for variant in remaining {
            let canonical = CanonicalTorrent {
                release: first.release.clone(),
                variant: variant.clone(),
                tags: tags.to_vec(),
                description: None,
                record_label: None,
            };
            let (mut canonical, existing_torrent) = self.prepare_canonical(&canonical).await?;
            canonical.release = first.release.clone();
            self.upsert_canonical_torrent(
                &canonical,
                existing_torrent,
                release_id,
                fetched_at,
                expires_at,
            )
            .await?;
        }
        Ok(release_id)
    }

    async fn prepare_canonical(
        &self,
        canonical: &CanonicalTorrent,
    ) -> Result<(CanonicalTorrent, Option<canonical_torrent::Model>)> {
        let mut canonical = canonical.clone();
        crate::model::decode_release_summary_text(&mut canonical.release);
        canonical.description = canonical
            .description
            .as_deref()
            .map(crate::model::decode_tracker_text);
        canonical.record_label = canonical
            .record_label
            .as_deref()
            .map(crate::model::decode_tracker_text);
        let existing_torrent = canonical_torrent::Entity::find_by_id((
            canonical.release.tracker.clone(),
            canonical.variant.torrent_id,
        ))
        .one(&self.connection)
        .await?;
        if let Some(model) = &existing_torrent {
            let previous: CanonicalTorrent = serde_json::from_value(model.canonical_json.clone())?;
            if canonical.variant.info_hash.is_none() {
                canonical.variant.info_hash = previous.variant.info_hash;
            }
            if !canonical.variant.token_eligibility_known
                && previous.variant.token_eligibility_known
            {
                canonical.variant.can_use_token = previous.variant.can_use_token;
                canonical.variant.token_eligibility_known = true;
            }
            if canonical.release.artist.is_none() {
                canonical.release.artist = previous.release.artist;
            }
            if canonical.release.artwork.is_none() {
                canonical.release.artwork = previous.release.artwork;
            }
            if canonical.release.release_type.is_none() {
                canonical.release.release_type = previous.release.release_type;
            }
            if canonical.release.year.is_none() {
                canonical.release.year = previous.release.year;
            }
            if canonical.description.is_none() {
                canonical.description = previous.description;
            }
            if canonical.record_label.is_none() {
                canonical.record_label = previous.record_label;
            }
        }
        let incoming_is_structured = canonical
            .release
            .artists
            .iter()
            .any(|artist| artist.source == ArtistCreditSource::Structured);
        if !incoming_is_structured {
            let previous_model = match existing_torrent.as_ref() {
                Some(model) => Some(model.clone()),
                None => {
                    canonical_torrent::Entity::find()
                        .filter(canonical_torrent::Column::Tracker.eq(&canonical.release.tracker))
                        .filter(canonical_torrent::Column::GroupId.eq(canonical.release.group_id))
                        .one(&self.connection)
                        .await?
                }
            };
            if let Some(model) = previous_model {
                let previous: CanonicalTorrent = serde_json::from_value(model.canonical_json)?;
                if previous
                    .release
                    .artists
                    .iter()
                    .any(|artist| artist.source == ArtistCreditSource::Structured)
                {
                    canonical.release.artists = previous.release.artists;
                    if canonical.release.artist.is_none() {
                        canonical.release.artist = previous.release.artist;
                    }
                }
            }
        }
        Ok((canonical, existing_torrent))
    }

    async fn upsert_canonical_torrent(
        &self,
        canonical: &CanonicalTorrent,
        existing_torrent: Option<canonical_torrent::Model>,
        release_id: Uuid,
        fetched_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<()> {
        let canonical_json = serde_json::to_value(canonical)?;
        if let Some(model) = existing_torrent {
            let mut active = model.into_active_model();
            active.group_id = Set(canonical.release.group_id);
            active.release_id = Set(Some(release_id.to_string()));
            active.info_hash = Set(canonical.variant.info_hash.clone());
            active.canonical_json = Set(canonical_json);
            active.fetched_at = Set(fetched_at.to_rfc3339());
            active.expires_at = Set(expires_at.to_rfc3339());
            active.update(&self.connection).await?;
        } else {
            canonical_torrent::ActiveModel {
                tracker: Set(canonical.release.tracker.clone()),
                torrent_id: Set(canonical.variant.torrent_id),
                group_id: Set(canonical.release.group_id),
                release_id: Set(Some(release_id.to_string())),
                info_hash: Set(canonical.variant.info_hash.clone()),
                canonical_json: Set(canonical_json),
                fetched_at: Set(fetched_at.to_rfc3339()),
                expires_at: Set(expires_at.to_rfc3339()),
            }
            .insert(&self.connection)
            .await?;
        }
        Ok(())
    }

    pub async fn put_release_summary(
        &self,
        release: &ReleaseSummary,
        fetched_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<Uuid> {
        let mut release = release.clone();
        crate::model::decode_release_summary_text(&mut release);
        self.ensure_release_identity(&mut release, fetched_at, expires_at)
            .await
    }

    async fn ensure_release_identity(
        &self,
        release: &mut ReleaseSummary,
        fetched_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<Uuid> {
        let tracker = release.tracker.to_ascii_lowercase();
        let existing = release_source::Entity::find_by_id((tracker.clone(), release.group_id))
            .one(&self.connection)
            .await?;
        let mut review_match = None;
        let release_id = if let Some(existing) = &existing {
            Uuid::parse_str(&existing.release_id)?
        } else {
            match self
                .find_release_identity_match(release, &tracker, None)
                .await?
            {
                Some(candidate) if candidate.auto_merge => {
                    self.put_match_candidate(
                        "release",
                        candidate.release_id,
                        candidate.release_id,
                        candidate.score,
                        "accepted_auto",
                        release,
                    )
                    .await?;
                    candidate.release_id
                }
                Some(candidate) => {
                    let id = Uuid::new_v4();
                    review_match = Some((id, candidate.release_id, candidate.score));
                    id
                }
                _ => Uuid::new_v4(),
            }
        };
        release.id = Some(release_id);

        if canonical_release::Entity::find_by_id(release_id.to_string())
            .one(&self.connection)
            .await?
            .is_none()
        {
            let now = Utc::now().to_rfc3339();
            canonical_release::ActiveModel {
                id: Set(release_id.to_string()),
                title: Set(release.title.clone()),
                normalized_title: Set(crate::release_matcher::normalized(&release.title)),
                artist: Set(release.artist.clone()),
                year: Set(release.year),
                release_type: Set(release.release_type.clone()),
                artwork: Set(release.artwork.clone()),
                metadata_json: Set(serde_json::to_value(&*release)?),
                provenance_json: Set(serde_json::json!({})),
                overrides_json: Set(serde_json::json!({})),
                created_at: Set(now.clone()),
                updated_at: Set(now),
            }
            .insert(&self.connection)
            .await?;
        }

        let source_json = serde_json::to_value(&*release)?;
        let normalized_artist = release
            .artist
            .as_deref()
            .map(crate::release_matcher::normalized)
            .unwrap_or_default();
        if let Some(model) = existing {
            let mut active = model.into_active_model();
            active.release_id = Set(release_id.to_string());
            active.normalized_title = Set(crate::release_matcher::normalized(&release.title));
            active.normalized_artist = Set(normalized_artist);
            active.year = Set(release.year);
            active.release_type = Set(release.release_type.clone());
            active.source_json = Set(source_json);
            active.fetched_at = Set(fetched_at.to_rfc3339());
            active.expires_at = Set(expires_at.to_rfc3339());
            active.last_error = Set(None);
            active.update(&self.connection).await?;
        } else {
            release_source::ActiveModel {
                tracker: Set(tracker),
                group_id: Set(release.group_id),
                release_id: Set(release_id.to_string()),
                normalized_title: Set(crate::release_matcher::normalized(&release.title)),
                normalized_artist: Set(normalized_artist),
                year: Set(release.year),
                release_type: Set(release.release_type.clone()),
                matcher_version: Set(crate::release_matcher::MATCHER_VERSION),
                source_json: Set(source_json),
                fetched_at: Set(fetched_at.to_rfc3339()),
                expires_at: Set(expires_at.to_rfc3339()),
                last_error: Set(None),
            }
            .insert(&self.connection)
            .await?;
        }
        if let Some((left, right, score)) = review_match {
            self.put_match_candidate("release", left, right, score, "pending", release)
                .await?;
        }
        self.ensure_release_artists(release_id, release, fetched_at, expires_at)
            .await?;
        if let Some(model) = release_source::Entity::find_by_id((
            release.tracker.to_ascii_lowercase(),
            release.group_id,
        ))
        .one(&self.connection)
        .await?
        {
            let mut active = model.into_active_model();
            active.source_json = Set(serde_json::to_value(&*release)?);
            active.update(&self.connection).await?;
        }
        self.rebuild_release_metadata(release_id).await?;
        download_release_link::Entity::update_many()
            .col_expr(
                download_release_link::Column::ReleaseId,
                sea_orm::sea_query::Expr::value(Some(release_id.to_string())),
            )
            .filter(download_release_link::Column::Tracker.eq(&release.tracker))
            .filter(download_release_link::Column::GroupId.eq(release.group_id))
            .exec(&self.connection)
            .await?;
        Ok(release_id)
    }

    async fn find_release_identity_match(
        &self,
        release: &ReleaseSummary,
        tracker: &str,
        current_release_id: Option<Uuid>,
    ) -> Result<Option<ReleaseIdentityMatch>> {
        let normalized_title = crate::release_matcher::normalized(&release.title);
        let normalized_artist = release
            .artist
            .as_deref()
            .map(crate::release_matcher::normalized)
            .unwrap_or_default();
        let generic_artist = matches!(
            normalized_artist.as_str(),
            "" | "various artists" | "unknown artist"
        );
        let mut candidate_scope =
            Condition::any().add(release_source::Column::NormalizedTitle.eq(&normalized_title));
        if !generic_artist && let Some(year) = release.year {
            candidate_scope = candidate_scope.add(
                Condition::all()
                    .add(release_source::Column::NormalizedArtist.eq(&normalized_artist))
                    .add(release_source::Column::Year.gte(year - 1))
                    .add(release_source::Column::Year.lte(year + 1)),
            );
        }
        let candidates = release_source::Entity::find()
            .filter(release_source::Column::Tracker.ne(tracker))
            .filter(candidate_scope)
            .limit(256)
            .all(&self.connection)
            .await?;
        let mut by_release = HashMap::<Uuid, f64>::new();
        for candidate in candidates {
            let Ok(summary) =
                serde_json::from_value::<ReleaseSummary>(candidate.source_json.clone())
            else {
                continue;
            };
            let candidate_id = self
                .resolve_alias("release", Uuid::parse_str(&candidate.release_id)?)
                .await?;
            if let Some(current_release_id) = current_release_id
                && candidate_id != current_release_id
                && self
                    .match_pair_was_rejected("release", current_release_id, candidate_id)
                    .await?
            {
                continue;
            }
            let score = crate::release_matcher::summary_score(release, &summary);
            by_release
                .entry(candidate_id)
                .and_modify(|known| *known = known.max(score))
                .or_insert(score);
        }
        let mut ranked = by_release.into_iter().collect::<Vec<_>>();
        ranked.sort_by(|left, right| {
            right
                .1
                .total_cmp(&left.1)
                .then_with(|| left.0.as_u128().cmp(&right.0.as_u128()))
        });
        let Some((release_id, score)) = ranked.first().copied() else {
            return Ok(None);
        };
        if score < crate::release_matcher::REVIEW_THRESHOLD {
            return Ok(None);
        }
        let margin = ranked
            .get(1)
            .map(|(_, runner_up)| score - runner_up)
            .unwrap_or(f64::INFINITY);
        Ok(Some(ReleaseIdentityMatch {
            release_id,
            score,
            auto_merge: score >= crate::release_matcher::AUTO_MERGE_THRESHOLD
                && margin >= crate::release_matcher::AUTO_MERGE_MARGIN,
        }))
    }

    async fn match_pair_was_rejected(&self, kind: &str, left: Uuid, right: Uuid) -> Result<bool> {
        let (left, right) = if left.as_bytes() <= right.as_bytes() {
            (left, right)
        } else {
            (right, left)
        };
        Ok(match_candidate::Entity::find()
            .filter(match_candidate::Column::Kind.eq(kind))
            .filter(match_candidate::Column::LeftId.eq(left.to_string()))
            .filter(match_candidate::Column::RightId.eq(right.to_string()))
            .filter(match_candidate::Column::Status.eq("rejected"))
            .one(&self.connection)
            .await?
            .is_some())
    }

    async fn ensure_release_artists(
        &self,
        release_id: Uuid,
        release: &mut ReleaseSummary,
        fetched_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<()> {
        for credit in &mut release.artists {
            let tracker = credit.tracker.to_ascii_lowercase();
            let source_key = credit.key.clone();
            let normalized_name = crate::release_matcher::normalized(&credit.name);
            let existing = artist_source::Entity::find_by_id((tracker.clone(), source_key.clone()))
                .one(&self.connection)
                .await?;
            let artist_id = if let Some(source) = &existing {
                Uuid::parse_str(&source.canonical_artist_id)?
            } else {
                let same_tracker_name = artist_source::Entity::find()
                    .filter(artist_source::Column::NormalizedName.eq(&normalized_name))
                    .filter(artist_source::Column::Tracker.eq(&tracker))
                    .all(&self.connection)
                    .await?;
                let stable_ids = same_tracker_name
                    .iter()
                    .filter(|source| source.artist_id.is_some())
                    .map(|source| source.canonical_artist_id.as_str())
                    .collect::<HashSet<_>>();
                let fallback_ids = same_tracker_name
                    .iter()
                    .filter(|source| {
                        source.artist_id.is_none() || source.source_key.starts_with("name:")
                    })
                    .map(|source| source.canonical_artist_id.as_str())
                    .collect::<HashSet<_>>();
                let promoted = if stable_ids.len() == 1 {
                    stable_ids.iter().next().copied()
                } else if credit.artist_id.is_some()
                    && stable_ids.is_empty()
                    && fallback_ids.len() == 1
                {
                    fallback_ids.iter().next().copied()
                } else {
                    None
                }
                .map(Uuid::parse_str)
                .transpose()?;
                let same_name = artist_source::Entity::find()
                    .filter(artist_source::Column::NormalizedName.eq(&normalized_name))
                    .filter(artist_source::Column::Tracker.ne(&tracker))
                    .all(&self.connection)
                    .await?;
                let corroborated = if same_name.is_empty() {
                    None
                } else {
                    let credited = canonical_release_credit::Entity::find()
                        .filter(
                            canonical_release_credit::Column::ReleaseId.eq(release_id.to_string()),
                        )
                        .all(&self.connection)
                        .await?;
                    same_name.iter().find_map(|source| {
                        credited
                            .iter()
                            .any(|known| known.artist_id == source.canonical_artist_id)
                            .then(|| Uuid::parse_str(&source.canonical_artist_id))
                    })
                };
                match promoted.or(corroborated.transpose()?) {
                    Some(id) => id,
                    None => {
                        let id = Uuid::new_v4();
                        if let Some(other) = same_name.first() {
                            self.put_match_candidate(
                                "artist",
                                id,
                                Uuid::parse_str(&other.canonical_artist_id)?,
                                0.80,
                                "pending",
                                credit,
                            )
                            .await?;
                        }
                        id
                    }
                }
            };
            credit.canonical_id = Some(artist_id);
            if canonical_artist::Entity::find_by_id(artist_id.to_string())
                .one(&self.connection)
                .await?
                .is_none()
            {
                let now = Utc::now().to_rfc3339();
                canonical_artist::ActiveModel {
                    id: Set(artist_id.to_string()),
                    name: Set(credit.name.clone()),
                    normalized_name: Set(normalized_name.clone()),
                    artwork: Set(None),
                    metadata_json: Set(serde_json::to_value(&*credit)?),
                    provenance_json: Set(serde_json::json!({
                        "name": { "tracker": credit.tracker, "sourceKey": credit.key }
                    })),
                    overrides_json: Set(serde_json::json!({})),
                    created_at: Set(now.clone()),
                    updated_at: Set(now),
                }
                .insert(&self.connection)
                .await?;
            }
            let source_json = serde_json::to_value(&*credit)?;
            if let Some(model) = existing {
                let mut active = model.into_active_model();
                active.canonical_artist_id = Set(artist_id.to_string());
                active.name = Set(credit.name.clone());
                active.normalized_name = Set(normalized_name);
                active.matcher_version = Set(ARTIST_MATCHER_VERSION);
                active.source_json = Set(source_json);
                active.fetched_at = Set(fetched_at.to_rfc3339());
                active.expires_at = Set(expires_at.to_rfc3339());
                active.last_error = Set(None);
                active.update(&self.connection).await?;
            } else {
                artist_source::ActiveModel {
                    tracker: Set(tracker),
                    source_key: Set(source_key),
                    artist_id: Set(credit.artist_id),
                    canonical_artist_id: Set(artist_id.to_string()),
                    name: Set(credit.name.clone()),
                    normalized_name: Set(normalized_name),
                    matcher_version: Set(ARTIST_MATCHER_VERSION),
                    source_json: Set(source_json),
                    fetched_at: Set(fetched_at.to_rfc3339()),
                    expires_at: Set(expires_at.to_rfc3339()),
                    last_error: Set(None),
                }
                .insert(&self.connection)
                .await?;
            }
            let role = match credit.role {
                ArtistRole::Primary => "primary",
                ArtistRole::Guest => "guest",
            };
            if let Some(model) = canonical_release_credit::Entity::find_by_id((
                release_id.to_string(),
                artist_id.to_string(),
                role.to_owned(),
            ))
            .one(&self.connection)
            .await?
            {
                let mut active = model.into_active_model();
                active.source_count = Set(active.source_count.take().unwrap_or(1).max(1));
                active.update(&self.connection).await?;
            } else {
                canonical_release_credit::ActiveModel {
                    release_id: Set(release_id.to_string()),
                    artist_id: Set(artist_id.to_string()),
                    role: Set(role.to_owned()),
                    source_count: Set(1),
                }
                .insert(&self.connection)
                .await?;
            }
        }
        Ok(())
    }

    async fn put_match_candidate<T: Serialize>(
        &self,
        kind: &str,
        left: Uuid,
        right: Uuid,
        score: f64,
        status: &str,
        evidence: &T,
    ) -> Result<()> {
        if left == right && status == "accepted_auto" {
            return Ok(());
        }
        let (left, right) = if left.as_bytes() <= right.as_bytes() {
            (left, right)
        } else {
            (right, left)
        };
        if let Some(model) = match_candidate::Entity::find()
            .filter(match_candidate::Column::Kind.eq(kind))
            .filter(match_candidate::Column::LeftId.eq(left.to_string()))
            .filter(match_candidate::Column::RightId.eq(right.to_string()))
            .one(&self.connection)
            .await?
        {
            if model.status == "rejected" {
                return Ok(());
            }
            let mut active = model.into_active_model();
            active.score = Set(score);
            active.status = Set(status.to_owned());
            active.evidence_json = Set(serde_json::to_value(evidence)?);
            active.updated_at = Set(Utc::now().to_rfc3339());
            active.update(&self.connection).await?;
        } else {
            let now = Utc::now().to_rfc3339();
            match_candidate::ActiveModel {
                id: Set(Uuid::new_v4().to_string()),
                kind: Set(kind.to_owned()),
                left_id: Set(left.to_string()),
                right_id: Set(right.to_string()),
                score: Set(score),
                status: Set(status.to_owned()),
                evidence_json: Set(serde_json::to_value(evidence)?),
                created_at: Set(now.clone()),
                updated_at: Set(now),
            }
            .insert(&self.connection)
            .await?;
        }
        Ok(())
    }

    async fn rebuild_release_metadata(&self, release_id: Uuid) -> Result<()> {
        let sources = release_source::Entity::find()
            .filter(release_source::Column::ReleaseId.eq(release_id.to_string()))
            .all(&self.connection)
            .await?;
        let mut summaries = sources
            .iter()
            .filter_map(|source| {
                serde_json::from_value::<ReleaseSummary>(source.source_json.clone())
                    .ok()
                    .map(|summary| (source, summary))
            })
            .collect::<Vec<_>>();
        if summaries.is_empty() {
            return Ok(());
        }
        summaries.sort_by(|(left_source, left), (right_source, right)| {
            metadata_completeness(right)
                .cmp(&metadata_completeness(left))
                .then_with(|| left.title.cmp(&right.title))
                .then_with(|| left_source.tracker.cmp(&right_source.tracker))
        });
        let (_, mut chosen) = summaries[0].clone();
        chosen.id = Some(release_id);
        chosen.artists = summaries
            .iter()
            .flat_map(|(_, summary)| summary.artists.iter().cloned())
            .fold(Vec::new(), |mut artists, artist| {
                if !artists.iter().any(|known: &crate::model::ArtistCredit| {
                    known.role == artist.role
                        && match (known.canonical_id, artist.canonical_id) {
                            (Some(left), Some(right)) => left == right,
                            _ => {
                                crate::release_matcher::normalized(&known.name)
                                    == crate::release_matcher::normalized(&artist.name)
                            }
                        }
                }) {
                    artists.push(artist);
                }
                artists
            });
        chosen.sources = summaries
            .iter()
            .map(|(source, _)| crate::model::ReleaseSource {
                tracker: source.tracker.clone(),
                group_id: source.group_id,
                match_score: 1.0,
            })
            .collect();
        let choose = |score: fn(&ReleaseSummary) -> usize| {
            summaries
                .iter()
                .max_by(|(left_source, left), (right_source, right)| {
                    score(left)
                        .cmp(&score(right))
                        .then_with(|| right_source.tracker.cmp(&left_source.tracker))
                })
                .map(|(source, summary)| (*source, summary))
        };
        let (title_source, title) = choose(title_field_score).expect("non-empty release sources");
        let (artist_source, artist) =
            choose(artist_field_score).expect("non-empty release sources");
        let (artwork_source, artwork) =
            choose(artwork_field_score).expect("non-empty release sources");
        let (type_source, release_type) =
            choose(release_type_field_score).expect("non-empty release sources");
        let mut year_counts = std::collections::HashMap::new();
        for (_, summary) in &summaries {
            if let Some(year) = summary.year {
                *year_counts.entry(year).or_insert(0_usize) += 1;
            }
        }
        let selected_year = year_counts
            .into_iter()
            .max_by(|(left_year, left_count), (right_year, right_count)| {
                left_count
                    .cmp(right_count)
                    .then_with(|| right_year.cmp(left_year))
            })
            .map(|(year, _)| year);
        let year_source = selected_year.and_then(|year| {
            summaries
                .iter()
                .find(|(_, summary)| summary.year == Some(year))
                .map(|(source, _)| *source)
        });
        chosen.title = title.title.clone();
        chosen.artist = artist.artist.clone();
        chosen.artwork = artwork.artwork.clone();
        chosen.release_type = release_type.release_type.clone();
        chosen.year = selected_year;
        let source_value = |source: &release_source::Model| serde_json::json!({ "tracker": source.tracker, "groupId": source.group_id });
        let mut provenance = serde_json::json!({
            "title": source_value(title_source),
            "artist": source_value(artist_source),
            "artwork": source_value(artwork_source),
            "releaseType": source_value(type_source)
        });
        if let Some(source) = year_source {
            provenance["year"] = source_value(source);
        }
        if let Some(model) = canonical_release::Entity::find_by_id(release_id.to_string())
            .one(&self.connection)
            .await?
        {
            if let Some(value) = model
                .overrides_json
                .get("title")
                .and_then(serde_json::Value::as_str)
            {
                chosen.title = value.to_owned();
                provenance["title"] = serde_json::json!({ "manual": true });
            }
            if let Some(value) = model
                .overrides_json
                .get("artist")
                .and_then(serde_json::Value::as_str)
            {
                chosen.artist = Some(value.to_owned());
                provenance["artist"] = serde_json::json!({ "manual": true });
            }
            if let Some(value) = model
                .overrides_json
                .get("year")
                .and_then(serde_json::Value::as_i64)
            {
                chosen.year = Some(value);
                provenance["year"] = serde_json::json!({ "manual": true });
            }
            let mut active = model.into_active_model();
            active.title = Set(chosen.title.clone());
            active.normalized_title = Set(crate::release_matcher::normalized(&chosen.title));
            active.artist = Set(chosen.artist.clone());
            active.year = Set(chosen.year);
            active.release_type = Set(chosen.release_type.clone());
            active.artwork = Set(chosen.artwork.clone());
            active.metadata_json = Set(serde_json::to_value(chosen)?);
            active.provenance_json = Set(provenance);
            active.updated_at = Set(Utc::now().to_rfc3339());
            active.update(&self.connection).await?;
        }
        Ok(())
    }

    pub async fn release_id_for_source(
        &self,
        tracker: &str,
        group_id: i64,
    ) -> Result<Option<Uuid>> {
        release_source::Entity::find_by_id((tracker.to_ascii_lowercase(), group_id))
            .one(&self.connection)
            .await?
            .map(|source| Uuid::parse_str(&source.release_id).map_err(Into::into))
            .transpose()
    }

    pub async fn release_ids_for_sources(
        &self,
        sources: &[(String, i64)],
    ) -> Result<HashMap<(String, i64), Uuid>> {
        let mut release_ids = HashMap::new();
        for chunk in sources.chunks(300) {
            if chunk.is_empty() {
                continue;
            }
            let condition = chunk
                .iter()
                .fold(Condition::any(), |condition, (tracker, id)| {
                    condition.add(
                        Condition::all()
                            .add(release_source::Column::Tracker.eq(tracker.to_ascii_lowercase()))
                            .add(release_source::Column::GroupId.eq(*id)),
                    )
                });
            for source in release_source::Entity::find()
                .filter(condition)
                .all(&self.connection)
                .await?
            {
                release_ids.insert(
                    (source.tracker, source.group_id),
                    Uuid::parse_str(&source.release_id)?,
                );
            }
        }
        Ok(release_ids)
    }

    pub async fn merge_release_sources(
        &self,
        sources: &[crate::model::ReleaseSource],
    ) -> Result<Option<Uuid>> {
        let mut ids = Vec::new();
        for source in sources {
            if let Some(id) = self
                .release_id_for_source(&source.tracker, source.group_id)
                .await?
            {
                ids.push(id);
            }
        }
        ids.sort_by_key(Uuid::as_u128);
        ids.dedup();
        let Some(target) = ids.first().copied() else {
            return Ok(None);
        };
        for source in ids.into_iter().skip(1) {
            self.merge_releases(target, source).await?;
        }
        Ok(Some(target))
    }

    pub async fn unlink_release_source(
        &self,
        release_id: Uuid,
        tracker: &str,
        group_id: i64,
    ) -> Result<Option<Uuid>> {
        let release_id = self.resolve_alias("release", release_id).await?;
        let Some(model) =
            release_source::Entity::find_by_id((tracker.to_ascii_lowercase(), group_id))
                .one(&self.connection)
                .await?
        else {
            return Ok(None);
        };
        if model.release_id != release_id.to_string() {
            return Ok(None);
        }
        let source_count = release_source::Entity::find()
            .filter(release_source::Column::ReleaseId.eq(release_id.to_string()))
            .count(&self.connection)
            .await?;
        if source_count < 2 {
            anyhow::bail!("a release with only one source cannot be unlinked");
        }
        let new_id = Uuid::new_v4();
        let mut summary: ReleaseSummary = serde_json::from_value(model.source_json.clone())?;
        summary.id = Some(new_id);
        summary.sources = vec![crate::model::ReleaseSource {
            tracker: model.tracker.clone(),
            group_id: model.group_id,
            match_score: 1.0,
        }];
        let now = Utc::now().to_rfc3339();
        canonical_release::ActiveModel {
            id: Set(new_id.to_string()),
            title: Set(summary.title.clone()),
            normalized_title: Set(crate::release_matcher::normalized(&summary.title)),
            artist: Set(summary.artist.clone()),
            year: Set(summary.year),
            release_type: Set(summary.release_type.clone()),
            artwork: Set(summary.artwork.clone()),
            metadata_json: Set(serde_json::to_value(&summary)?),
            provenance_json: Set(serde_json::json!({})),
            overrides_json: Set(serde_json::json!({})),
            created_at: Set(now.clone()),
            updated_at: Set(now.clone()),
        }
        .insert(&self.connection)
        .await?;
        let mut active = model.into_active_model();
        active.release_id = Set(new_id.to_string());
        active.source_json = Set(serde_json::to_value(&summary)?);
        active.update(&self.connection).await?;
        canonical_torrent::Entity::update_many()
            .col_expr(
                canonical_torrent::Column::ReleaseId,
                sea_orm::sea_query::Expr::value(Some(new_id.to_string())),
            )
            .filter(canonical_torrent::Column::Tracker.eq(tracker))
            .filter(canonical_torrent::Column::GroupId.eq(group_id))
            .exec(&self.connection)
            .await?;
        download_release_link::Entity::update_many()
            .col_expr(
                download_release_link::Column::ReleaseId,
                sea_orm::sea_query::Expr::value(Some(new_id.to_string())),
            )
            .filter(download_release_link::Column::Tracker.eq(tracker))
            .filter(download_release_link::Column::GroupId.eq(group_id))
            .exec(&self.connection)
            .await?;
        for credit in &summary.artists {
            let Some(artist_id) = credit.canonical_id else {
                continue;
            };
            let role = match credit.role {
                ArtistRole::Primary => "primary",
                ArtistRole::Guest => "guest",
            };
            canonical_release_credit::ActiveModel {
                release_id: Set(new_id.to_string()),
                artist_id: Set(artist_id.to_string()),
                role: Set(role.into()),
                source_count: Set(1),
            }
            .insert(&self.connection)
            .await?;
        }
        self.put_match_candidate("release", release_id, new_id, 0.0, "rejected", &summary)
            .await?;
        self.rebuild_release_metadata(release_id).await?;
        self.rebuild_release_metadata(new_id).await?;
        Ok(Some(new_id))
    }

    pub async fn get_release_detail(&self, id: Uuid) -> Result<Option<ReleaseDetail>> {
        let id = self.resolve_alias("release", id).await?;
        let Some(release) = canonical_release::Entity::find_by_id(id.to_string())
            .one(&self.connection)
            .await?
        else {
            return Ok(None);
        };
        let mut summary: ReleaseSummary = serde_json::from_value(release.metadata_json)?;
        summary.id = Some(id);
        let variants = canonical_torrent::Entity::find()
            .filter(canonical_torrent::Column::ReleaseId.eq(id.to_string()))
            .all(&self.connection)
            .await?;
        let mut tags = Vec::new();
        let mut description = None;
        let mut record_label = None;
        let mut torrent_variants = Vec::new();
        for model in variants {
            let canonical: CanonicalTorrent = serde_json::from_value(model.canonical_json)?;
            for tag in canonical.tags {
                if !tags
                    .iter()
                    .any(|known: &String| known.eq_ignore_ascii_case(&tag))
                {
                    tags.push(tag);
                }
            }
            if canonical
                .description
                .as_ref()
                .is_some_and(|value| value.len() > description.as_deref().unwrap_or("").len())
            {
                description = canonical.description;
            }
            if record_label.is_none() {
                record_label = canonical.record_label;
            }
            torrent_variants.push(canonical.variant);
        }
        Ok(Some(ReleaseDetail {
            release: summary,
            field_provenance: release.provenance_json,
            tags,
            description,
            record_label,
            variants: torrent_variants,
        }))
    }

    pub async fn get_release_summaries(&self, ids: &[Uuid]) -> Result<Vec<ReleaseSummary>> {
        let rows = self
            .connection
            .query_all_raw(Statement::from_sql_and_values(
                self.connection.get_database_backend(),
                r#"
                SELECT release.id, release.metadata_json
                  FROM json_each(?) selected
                  JOIN canonical_releases release ON release.id = selected.value
                 ORDER BY selected.key
                "#,
                [serde_json::to_string(ids)?.into()],
            ))
            .await?;
        rows.into_iter()
            .map(|row| {
                let mut release: ReleaseSummary =
                    serde_json::from_value(row.try_get("", "metadata_json")?)?;
                release.id = Some(row.try_get::<String>("", "id")?.parse()?);
                Ok(release)
            })
            .collect()
    }

    pub async fn get_release_details(&self, ids: &[Uuid]) -> Result<HashMap<Uuid, ReleaseDetail>> {
        let ids = ids.iter().map(ToString::to_string).collect::<Vec<_>>();
        if ids.is_empty() {
            return Ok(HashMap::new());
        }

        let releases = canonical_release::Entity::find()
            .filter(canonical_release::Column::Id.is_in(ids.clone()))
            .all(&self.connection)
            .await?;
        let variants = canonical_torrent::Entity::find()
            .filter(canonical_torrent::Column::ReleaseId.is_in(ids))
            .all(&self.connection)
            .await?;
        let mut variants_by_release: HashMap<String, Vec<canonical_torrent::Model>> =
            HashMap::new();
        for variant in variants {
            if let Some(release_id) = variant.release_id.clone() {
                variants_by_release
                    .entry(release_id)
                    .or_default()
                    .push(variant);
            }
        }

        let mut details = HashMap::new();
        for release in releases {
            let id = Uuid::parse_str(&release.id)?;
            let mut summary: ReleaseSummary = serde_json::from_value(release.metadata_json)?;
            summary.id = Some(id);
            let mut tags = Vec::new();
            let mut description: Option<String> = None;
            let mut record_label = None;
            let mut torrent_variants = Vec::new();
            for model in variants_by_release.remove(&release.id).unwrap_or_default() {
                let canonical: CanonicalTorrent = serde_json::from_value(model.canonical_json)?;
                for tag in canonical.tags {
                    if !tags
                        .iter()
                        .any(|known: &String| known.eq_ignore_ascii_case(&tag))
                    {
                        tags.push(tag);
                    }
                }
                if canonical
                    .description
                    .as_ref()
                    .is_some_and(|value| value.len() > description.as_deref().unwrap_or("").len())
                {
                    description = canonical.description;
                }
                if record_label.is_none() {
                    record_label = canonical.record_label;
                }
                torrent_variants.push(canonical.variant);
            }
            details.insert(
                id,
                ReleaseDetail {
                    release: summary,
                    field_provenance: release.provenance_json,
                    tags,
                    description,
                    record_label,
                    variants: torrent_variants,
                },
            );
        }
        Ok(details)
    }

    pub async fn set_release_overrides(&self, id: Uuid, overrides: Value) -> Result<bool> {
        let id = self.resolve_alias("release", id).await?;
        let Some(model) = canonical_release::Entity::find_by_id(id.to_string())
            .one(&self.connection)
            .await?
        else {
            return Ok(false);
        };
        if !overrides.is_object() {
            anyhow::bail!("release metadata overrides must be a JSON object");
        }
        let mut active = model.into_active_model();
        active.overrides_json = Set(overrides);
        active.updated_at = Set(Utc::now().to_rfc3339());
        active.update(&self.connection).await?;
        self.rebuild_release_metadata(id).await?;
        Ok(true)
    }

    pub async fn backfill_canonical_identities(&self, limit: u64) -> Result<usize> {
        let total = canonical_torrent::Entity::find()
            .count(&self.connection)
            .await? as i64;
        let remaining_before = canonical_torrent::Entity::find()
            .filter(canonical_torrent::Column::ReleaseId.is_null())
            .count(&self.connection)
            .await? as i64;
        let library_links = download_release_link::Entity::find()
            .filter(download_release_link::Column::LibraryAddedAt.is_not_null())
            .filter(download_release_link::Column::ReleaseId.is_null())
            .order_by_desc(download_release_link::Column::LibraryAddedAt)
            .limit(limit)
            .all(&self.connection)
            .await?;
        let mut models = Vec::new();
        let mut selected = std::collections::HashSet::new();
        for link in library_links {
            let (Some(tracker), Some(torrent_id)) = (link.tracker, link.torrent_id) else {
                continue;
            };
            if selected.insert((tracker.clone(), torrent_id))
                && let Some(model) = canonical_torrent::Entity::find_by_id((tracker, torrent_id))
                    .one(&self.connection)
                    .await?
                && model.release_id.is_none()
            {
                models.push(model);
            }
        }
        let remaining_limit = limit.saturating_sub(models.len() as u64);
        if remaining_limit > 0 {
            let fallback = canonical_torrent::Entity::find()
                .filter(canonical_torrent::Column::ReleaseId.is_null())
                .order_by_desc(canonical_torrent::Column::FetchedAt)
                .limit(remaining_limit)
                .all(&self.connection)
                .await?;
            for model in fallback {
                if selected.insert((model.tracker.clone(), model.torrent_id)) {
                    models.push(model);
                }
            }
        }
        let mut processed = 0_i64;
        let mut last_error = None;
        for model in models {
            let canonical =
                match serde_json::from_value::<CanonicalTorrent>(model.canonical_json.clone()) {
                    Ok(canonical) => canonical,
                    Err(error) => {
                        last_error = Some(error.to_string());
                        continue;
                    }
                };
            match self
                .put_canonical(
                    &canonical,
                    parse_timestamp(&model.fetched_at)?,
                    parse_timestamp(&model.expires_at)?,
                )
                .await
            {
                Ok(()) => processed += 1,
                Err(error) => last_error = Some(error.to_string()),
            }
        }
        let remaining = (remaining_before - processed).max(0);
        let state = if remaining == 0 {
            "complete"
        } else {
            "running"
        };
        let progress = canonical_backfill_state::Entity::find_by_id("canonical_identity")
            .one(&self.connection)
            .await?;
        if let Some(model) = progress {
            let mut active = model.into_active_model();
            active.state = Set(state.into());
            active.processed = Set(total - remaining);
            active.total = Set(total);
            active.last_error = Set(last_error);
            active.updated_at = Set(Utc::now().to_rfc3339());
            active.update(&self.connection).await?;
        } else {
            canonical_backfill_state::ActiveModel {
                key: Set("canonical_identity".into()),
                state: Set(state.into()),
                processed: Set(total - remaining),
                total: Set(total),
                last_error: Set(last_error),
                fingerprint: Set(None),
                details_json: Set(None),
                updated_at: Set(Utc::now().to_rfc3339()),
            }
            .insert(&self.connection)
            .await?;
        }
        Ok(processed as usize)
    }

    pub async fn reconcile_canonical_release_identities(&self, limit: u64) -> Result<usize> {
        let unnormalized = release_source::Entity::find()
            .filter(release_source::Column::MatcherVersion.eq(0))
            .order_by_asc(release_source::Column::Tracker)
            .order_by_asc(release_source::Column::GroupId)
            .limit(limit)
            .all(&self.connection)
            .await?;
        if !unnormalized.is_empty() {
            let processed = unnormalized.len();
            let mut affected_releases = std::collections::HashSet::new();
            for model in unnormalized {
                let release_id = Uuid::parse_str(&model.release_id)?;
                let mut summary: ReleaseSummary =
                    serde_json::from_value(model.source_json.clone())?;
                crate::model::decode_release_summary_text(&mut summary);
                affected_releases.insert(release_id);
                let mut active = model.into_active_model();
                active.normalized_title = Set(crate::release_matcher::normalized(&summary.title));
                active.normalized_artist = Set(summary
                    .artist
                    .as_deref()
                    .map(crate::release_matcher::normalized)
                    .unwrap_or_default());
                active.release_type = Set(summary.release_type.clone());
                active.source_json = Set(serde_json::to_value(summary)?);
                active.matcher_version = Set(-crate::release_matcher::MATCHER_VERSION);
                active.last_error = Set(None);
                active.update(&self.connection).await?;
            }
            for release_id in affected_releases {
                self.rebuild_release_metadata(release_id).await?;
            }
            return Ok(processed);
        }

        let sources = release_source::Entity::find()
            .filter(
                release_source::Column::MatcherVersion.lt(crate::release_matcher::MATCHER_VERSION),
            )
            .order_by_asc(release_source::Column::Tracker)
            .order_by_asc(release_source::Column::GroupId)
            .limit(limit)
            .all(&self.connection)
            .await?;
        let processed = sources.len();
        for model in sources {
            let source_key = (model.tracker.clone(), model.group_id);
            let current_release_id = self
                .resolve_alias("release", Uuid::parse_str(&model.release_id)?)
                .await?;
            let mut summary: ReleaseSummary = serde_json::from_value(model.source_json.clone())?;
            crate::model::decode_release_summary_text(&mut summary);
            if let Some(candidate) = self
                .find_release_identity_match(&summary, &model.tracker, Some(current_release_id))
                .await?
                && candidate.release_id != current_release_id
            {
                if candidate.auto_merge {
                    self.put_match_candidate(
                        "release",
                        current_release_id,
                        candidate.release_id,
                        candidate.score,
                        "accepted_auto",
                        &summary,
                    )
                    .await?;
                    self.merge_releases(candidate.release_id, current_release_id)
                        .await?;
                } else {
                    self.put_match_candidate(
                        "release",
                        current_release_id,
                        candidate.release_id,
                        candidate.score,
                        "pending",
                        &summary,
                    )
                    .await?;
                }
            }
            if let Some(updated) = release_source::Entity::find_by_id(source_key)
                .one(&self.connection)
                .await?
            {
                let mut active = updated.into_active_model();
                active.matcher_version = Set(crate::release_matcher::MATCHER_VERSION);
                active.last_error = Set(None);
                active.update(&self.connection).await?;
            }
        }
        Ok(processed)
    }

    pub async fn audit_canonical_identity_repair(&self) -> Result<CanonicalIdentityRepairPlan> {
        use sha2::{Digest, Sha256};

        if let Some(active) =
            canonical_backfill_state::Entity::find_by_id(CANONICAL_IDENTITY_REPAIR_KEY)
                .one(&self.connection)
                .await?
            && active.state == "applying"
            && active.processed < active.total
            && background_job::Entity::find()
                .filter(
                    background_job::Column::Kind.eq(crate::background::REPAIR_CANONICAL_IDENTITIES),
                )
                .filter(
                    background_job::Column::State
                        .is_in(["pending", "running", "retrying", "waiting"]),
                )
                .one(&self.connection)
                .await?
                .is_some()
        {
            anyhow::bail!("canonical identity repair is currently applying");
        }

        let sources = artist_source::Entity::find().all(&self.connection).await?;
        let artists = canonical_artist::Entity::find()
            .all(&self.connection)
            .await?;
        let credits = canonical_release_credit::Entity::find()
            .filter(canonical_release_credit::Column::Role.eq("primary"))
            .all(&self.connection)
            .await?;
        let library_release_ids = download_release_link::Entity::find()
            .filter(download_release_link::Column::LibraryAddedAt.is_not_null())
            .filter(download_release_link::Column::ReleaseId.is_not_null())
            .all(&self.connection)
            .await?
            .into_iter()
            .filter_map(|link| link.release_id)
            .collect::<HashSet<_>>();
        let rejected = match_candidate::Entity::find()
            .filter(match_candidate::Column::Kind.eq("artist"))
            .filter(match_candidate::Column::Status.eq("rejected"))
            .all(&self.connection)
            .await?;

        let rejected_pairs = rejected
            .iter()
            .map(|candidate| ordered_uuid_strings(&candidate.left_id, &candidate.right_id))
            .collect::<HashSet<_>>();
        let artist_by_id = artists
            .iter()
            .map(|artist| (artist.id.clone(), artist))
            .collect::<HashMap<_, _>>();
        let mut sources_by_artist: HashMap<String, Vec<&artist_source::Model>> = HashMap::new();
        for source in &sources {
            sources_by_artist
                .entry(source.canonical_artist_id.clone())
                .or_default()
                .push(source);
        }

        let eligible = |left: &str, right: &str| {
            if left == right || rejected_pairs.contains(&ordered_uuid_strings(left, right)) {
                return false;
            }
            [left, right].iter().all(|id| {
                artist_by_id.get(*id).is_some_and(|artist| {
                    artist
                        .overrides_json
                        .as_object()
                        .is_none_or(|v| v.is_empty())
                })
            })
        };

        let source_by_key = sources
            .iter()
            .map(|source| {
                (
                    (
                        source.tracker.to_ascii_lowercase(),
                        source.source_key.clone(),
                    ),
                    source.canonical_artist_id.clone(),
                )
            })
            .collect::<HashMap<_, _>>();
        let mut current_credits: HashMap<(String, String), HashMap<String, HashSet<String>>> =
            HashMap::new();
        let mut library_name_ids: HashMap<String, HashSet<String>> = HashMap::new();
        let library_sources = if library_release_ids.is_empty() {
            Vec::new()
        } else {
            release_source::Entity::find()
                .filter(release_source::Column::ReleaseId.is_in(library_release_ids))
                .all(&self.connection)
                .await?
        };
        for source in library_sources {
            let Ok(summary) = serde_json::from_value::<ReleaseSummary>(source.source_json) else {
                continue;
            };
            let tracker = source.tracker.to_ascii_lowercase();
            for credit in summary
                .artists
                .iter()
                .filter(|credit| credit.role == ArtistRole::Primary)
            {
                let normalized_name = crate::release_matcher::normalized(&credit.name);
                if generic_artist_name(&normalized_name) {
                    continue;
                }
                let artist_id = source_by_key
                    .get(&(credit.tracker.to_ascii_lowercase(), credit.key.clone()))
                    .cloned()
                    .or_else(|| credit.canonical_id.map(|id| id.to_string()));
                if let Some(artist_id) = artist_id {
                    library_name_ids
                        .entry(normalized_name.clone())
                        .or_default()
                        .insert(artist_id.clone());
                    current_credits
                        .entry((source.release_id.clone(), normalized_name))
                        .or_default()
                        .entry(tracker.clone())
                        .or_default()
                        .insert(artist_id);
                }
            }
        }
        let relevant_artist_ids = current_credits
            .values()
            .flat_map(|tracker_ids| tracker_ids.values())
            .flatten()
            .cloned()
            .collect::<HashSet<_>>();
        let mut edges: Vec<(String, String, String)> = Vec::new();
        for ((release_id, normalized_name), tracker_ids) in current_credits {
            if tracker_ids.len() < 2 {
                continue;
            }
            let mut ids = tracker_ids.into_values().flatten().collect::<Vec<_>>();
            ids.sort();
            ids.dedup();
            for pair in ids.windows(2) {
                let canonical_names_match = pair.iter().all(|id| {
                    artist_by_id
                        .get(id)
                        .is_some_and(|artist| artist.normalized_name == normalized_name)
                });
                if canonical_names_match && eligible(&pair[0], &pair[1]) {
                    edges.push((
                        pair[0].clone(),
                        pair[1].clone(),
                        format!("shared release {release_id}"),
                    ));
                }
            }
        }

        let mut source_groups: HashMap<(&str, &str), Vec<&artist_source::Model>> = HashMap::new();
        for source in &sources {
            source_groups
                .entry((&source.tracker, &source.normalized_name))
                .or_default()
                .push(source);
        }
        for ((tracker, normalized_name), group) in source_groups {
            if generic_artist_name(normalized_name) {
                continue;
            }
            if !group
                .iter()
                .any(|source| relevant_artist_ids.contains(&source.canonical_artist_id))
            {
                continue;
            }
            let stable_ids = group
                .iter()
                .filter(|source| source.artist_id.is_some())
                .map(|source| source.canonical_artist_id.as_str())
                .collect::<HashSet<_>>();
            if stable_ids.len() != 1 {
                continue;
            }
            let stable_id = *stable_ids.iter().next().expect("one stable id");
            for fallback in group.iter().filter(|source| {
                source.artist_id.is_none() || source.source_key.starts_with("name:")
            }) {
                let canonical_names_match = [stable_id, fallback.canonical_artist_id.as_str()]
                    .iter()
                    .all(|id| {
                        artist_by_id
                            .get(*id)
                            .is_some_and(|artist| artist.normalized_name == normalized_name)
                    });
                if canonical_names_match && eligible(stable_id, &fallback.canonical_artist_id) {
                    edges.push((
                        stable_id.to_owned(),
                        fallback.canonical_artist_id.clone(),
                        format!("{tracker} stable source id promotion"),
                    ));
                }
            }
        }

        let mut parent = HashMap::<String, String>::new();
        let mut evidence = HashMap::<String, Vec<String>>::new();
        for (left, right, reason) in edges {
            union_strings(&mut parent, &left, &right);
            evidence.entry(left).or_default().push(reason.clone());
            evidence.entry(right).or_default().push(reason);
        }
        let mut groups: HashMap<String, Vec<String>> = HashMap::new();
        for id in parent.clone().keys() {
            let root = find_string_root(&mut parent, id);
            groups.entry(root).or_default().push(id.clone());
        }
        let credit_counts = credits
            .iter()
            .fold(HashMap::<&str, usize>::new(), |mut map, row| {
                *map.entry(&row.artist_id).or_default() += 1;
                map
            });
        let mut components = Vec::new();
        for mut member_ids in groups.into_values() {
            member_ids.sort();
            member_ids.dedup();
            if member_ids.len() < 2 {
                continue;
            }
            let blocked_by_rejection = member_ids.iter().enumerate().any(|(index, left)| {
                member_ids[index + 1..]
                    .iter()
                    .any(|right| rejected_pairs.contains(&ordered_uuid_strings(left, right)))
            });
            if blocked_by_rejection {
                continue;
            }
            let canonical_names = member_ids
                .iter()
                .filter_map(|id| artist_by_id.get(id).map(|artist| &artist.normalized_name))
                .collect::<HashSet<_>>();
            if canonical_names.len() != 1
                || canonical_names
                    .iter()
                    .next()
                    .is_none_or(|name| generic_artist_name(name))
            {
                continue;
            }
            member_ids.sort_by_key(|id| {
                let stable = sources_by_artist.get(id).map_or(0, |rows| {
                    rows.iter().filter(|row| row.artist_id.is_some()).count()
                });
                (
                    std::cmp::Reverse(stable),
                    std::cmp::Reverse(*credit_counts.get(id.as_str()).unwrap_or(&0)),
                    id.clone(),
                )
            });
            let target_id = Uuid::parse_str(&member_ids[0])?;
            let normalized_name =
                (*canonical_names.iter().next().expect("one canonical name")).clone();
            let mut reasons = member_ids
                .iter()
                .flat_map(|id| evidence.get(id).into_iter().flatten().cloned())
                .collect::<Vec<_>>();
            reasons.sort();
            reasons.dedup();
            components.push(ArtistRepairComponent {
                target_id,
                member_ids: member_ids
                    .into_iter()
                    .map(|id| Uuid::parse_str(&id))
                    .collect::<std::result::Result<_, _>>()?,
                normalized_name,
                evidence: reasons,
            });
        }
        components.sort_by_key(|component| component.target_id);

        let component_ids = components
            .iter()
            .flat_map(|component| component.member_ids.iter().map(Uuid::to_string))
            .collect::<HashSet<_>>();
        let ambiguous_groups = library_name_ids
            .iter()
            .filter(|(_, ids)| ids.len() > 1 && !ids.iter().all(|id| component_ids.contains(id)))
            .map(|(name, ids)| {
                let mut ids = ids.iter().cloned().collect::<Vec<_>>();
                ids.sort();
                (name.clone(), ids)
            })
            .collect::<Vec<_>>();
        let ambiguous_names = ambiguous_groups.len();
        for (normalized_name, ids) in &ambiguous_groups {
            for (index, left) in ids.iter().enumerate() {
                for right in &ids[index + 1..] {
                    let left = Uuid::parse_str(left)?;
                    let right = Uuid::parse_str(right)?;
                    if !self.match_pair_was_rejected("artist", left, right).await? {
                        self.put_match_candidate(
                            "artist",
                            left,
                            right,
                            0.80,
                            "pending",
                            &serde_json::json!({
                                "name": normalized_name,
                                "reason": "exact Library name without strong merge evidence"
                            }),
                        )
                        .await?;
                    }
                }
            }
        }
        let stale_release_snapshots = self.count_stale_release_snapshots().await?;
        let fingerprint_input = serde_json::to_vec(&(ARTIST_MATCHER_VERSION, &components))?;
        let fingerprint = hex::encode(Sha256::digest(fingerprint_input));
        let plan = CanonicalIdentityRepairPlan {
            matcher_version: ARTIST_MATCHER_VERSION,
            fingerprint,
            components,
            ambiguous_names,
            rejected_pairs: rejected_pairs.len(),
            stale_release_snapshots,
        };
        let now = Utc::now().to_rfc3339();
        let total = plan.components.len() as i64;
        if let Some(model) =
            canonical_backfill_state::Entity::find_by_id(CANONICAL_IDENTITY_REPAIR_KEY)
                .one(&self.connection)
                .await?
        {
            let mut active = model.into_active_model();
            active.state = Set("audit_ready".into());
            active.processed = Set(0);
            active.total = Set(total);
            active.last_error = Set(None);
            active.fingerprint = Set(Some(plan.fingerprint.clone()));
            active.details_json = Set(Some(serde_json::to_value(&plan)?));
            active.updated_at = Set(now);
            active.update(&self.connection).await?;
        } else {
            canonical_backfill_state::ActiveModel {
                key: Set(CANONICAL_IDENTITY_REPAIR_KEY.into()),
                state: Set("audit_ready".into()),
                processed: Set(0),
                total: Set(total),
                last_error: Set(None),
                fingerprint: Set(Some(plan.fingerprint.clone())),
                details_json: Set(Some(serde_json::to_value(&plan)?)),
                updated_at: Set(now),
            }
            .insert(&self.connection)
            .await?;
        }
        Ok(plan)
    }

    pub async fn apply_canonical_identity_repair(
        &self,
        fingerprint: &str,
        limit: usize,
    ) -> Result<usize> {
        let model = canonical_backfill_state::Entity::find_by_id(CANONICAL_IDENTITY_REPAIR_KEY)
            .one(&self.connection)
            .await?
            .context("canonical identity audit has not been run")?;
        anyhow::ensure!(
            model.fingerprint.as_deref() == Some(fingerprint),
            "audit fingerprint does not match"
        );
        let plan: CanonicalIdentityRepairPlan = serde_json::from_value(
            model
                .details_json
                .clone()
                .context("canonical identity audit has no plan")?,
        )?;
        anyhow::ensure!(
            plan.matcher_version == ARTIST_MATCHER_VERSION,
            "artist matcher version changed; run a new audit"
        );
        let start = usize::try_from(model.processed.max(0)).unwrap_or(0);
        let end = (start + limit.max(1)).min(plan.components.len());
        for component in &plan.components[start..end] {
            self.apply_artist_repair_component(component).await?;
        }
        if end == plan.components.len() {
            self.normalize_release_snapshots().await?;
        }
        let mut active = model.into_active_model();
        active.state = Set(if end == plan.components.len() {
            "complete"
        } else {
            "applying"
        }
        .into());
        active.processed = Set(end as i64);
        active.last_error = Set(None);
        active.updated_at = Set(Utc::now().to_rfc3339());
        active.update(&self.connection).await?;
        Ok(end - start)
    }

    pub async fn canonical_identity_repair_status(
        &self,
    ) -> Result<Option<CanonicalIdentityRepairStatus>> {
        let Some(model) =
            canonical_backfill_state::Entity::find_by_id(CANONICAL_IDENTITY_REPAIR_KEY)
                .one(&self.connection)
                .await?
        else {
            return Ok(None);
        };
        let plan = model
            .details_json
            .clone()
            .map(serde_json::from_value)
            .transpose()?;
        Ok(Some(CanonicalIdentityRepairStatus {
            state: model.state,
            processed: model.processed,
            total: model.total,
            remaining: (model.total - model.processed).max(0),
            fingerprint: model.fingerprint,
            last_error: model.last_error,
            plan,
        }))
    }

    async fn apply_artist_repair_component(&self, component: &ArtistRepairComponent) -> Result<()> {
        for (index, left) in component.member_ids.iter().enumerate() {
            for right in &component.member_ids[index + 1..] {
                let left = self.resolve_alias("artist", *left).await?;
                let right = self.resolve_alias("artist", *right).await?;
                if left != right {
                    anyhow::ensure!(
                        !self.match_pair_was_rejected("artist", left, right).await?,
                        "rejected artist match blocks automatic repair"
                    );
                }
            }
        }
        let target = self.resolve_alias("artist", component.target_id).await?;
        for member in &component.member_ids {
            let source = self.resolve_alias("artist", *member).await?;
            if source == target {
                continue;
            }
            let Some(source_artist) = canonical_artist::Entity::find_by_id(source.to_string())
                .one(&self.connection)
                .await?
            else {
                continue;
            };
            let Some(target_artist) = canonical_artist::Entity::find_by_id(target.to_string())
                .one(&self.connection)
                .await?
            else {
                anyhow::bail!("repair target {target} no longer exists")
            };
            anyhow::ensure!(
                source_artist.normalized_name == target_artist.normalized_name
                    && source_artist.normalized_name == component.normalized_name,
                "artist identity changed after audit"
            );
            anyhow::ensure!(
                source_artist
                    .overrides_json
                    .as_object()
                    .is_none_or(|v| v.is_empty())
                    && target_artist
                        .overrides_json
                        .as_object()
                        .is_none_or(|v| v.is_empty()),
                "manual artist override blocks automatic repair"
            );
            anyhow::ensure!(
                !self
                    .match_pair_was_rejected("artist", target, source)
                    .await?,
                "rejected artist match blocks automatic repair"
            );
            self.merge_artists(target, source).await?;
        }
        Ok(())
    }

    async fn count_stale_release_snapshots(&self) -> Result<usize> {
        let mut count = 0;
        for row in canonical_torrent::Entity::find()
            .all(&self.connection)
            .await?
        {
            let Some(release_id) = row.release_id.as_deref() else {
                continue;
            };
            let Ok(canonical) = serde_json::from_value::<CanonicalTorrent>(row.canonical_json)
            else {
                continue;
            };
            if canonical.release.id.map(|id| id.to_string()).as_deref() != Some(release_id) {
                count += 1;
            }
        }
        Ok(count)
    }

    async fn normalize_release_snapshots(&self) -> Result<()> {
        for row in canonical_torrent::Entity::find()
            .all(&self.connection)
            .await?
        {
            let Some(release_id) = row.release_id.as_deref() else {
                continue;
            };
            let release_id = Uuid::parse_str(release_id)?;
            let Ok(mut canonical) =
                serde_json::from_value::<CanonicalTorrent>(row.canonical_json.clone())
            else {
                continue;
            };
            if canonical.release.id == Some(release_id) {
                continue;
            }
            canonical.release.id = Some(release_id);
            let mut active = row.into_active_model();
            active.canonical_json = Set(serde_json::to_value(canonical)?);
            active.update(&self.connection).await?;
        }
        artist_source::Entity::update_many()
            .col_expr(
                artist_source::Column::MatcherVersion,
                Expr::value(ARTIST_MATCHER_VERSION),
            )
            .filter(artist_source::Column::MatcherVersion.lt(ARTIST_MATCHER_VERSION))
            .exec(&self.connection)
            .await?;
        Ok(())
    }

    pub async fn canonical_backfill_progress(&self) -> Result<CanonicalBackfillProgress> {
        if let Some(model) = canonical_backfill_state::Entity::find_by_id("canonical_identity")
            .one(&self.connection)
            .await?
        {
            return Ok(CanonicalBackfillProgress {
                state: model.state,
                processed: model.processed,
                total: model.total,
                remaining: (model.total - model.processed).max(0),
                last_error: model.last_error,
                identity_repair: self.canonical_identity_repair_status().await?,
            });
        }
        let total = canonical_torrent::Entity::find()
            .count(&self.connection)
            .await? as i64;
        let remaining = canonical_torrent::Entity::find()
            .filter(canonical_torrent::Column::ReleaseId.is_null())
            .count(&self.connection)
            .await? as i64;
        Ok(CanonicalBackfillProgress {
            state: if remaining == 0 {
                "complete"
            } else {
                "pending"
            }
            .into(),
            processed: total - remaining,
            total,
            remaining,
            last_error: None,
            identity_repair: self.canonical_identity_repair_status().await?,
        })
    }

    pub async fn get_canonical_artist(&self, id: Uuid) -> Result<Option<canonical_artist::Model>> {
        let id = self.resolve_alias("artist", id).await?;
        Ok(canonical_artist::Entity::find_by_id(id.to_string())
            .one(&self.connection)
            .await?)
    }

    pub async fn set_artist_overrides(&self, id: Uuid, overrides: Value) -> Result<bool> {
        let id = self.resolve_alias("artist", id).await?;
        let Some(model) = canonical_artist::Entity::find_by_id(id.to_string())
            .one(&self.connection)
            .await?
        else {
            return Ok(false);
        };
        if !overrides.is_object() {
            anyhow::bail!("artist metadata overrides must be a JSON object");
        }
        let name = overrides
            .get("name")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let artwork = overrides
            .get("artwork")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let mut active = model.into_active_model();
        if let Some(name) = name {
            active.name = Set(name.clone());
            active.normalized_name = Set(crate::release_matcher::normalized(&name));
        }
        if artwork.is_some() {
            active.artwork = Set(artwork);
        }
        active.overrides_json = Set(overrides);
        active.updated_at = Set(Utc::now().to_rfc3339());
        active.update(&self.connection).await?;
        Ok(true)
    }

    pub async fn artist_sources_for(&self, id: Uuid) -> Result<Vec<artist_source::Model>> {
        let id = self.resolve_alias("artist", id).await?;
        Ok(artist_source::Entity::find()
            .filter(artist_source::Column::CanonicalArtistId.eq(id.to_string()))
            .order_by_asc(artist_source::Column::Tracker)
            .all(&self.connection)
            .await?)
    }

    pub async fn list_match_candidates(
        &self,
        kind: Option<&str>,
        status: Option<&str>,
        limit: u64,
    ) -> Result<Vec<match_candidate::Model>> {
        let mut query = match_candidate::Entity::find();
        if let Some(kind) = kind {
            query = query.filter(match_candidate::Column::Kind.eq(kind));
        }
        if let Some(status) = status {
            query = query.filter(match_candidate::Column::Status.eq(status));
        }
        Ok(query
            .order_by_desc(match_candidate::Column::Score)
            .order_by_asc(match_candidate::Column::CreatedAt)
            .limit(limit.clamp(1, 500))
            .all(&self.connection)
            .await?)
    }

    pub async fn decide_match_candidate(&self, id: Uuid, accept: bool) -> Result<bool> {
        let Some(model) = match_candidate::Entity::find_by_id(id.to_string())
            .one(&self.connection)
            .await?
        else {
            return Ok(false);
        };
        if accept {
            let left = Uuid::parse_str(&model.left_id)?;
            let right = Uuid::parse_str(&model.right_id)?;
            match model.kind.as_str() {
                "release" => self.merge_releases(left, right).await?,
                "artist" => self.merge_artists(left, right).await?,
                _ => anyhow::bail!("unsupported match kind {}", model.kind),
            }
        }
        let mut active = model.into_active_model();
        active.status = Set(if accept {
            "accepted_manual"
        } else {
            "rejected"
        }
        .into());
        active.updated_at = Set(Utc::now().to_rfc3339());
        active.update(&self.connection).await?;
        Ok(true)
    }

    async fn merge_releases(&self, target: Uuid, source: Uuid) -> Result<()> {
        let target = self.resolve_alias("release", target).await?;
        let source = self.resolve_alias("release", source).await?;
        if target == source {
            return Ok(());
        }
        let source_rows = release_source::Entity::find()
            .filter(release_source::Column::ReleaseId.eq(source.to_string()))
            .all(&self.connection)
            .await?;
        for model in source_rows {
            let mut active = model.into_active_model();
            active.release_id = Set(target.to_string());
            active.update(&self.connection).await?;
        }
        canonical_torrent::Entity::update_many()
            .col_expr(
                canonical_torrent::Column::ReleaseId,
                sea_orm::sea_query::Expr::value(Some(target.to_string())),
            )
            .filter(canonical_torrent::Column::ReleaseId.eq(source.to_string()))
            .exec(&self.connection)
            .await?;
        download_release_link::Entity::update_many()
            .col_expr(
                download_release_link::Column::ReleaseId,
                sea_orm::sea_query::Expr::value(Some(target.to_string())),
            )
            .filter(download_release_link::Column::ReleaseId.eq(source.to_string()))
            .exec(&self.connection)
            .await?;
        let credits = canonical_release_credit::Entity::find()
            .filter(canonical_release_credit::Column::ReleaseId.eq(source.to_string()))
            .all(&self.connection)
            .await?;
        for credit in credits {
            let target_key = (
                target.to_string(),
                credit.artist_id.clone(),
                credit.role.clone(),
            );
            if canonical_release_credit::Entity::find_by_id(target_key.clone())
                .one(&self.connection)
                .await?
                .is_none()
            {
                canonical_release_credit::ActiveModel {
                    release_id: Set(target_key.0),
                    artist_id: Set(target_key.1),
                    role: Set(target_key.2),
                    source_count: Set(credit.source_count),
                }
                .insert(&self.connection)
                .await?;
            }
            credit.delete(&self.connection).await?;
        }
        self.put_alias("release", source, target).await?;
        canonical_release::Entity::delete_by_id(source.to_string())
            .exec(&self.connection)
            .await?;
        self.rebuild_release_metadata(target).await?;
        self.reconcile_release_artist_identities(target).await
    }

    async fn reconcile_release_artist_identities(&self, release_id: Uuid) -> Result<()> {
        let release_sources = release_source::Entity::find()
            .filter(release_source::Column::ReleaseId.eq(release_id.to_string()))
            .all(&self.connection)
            .await?;
        let all_sources = artist_source::Entity::find().all(&self.connection).await?;
        let source_by_key = all_sources
            .iter()
            .map(|source| {
                (
                    (
                        source.tracker.to_ascii_lowercase(),
                        source.source_key.clone(),
                    ),
                    source.canonical_artist_id.clone(),
                )
            })
            .collect::<HashMap<_, _>>();
        let mut groups: HashMap<String, HashMap<String, HashSet<Uuid>>> = HashMap::new();
        for source in release_sources {
            let tracker = source.tracker.to_ascii_lowercase();
            let Ok(summary) = serde_json::from_value::<ReleaseSummary>(source.source_json) else {
                continue;
            };
            for credit in summary
                .artists
                .iter()
                .filter(|credit| credit.role == ArtistRole::Primary)
            {
                let normalized_name = crate::release_matcher::normalized(&credit.name);
                if generic_artist_name(&normalized_name) {
                    continue;
                }
                let artist_id = source_by_key
                    .get(&(credit.tracker.to_ascii_lowercase(), credit.key.clone()))
                    .map(String::as_str)
                    .map(Uuid::parse_str)
                    .transpose()?
                    .or(credit.canonical_id);
                if let Some(artist_id) = artist_id {
                    groups
                        .entry(normalized_name)
                        .or_default()
                        .entry(tracker.clone())
                        .or_default()
                        .insert(artist_id);
                }
            }
        }
        for (normalized_name, tracker_ids) in groups {
            if tracker_ids.len() < 2 {
                continue;
            }
            let mut ids = tracker_ids.into_values().flatten().collect::<Vec<_>>();
            ids.sort();
            ids.dedup();
            if ids.len() < 2 {
                continue;
            }
            let mut ranked = Vec::new();
            for id in ids.iter().copied() {
                let sources = all_sources
                    .iter()
                    .filter(|source| source.canonical_artist_id == id.to_string())
                    .collect::<Vec<_>>();
                ranked.push((
                    std::cmp::Reverse(
                        sources
                            .iter()
                            .filter(|source| source.artist_id.is_some())
                            .count(),
                    ),
                    id,
                ));
            }
            ranked.sort();
            let target = ranked[0].1;
            for (_, source) in ranked.iter().copied().skip(1) {
                let Some(source_artist) = canonical_artist::Entity::find_by_id(source.to_string())
                    .one(&self.connection)
                    .await?
                else {
                    continue;
                };
                let Some(target_artist) = canonical_artist::Entity::find_by_id(target.to_string())
                    .one(&self.connection)
                    .await?
                else {
                    break;
                };
                if source_artist.normalized_name != normalized_name
                    || target_artist.normalized_name != normalized_name
                    || !source_artist
                        .overrides_json
                        .as_object()
                        .is_none_or(|v| v.is_empty())
                    || !target_artist
                        .overrides_json
                        .as_object()
                        .is_none_or(|v| v.is_empty())
                    || self
                        .match_pair_was_rejected("artist", target, source)
                        .await?
                {
                    continue;
                }
                self.put_match_candidate(
                    "artist",
                    target,
                    source,
                    1.0,
                    "accepted_auto",
                    &serde_json::json!({ "releaseId": release_id, "reason": "shared canonical release" }),
                )
                .await?;
                self.merge_artists(target, source).await?;
            }
        }
        Ok(())
    }

    async fn merge_artists(&self, target: Uuid, source: Uuid) -> Result<()> {
        let target = self.resolve_alias("artist", target).await?;
        let source = self.resolve_alias("artist", source).await?;
        if target == source {
            return Ok(());
        }
        let transaction = self.begin_write().await?;
        let source_rows = artist_source::Entity::find()
            .filter(artist_source::Column::CanonicalArtistId.eq(source.to_string()))
            .all(&transaction)
            .await?;
        for model in source_rows {
            let mut active = model.into_active_model();
            active.canonical_artist_id = Set(target.to_string());
            active.matcher_version = Set(ARTIST_MATCHER_VERSION);
            active.update(&transaction).await?;
        }
        let credits = canonical_release_credit::Entity::find()
            .filter(canonical_release_credit::Column::ArtistId.eq(source.to_string()))
            .all(&transaction)
            .await?;
        let affected_releases = credits
            .iter()
            .filter_map(|credit| Uuid::parse_str(&credit.release_id).ok())
            .collect::<HashSet<_>>();
        for credit in credits {
            let target_key = (
                credit.release_id.clone(),
                target.to_string(),
                credit.role.clone(),
            );
            if let Some(existing) = canonical_release_credit::Entity::find_by_id(target_key.clone())
                .one(&transaction)
                .await?
            {
                let mut active = existing.into_active_model();
                active.source_count =
                    Set(active.source_count.take().unwrap_or_default() + credit.source_count);
                active.update(&transaction).await?;
            } else {
                canonical_release_credit::ActiveModel {
                    release_id: Set(target_key.0),
                    artist_id: Set(target_key.1),
                    role: Set(target_key.2),
                    source_count: Set(credit.source_count),
                }
                .insert(&transaction)
                .await?;
            }
            credit.delete(&transaction).await?;
        }
        let release_ids = affected_releases
            .iter()
            .map(Uuid::to_string)
            .collect::<Vec<_>>();
        let source_models = if release_ids.is_empty() {
            Vec::new()
        } else {
            release_source::Entity::find()
                .filter(release_source::Column::ReleaseId.is_in(release_ids))
                .all(&transaction)
                .await?
        };
        for model in source_models {
            let Ok(mut summary) =
                serde_json::from_value::<ReleaseSummary>(model.source_json.clone())
            else {
                continue;
            };
            let mut changed = false;
            for credit in &mut summary.artists {
                if credit.canonical_id == Some(source) {
                    credit.canonical_id = Some(target);
                    changed = true;
                }
            }
            if changed {
                let mut active = model.into_active_model();
                active.source_json = Set(serde_json::to_value(summary)?);
                active.update(&transaction).await?;
            }
        }
        if canonical_alias::Entity::find_by_id(("artist".to_owned(), source.to_string()))
            .one(&transaction)
            .await?
            .is_none()
        {
            canonical_alias::ActiveModel {
                kind: Set("artist".into()),
                alias_id: Set(source.to_string()),
                target_id: Set(target.to_string()),
                created_at: Set(Utc::now().to_rfc3339()),
            }
            .insert(&transaction)
            .await?;
        }
        let candidates = match_candidate::Entity::find()
            .filter(match_candidate::Column::Kind.eq("artist"))
            .filter(
                Condition::any()
                    .add(match_candidate::Column::LeftId.eq(source.to_string()))
                    .add(match_candidate::Column::RightId.eq(source.to_string())),
            )
            .all(&transaction)
            .await?;
        for candidate in candidates {
            if candidate.status == "rejected" {
                continue;
            }
            let other_id = if candidate.left_id == source.to_string() {
                &candidate.right_id
            } else {
                &candidate.left_id
            };
            if other_id != &target.to_string() {
                continue;
            }
            let mut active = candidate.into_active_model();
            active.status = Set("accepted_auto".into());
            active.updated_at = Set(Utc::now().to_rfc3339());
            active.update(&transaction).await?;
        }
        canonical_artist::Entity::delete_by_id(source.to_string())
            .exec(&transaction)
            .await?;
        transaction.commit().await?;
        for release_id in affected_releases {
            self.rebuild_release_metadata(release_id).await?;
        }
        Ok(())
    }

    async fn put_alias(&self, kind: &str, alias: Uuid, target: Uuid) -> Result<()> {
        if canonical_alias::Entity::find_by_id((kind.to_owned(), alias.to_string()))
            .one(&self.connection)
            .await?
            .is_none()
        {
            canonical_alias::ActiveModel {
                kind: Set(kind.to_owned()),
                alias_id: Set(alias.to_string()),
                target_id: Set(target.to_string()),
                created_at: Set(Utc::now().to_rfc3339()),
            }
            .insert(&self.connection)
            .await?;
        }
        Ok(())
    }

    async fn resolve_alias(&self, kind: &str, mut id: Uuid) -> Result<Uuid> {
        for _ in 0..8 {
            let Some(alias) =
                canonical_alias::Entity::find_by_id((kind.to_owned(), id.to_string()))
                    .one(&self.connection)
                    .await?
            else {
                return Ok(id);
            };
            id = Uuid::parse_str(&alias.target_id)?;
        }
        anyhow::bail!("canonical alias chain is too deep")
    }

    async fn replace_release_artists(&self, canonical: &CanonicalTorrent) -> Result<()> {
        if canonical.release.artists.is_empty() {
            return Ok(());
        }
        let transaction = self.begin_write().await?;
        canonical_release_artist::Entity::delete_many()
            .filter(canonical_release_artist::Column::Tracker.eq(&canonical.release.tracker))
            .filter(canonical_release_artist::Column::GroupId.eq(canonical.release.group_id))
            .exec(&transaction)
            .await?;
        for artist in &canonical.release.artists {
            canonical_release_artist::ActiveModel {
                tracker: Set(canonical.release.tracker.clone()),
                group_id: Set(canonical.release.group_id),
                artist_key: Set(artist.key.clone()),
                role: Set(match artist.role {
                    crate::model::ArtistRole::Primary => "primary",
                    crate::model::ArtistRole::Guest => "guest",
                }
                .into()),
                artist_id: Set(artist.artist_id),
                name: Set(artist.name.clone()),
                sort_name: Set(artist_sort_name(&artist.name)),
                source: Set(match artist.source {
                    ArtistCreditSource::Structured => "structured",
                    ArtistCreditSource::DisplayFallback => "display_fallback",
                }
                .into()),
            }
            .insert(&transaction)
            .await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    pub async fn get_canonical(
        &self,
        tracker: &str,
        torrent_id: i64,
    ) -> Result<Option<Cached<CanonicalTorrent>>> {
        canonical_torrent::Entity::find_by_id((tracker.to_owned(), torrent_id))
            .one(&self.connection)
            .await?
            .map(canonical_from_model)
            .transpose()
    }

    #[allow(dead_code)]
    pub async fn list_canonical_for_tracker(&self, tracker: &str) -> Result<Vec<CanonicalTorrent>> {
        canonical_torrent::Entity::find()
            .filter(canonical_torrent::Column::Tracker.eq(tracker))
            .all(&self.connection)
            .await?
            .into_iter()
            .map(|model| serde_json::from_value(model.canonical_json).map_err(Into::into))
            .collect()
    }

    #[allow(dead_code)]
    pub async fn observe_download(
        &self,
        live: &LiveDownloadStatus,
        announce_host: Option<&str>,
        tracker: Option<&str>,
        plex_target: Option<&PlexScanTarget>,
    ) -> Result<()> {
        self.observe_downloads(&[DownloadObservation {
            torrent_name: None,
            live: live.clone(),
            announce_host: announce_host.map(str::to_owned),
            tracker: tracker.map(str::to_owned),
            plex_target: plex_target.cloned(),
        }])
        .await
    }

    pub async fn observe_downloads(&self, observations: &[DownloadObservation]) -> Result<()> {
        let batch_count = observations.len().div_ceil(DOWNLOAD_WRITE_BATCH_SIZE);
        for (batch_index, batch) in observations.chunks(DOWNLOAD_WRITE_BATCH_SIZE).enumerate() {
            let transaction = self.begin_write().await?;
            for observation in batch {
                self.observe_download_on(&transaction, observation).await?;
            }
            transaction.commit().await?;
            if batch_index + 1 < batch_count {
                tokio::task::yield_now().await;
            }
        }
        Ok(())
    }

    pub async fn live_downloads_by_hashes(
        &self,
        hashes: &[String],
    ) -> Result<HashMap<String, Vec<LiveDownloadStatus>>> {
        if hashes.is_empty() {
            return Ok(HashMap::new());
        }
        let models = download_release_link::Entity::find()
            .filter(download_release_link::Column::Present.eq(true))
            .filter(
                download_release_link::Column::InfoHash
                    .is_in(hashes.iter().map(|hash| hash.to_ascii_lowercase())),
            )
            .all(&self.connection)
            .await?;
        let mut result = HashMap::new();
        for model in models {
            let Some(value) = model.observed_json else {
                continue;
            };
            let live: LiveDownloadStatus = serde_json::from_value(value)?;
            result
                .entry(model.info_hash.to_ascii_lowercase())
                .or_insert_with(Vec::new)
                .push(live);
        }
        Ok(result)
    }

    async fn observe_download_on<C: ConnectionTrait>(
        &self,
        transaction: &C,
        observation: &DownloadObservation,
    ) -> Result<()> {
        let live = &observation.live;
        let torrent_name = observation
            .torrent_name
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty());
        let announce_host = observation.announce_host.as_deref();
        let tracker = observation.tracker.as_deref();
        let plex_target = observation.plex_target.as_ref();
        let now_value = Utc::now();
        let now = now_value.to_rfc3339();
        let completed_at =
            (live.progress >= 1.0).then(|| live.completed_at.unwrap_or(now_value).to_rfc3339());
        let hash = live.info_hash.to_ascii_lowercase();
        let state = if tracker.is_some() {
            "pending"
        } else {
            "unconfigured"
        };
        let should_resolve;
        let reactivate_resolution;
        let newly_completed;
        let import_changed;
        let link = if let Some(model) =
            download_release_link::Entity::find_by_id((live.client.clone(), hash.clone()))
                .one(transaction)
                .await?
        {
            let linked = model.resolution_state == "linked";
            let tracker_changed = model.tracker.as_deref() != tracker;
            let release_level_match =
                linked && (model.group_id.is_none() || model.torrent_id.is_none());
            reactivate_resolution = release_level_match;
            let retry_due = model
                .next_retry_at
                .as_deref()
                .is_none_or(|value| parse_timestamp(value).is_ok_and(|value| value <= now_value));
            should_resolve = tracker.is_some()
                && (tracker_changed
                    || release_level_match
                    || (model.resolution_state == "pending" && retry_due));
            let has_library_added_at = model.library_added_at.is_some();
            let has_completed_at = model.completed_at.is_some();
            newly_completed = !has_completed_at && completed_at.is_some();
            let client_added_at = live
                .added_at
                .map(|value| value.to_rfc3339())
                .or_else(|| model.client_added_at.clone());
            import_changed = newly_completed
                || !model.present
                || tracker_changed
                || torrent_name.is_some_and(|name| model.torrent_name.as_deref() != Some(name));
            let mut active = model.into_active_model();
            active.announce_host = Set(announce_host.map(str::to_owned));
            if let Some(torrent_name) = torrent_name {
                active.torrent_name = Set(Some(torrent_name.chars().take(500).collect()));
            }
            if !linked {
                active.tracker = Set(tracker.map(str::to_owned));
                if tracker_changed {
                    active.resolution_state = Set(state.into());
                }
                active.updated_at = Set(now.clone());
            }
            active.last_seen_at = Set(now);
            active.observed_json = Set(Some(serde_json::to_value(live)?));
            active.observed_at = Set(Some(now_value.to_rfc3339()));
            active.client_added_at = Set(client_added_at);
            active.present = Set(true);
            active.missing_since = Set(None);
            if !has_library_added_at && completed_at.is_some() {
                active.library_added_at = Set(completed_at.clone());
            }
            if !has_completed_at && completed_at.is_some() {
                active.completed_at = Set(completed_at);
            }
            active.update(transaction).await?
        } else {
            import_changed = true;
            reactivate_resolution = false;
            newly_completed = completed_at.is_some();
            should_resolve = tracker.is_some();
            download_release_link::ActiveModel {
                client: Set(live.client.clone()),
                info_hash: Set(hash.clone()),
                announce_host: Set(announce_host.map(str::to_owned)),
                torrent_name: Set(torrent_name.map(|value| value.chars().take(500).collect())),
                tracker: Set(tracker.map(str::to_owned)),
                group_id: Set(None),
                torrent_id: Set(None),
                release_id: Set(None),
                resolution_state: Set(state.into()),
                attempts: Set(0),
                next_retry_at: Set(None),
                error_code: Set(None),
                error_message: Set(None),
                first_seen_at: Set(now.clone()),
                last_seen_at: Set(now.clone()),
                updated_at: Set(now),
                present: Set(true),
                missing_since: Set(None),
                library_added_at: Set(completed_at.clone()),
                completed_at: Set(completed_at),
                observed_json: Set(Some(serde_json::to_value(live)?)),
                observed_at: Set(Some(now_value.to_rfc3339())),
                client_added_at: Set(live.added_at.map(|value| value.to_rfc3339())),
            }
            .insert(transaction)
            .await?
        };
        if import_changed {
            self.sync_import_link_on(transaction, link).await?;
        }
        if should_resolve && let Some(tracker) = tracker {
            let key = format!("resolve-hash:{}:{hash}:v3", tracker.to_ascii_lowercase());
            if reactivate_resolution {
                self.reactivate_completed_background_job_on(transaction, &key)
                    .await?;
            }
            self.enqueue_background_job_on(
                transaction,
                EnqueueBackgroundJob {
                    deduplication_key: &key,
                    kind: "resolve_download_hash",
                    payload: serde_json::json!({ "tracker": tracker, "infoHash": hash }),
                    provider_id: Some(format!("tracker:{tracker}")),
                    lane: "sync",
                    priority: 20,
                    max_attempts: 8,
                    next_run_at: None,
                    parent_id: None,
                    recurring_interval_seconds: None,
                },
            )
            .await?;
        }
        if newly_completed && let Some(target) = plex_target {
            self.enqueue_plex_scan_on(transaction, target, now_value)
                .await?;
        }
        Ok(())
    }

    pub async fn seed_download_link(
        &self,
        client: &str,
        info_hash: &str,
        tracker: &str,
        group_id: Option<i64>,
        torrent_id: i64,
        linked: bool,
    ) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let hash = info_hash.to_ascii_lowercase();
        let release_id = match group_id {
            Some(group_id) => self
                .release_id_for_source(tracker, group_id)
                .await?
                .map(|id| id.to_string()),
            None => None,
        };
        if let Some(model) =
            download_release_link::Entity::find_by_id((client.to_owned(), hash.clone()))
                .one(&self.connection)
                .await?
        {
            let mut active = model.into_active_model();
            active.tracker = Set(Some(tracker.into()));
            active.group_id = Set(group_id);
            active.torrent_id = Set(Some(torrent_id));
            active.release_id = Set(release_id.clone());
            active.resolution_state = Set(if linked { "linked" } else { "pending" }.into());
            active.next_retry_at = Set(None);
            active.error_code = Set(None);
            active.error_message = Set(None);
            active.last_seen_at = Set(now.clone());
            active.updated_at = Set(now);
            active.update(&self.connection).await?;
        } else {
            download_release_link::ActiveModel {
                client: Set(client.into()),
                info_hash: Set(hash),
                announce_host: Set(None),
                torrent_name: Set(None),
                tracker: Set(Some(tracker.into())),
                group_id: Set(group_id),
                torrent_id: Set(Some(torrent_id)),
                release_id: Set(release_id),
                resolution_state: Set(if linked { "linked" } else { "pending" }.into()),
                attempts: Set(0),
                next_retry_at: Set(None),
                error_code: Set(None),
                error_message: Set(None),
                first_seen_at: Set(now.clone()),
                last_seen_at: Set(now.clone()),
                updated_at: Set(now),
                present: Set(true),
                missing_since: Set(None),
                library_added_at: Set(None),
                completed_at: Set(None),
                observed_json: Set(None),
                observed_at: Set(None),
                client_added_at: Set(None),
            }
            .insert(&self.connection)
            .await?;
        }
        Ok(())
    }

    pub async fn due_links(&self, limit: i64) -> Result<Vec<DownloadReleaseLink>> {
        let now = Utc::now().to_rfc3339();
        let models = download_release_link::Entity::find()
            .filter(download_release_link::Column::Tracker.is_not_null())
            .filter(download_release_link::Column::ResolutionState.eq("pending"))
            .filter(
                Condition::any()
                    .add(download_release_link::Column::NextRetryAt.is_null())
                    .add(download_release_link::Column::NextRetryAt.lte(now)),
            )
            .order_by_asc(download_release_link::Column::UpdatedAt)
            .limit(limit.max(0) as u64)
            .all(&self.connection)
            .await?;
        Ok(models.into_iter().map(link_from_model).collect())
    }

    pub async fn links_for_tracker_hash(
        &self,
        tracker: &str,
        info_hash: &str,
    ) -> Result<Vec<DownloadReleaseLink>> {
        Ok(download_release_link::Entity::find()
            .filter(download_release_link::Column::Tracker.eq(tracker))
            .filter(download_release_link::Column::InfoHash.eq(info_hash.to_ascii_lowercase()))
            .filter(
                Condition::any()
                    .add(download_release_link::Column::ResolutionState.is_in([
                        "pending",
                        "resolving",
                        "failed",
                    ]))
                    .add(
                        Condition::all()
                            .add(download_release_link::Column::ResolutionState.eq("linked"))
                            .add(
                                Condition::any()
                                    .add(download_release_link::Column::GroupId.is_null())
                                    .add(download_release_link::Column::TorrentId.is_null()),
                            ),
                    ),
            )
            .all(&self.connection)
            .await?
            .into_iter()
            .map(link_from_model)
            .collect())
    }

    pub async fn list_match_candidates_for_library(
        &self,
        kind: Option<&str>,
        status: Option<&str>,
        limit: u64,
        release_ids: &[String],
        artist_ids: &[String],
    ) -> Result<Vec<match_candidate::Model>> {
        if release_ids.is_empty() && artist_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut query = match_candidate::Entity::find();
        if let Some(kind) = kind {
            query = query.filter(match_candidate::Column::Kind.eq(kind));
        }
        if let Some(status) = status {
            query = query.filter(match_candidate::Column::Status.eq(status));
        }
        let mut scope = Condition::any();
        if !release_ids.is_empty() {
            scope = scope.add(
                Condition::all()
                    .add(match_candidate::Column::Kind.eq("release"))
                    .add(
                        Condition::any()
                            .add(match_candidate::Column::LeftId.is_in(release_ids.to_vec()))
                            .add(match_candidate::Column::RightId.is_in(release_ids.to_vec())),
                    ),
            );
        }
        if !artist_ids.is_empty() {
            scope = scope.add(
                Condition::all()
                    .add(match_candidate::Column::Kind.eq("artist"))
                    .add(
                        Condition::any()
                            .add(match_candidate::Column::LeftId.is_in(artist_ids.to_vec()))
                            .add(match_candidate::Column::RightId.is_in(artist_ids.to_vec())),
                    ),
            );
        }
        Ok(query
            .filter(scope)
            .order_by_desc(match_candidate::Column::Score)
            .order_by_asc(match_candidate::Column::CreatedAt)
            .limit(limit.clamp(1, 500))
            .all(&self.connection)
            .await?)
    }

    pub async fn unregistered_downloads(&self) -> Result<Vec<DownloadReleaseLink>> {
        Ok(download_release_link::Entity::find()
            .filter(download_release_link::Column::Present.eq(true))
            .filter(download_release_link::Column::LibraryAddedAt.is_not_null())
            .filter(download_release_link::Column::ErrorCode.eq("torrent_unregistered"))
            .filter(download_release_link::Column::TorrentName.is_not_null())
            .order_by_desc(download_release_link::Column::ClientAddedAt)
            .order_by_asc(download_release_link::Column::Client)
            .order_by_asc(download_release_link::Column::InfoHash)
            .all(&self.connection)
            .await?
            .into_iter()
            .map(link_from_model)
            .collect())
    }

    pub async fn next_download_for_automatic_match(
        &self,
        matcher_version: i32,
    ) -> Result<Option<DownloadReleaseLink>> {
        let error_prefix = format!("automatic_match_v{matcher_version}_");
        let now = Utc::now();
        let models = download_release_link::Entity::find()
            .filter(download_release_link::Column::Present.eq(true))
            .filter(download_release_link::Column::ReleaseId.is_null())
            .filter(download_release_link::Column::TorrentName.is_not_null())
            .filter(download_release_link::Column::ResolutionState.eq("unconfigured"))
            .order_by_asc(download_release_link::Column::UpdatedAt)
            .all(&self.connection)
            .await?;
        Ok(models
            .into_iter()
            .find(|model| {
                model
                    .error_code
                    .as_deref()
                    .is_none_or(|code| !code.starts_with(&error_prefix))
                    || model
                        .next_retry_at
                        .as_deref()
                        .and_then(|value| parse_timestamp(value).ok())
                        .is_some_and(|retry_at| retry_at <= now)
            })
            .map(link_from_model))
    }

    pub async fn list_release_summaries(&self) -> Result<Vec<ReleaseSummary>> {
        canonical_release::Entity::find()
            .all(&self.connection)
            .await?
            .into_iter()
            .map(|model| {
                let id = Uuid::parse_str(&model.id)?;
                let mut summary: ReleaseSummary = serde_json::from_value(model.metadata_json)?;
                summary.id = Some(id);
                Ok(summary)
            })
            .collect()
    }

    pub async fn set_automatic_release_match(
        &self,
        client: &str,
        info_hash: &str,
        release_id: Uuid,
        tracker_hint: Option<&str>,
    ) -> Result<()> {
        let Some(model) = download_release_link::Entity::find_by_id((
            client.to_owned(),
            info_hash.to_ascii_lowercase(),
        ))
        .one(&self.connection)
        .await?
        else {
            return Ok(());
        };
        let mut active = model.into_active_model();
        if let Some(tracker) = tracker_hint {
            active.tracker = Set(Some(tracker.to_owned()));
        }
        active.release_id = Set(Some(release_id.to_string()));
        active.resolution_state = Set("linked".into());
        active.attempts = Set(0);
        active.next_retry_at = Set(None);
        active.error_code = Set(None);
        active.error_message = Set(None);
        active.updated_at = Set(Utc::now().to_rfc3339());
        active.update(&self.connection).await?;
        Ok(())
    }

    pub async fn set_automatic_match_review(
        &self,
        client: &str,
        info_hash: &str,
        matcher_version: i32,
        outcome: &str,
        message: &str,
    ) -> Result<()> {
        let Some(model) = download_release_link::Entity::find_by_id((
            client.to_owned(),
            info_hash.to_ascii_lowercase(),
        ))
        .one(&self.connection)
        .await?
        else {
            return Ok(());
        };
        if model.release_id.is_some() {
            return Ok(());
        }
        let mut active = model.into_active_model();
        let retry_at = Utc::now() + chrono::Duration::days(7);
        active.error_code = Set(Some(format!(
            "automatic_match_v{matcher_version}_{outcome}"
        )));
        active.error_message = Set(Some(message.chars().take(500).collect()));
        active.next_retry_at = Set(Some(retry_at.to_rfc3339()));
        active.updated_at = Set(Utc::now().to_rfc3339());
        active.update(&self.connection).await?;
        Ok(())
    }

    pub async fn recover_resolving_links(&self) -> Result<()> {
        let models = download_release_link::Entity::find()
            .filter(download_release_link::Column::ResolutionState.eq("resolving"))
            .all(&self.connection)
            .await?;
        for model in models {
            let mut active = model.into_active_model();
            active.resolution_state = Set("pending".into());
            active.next_retry_at = Set(None);
            active.updated_at = Set(Utc::now().to_rfc3339());
            active.update(&self.connection).await?;
        }
        Ok(())
    }

    pub async fn client_scan_time(&self, client: &str) -> Result<Option<DateTime<Utc>>> {
        download_client_scan::Entity::find_by_id(client)
            .one(&self.connection)
            .await?
            .map(|row| parse_timestamp(&row.last_successful_at))
            .transpose()
    }

    #[cfg(test)]
    pub async fn complete_client_scan(
        &self,
        client: &str,
        scan_started_at: DateTime<Utc>,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        self.complete_client_scan_on(&transaction, client, scan_started_at, None)
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn complete_client_scan_on(
        &self,
        transaction: &DatabaseTransaction,
        client: &str,
        scan_started_at: DateTime<Utc>,
        generation: Option<&str>,
    ) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        loop {
            let mut stale = download_release_link::Entity::find()
                .filter(download_release_link::Column::Client.eq(client))
                .filter(download_release_link::Column::Present.eq(true))
                .filter(download_release_link::Column::LastSeenAt.lt(scan_started_at.to_rfc3339()))
                .order_by_asc(download_release_link::Column::InfoHash)
                .limit(250);
            if let Some(generation) = generation {
                stale = stale.filter(Expr::cust_with_values(
                    "NOT EXISTS (SELECT 1 FROM client_inventory_members member
                       WHERE member.client = download_release_links.client
                         AND member.generation = ?
                         AND member.info_hash = download_release_links.info_hash)",
                    [generation],
                ));
            }
            let stale = stale.all(transaction).await?;
            if stale.is_empty() {
                break;
            }
            for model in stale {
                self.mark_download_link_missing_on(transaction, model, &now)
                    .await?;
            }
        }
        download_client_scan::Entity::insert(download_client_scan::ActiveModel {
            client: Set(client.into()),
            last_successful_at: Set(now),
        })
        .on_conflict(
            OnConflict::column(download_client_scan::Column::Client)
                .update_column(download_client_scan::Column::LastSuccessfulAt)
                .to_owned(),
        )
        .exec(transaction)
        .await?;
        Ok(())
    }

    pub async fn set_link_resolving(&self, client: &str, info_hash: &str) -> Result<()> {
        let transaction = self.begin_write().await?;
        if let Some(model) =
            download_release_link::Entity::find_by_id((client.to_owned(), info_hash.to_owned()))
                .one(&transaction)
                .await?
            && model.resolution_state != "linked"
        {
            let mut active = model.into_active_model();
            active.resolution_state = Set("resolving".into());
            active.updated_at = Set(Utc::now().to_rfc3339());
            let link = active.update(&transaction).await?;
            self.sync_import_link_on(&transaction, link).await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    pub async fn set_linked(
        &self,
        client: &str,
        info_hash: &str,
        canonical: &CanonicalTorrent,
    ) -> Result<()> {
        let release_id = match canonical.release.id {
            Some(id) => Some(id.to_string()),
            None => self
                .release_id_for_source(&canonical.release.tracker, canonical.release.group_id)
                .await?
                .map(|id| id.to_string()),
        };
        let transaction = self.begin_write().await?;
        if let Some(model) =
            download_release_link::Entity::find_by_id((client.to_owned(), info_hash.to_owned()))
                .one(&transaction)
                .await?
        {
            let mut active = model.into_active_model();
            active.tracker = Set(Some(canonical.release.tracker.clone()));
            active.group_id = Set(Some(canonical.release.group_id));
            active.torrent_id = Set(Some(canonical.variant.torrent_id));
            active.release_id = Set(release_id);
            active.resolution_state = Set("linked".into());
            active.next_retry_at = Set(None);
            active.error_code = Set(None);
            active.error_message = Set(None);
            active.updated_at = Set(Utc::now().to_rfc3339());
            let link = active.update(&transaction).await?;
            self.sync_import_link_on(&transaction, link).await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    pub async fn set_link_failure(
        &self,
        client: &str,
        info_hash: &str,
        not_found: bool,
        error_code: &str,
        message: &str,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        let model =
            download_release_link::Entity::find_by_id((client.to_owned(), info_hash.to_owned()))
                .one(&transaction)
                .await?
                .context("download release link disappeared while recording failure")?;
        let delay =
            chrono::Duration::seconds((30_i64 * (1_i64 << model.attempts.min(7))).min(3600));
        let attempts = model.attempts;
        let mut active = model.into_active_model();
        active.resolution_state = Set(if not_found { "not_found" } else { "failed" }.into());
        active.attempts = Set(if not_found { attempts } else { attempts + 1 });
        active.next_retry_at = Set((!not_found).then(|| (Utc::now() + delay).to_rfc3339()));
        active.error_code = Set(Some(error_code.into()));
        active.error_message = Set(Some(message.chars().take(500).collect()));
        active.updated_at = Set(Utc::now().to_rfc3339());
        let link = active.update(&transaction).await?;
        self.sync_import_link_on(&transaction, link).await?;
        transaction.commit().await?;
        Ok(())
    }

    pub async fn defer_link_resolution(
        &self,
        client: &str,
        info_hash: &str,
        message: &str,
    ) -> Result<()> {
        let transaction = self.begin_write().await?;
        if let Some(model) =
            download_release_link::Entity::find_by_id((client.to_owned(), info_hash.to_owned()))
                .one(&transaction)
                .await?
            && model.resolution_state != "linked"
        {
            let mut active = model.into_active_model();
            active.resolution_state = Set("pending".into());
            active.next_retry_at = Set(None);
            active.error_code = Set(Some("provider_wait".into()));
            active.error_message = Set(Some(message.chars().take(500).collect()));
            active.updated_at = Set(Utc::now().to_rfc3339());
            let link = active.update(&transaction).await?;
            self.sync_import_link_on(&transaction, link).await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    pub async fn defer_track_index(
        &self,
        tracker: &str,
        group_id: i64,
        message: &str,
    ) -> Result<()> {
        if let Some(model) = release_track_index::Entity::find_by_id((tracker.to_owned(), group_id))
            .one(&self.connection)
            .await?
        {
            let mut active = model.into_active_model();
            active.state = Set("pending".into());
            active.next_retry_at = Set(None);
            active.error_message = Set(Some(message.chars().take(500).collect()));
            active.updated_at = Set(Utc::now().to_rfc3339());
            active.update(&self.connection).await?;
        }
        Ok(())
    }

    pub async fn retry_link(&self, client: &str, info_hash: &str) -> Result<bool> {
        let model = download_release_link::Entity::find_by_id((
            client.to_owned(),
            info_hash.to_ascii_lowercase(),
        ))
        .one(&self.connection)
        .await?;
        let Some(model) = model.filter(|model| {
            model.tracker.is_some()
                && matches!(model.resolution_state.as_str(), "failed" | "not_found")
        }) else {
            return Ok(false);
        };
        let mut active = model.into_active_model();
        active.resolution_state = Set("pending".into());
        active.next_retry_at = Set(None);
        active.error_code = Set(None);
        active.error_message = Set(None);
        active.updated_at = Set(Utc::now().to_rfc3339());
        active.update(&self.connection).await?;
        Ok(true)
    }

    pub async fn get_link(
        &self,
        client: &str,
        info_hash: &str,
    ) -> Result<Option<DownloadReleaseLink>> {
        Ok(download_release_link::Entity::find_by_id((
            client.to_owned(),
            info_hash.to_ascii_lowercase(),
        ))
        .one(&self.connection)
        .await?
        .map(link_from_model))
    }

    pub async fn index_counts(&self) -> Result<DownloadIndexCounts> {
        let count = |states: Vec<&'static str>| {
            download_release_link::Entity::find()
                .filter(download_release_link::Column::Present.eq(true))
                .filter(download_release_link::Column::ResolutionState.is_in(states))
                .count(&self.connection)
        };
        Ok(DownloadIndexCounts {
            linked: i64::try_from(count(vec!["linked"]).await?).unwrap_or(i64::MAX),
            pending: i64::try_from(count(vec!["pending"]).await?).unwrap_or(i64::MAX),
            resolving: i64::try_from(count(vec!["resolving"]).await?).unwrap_or(i64::MAX),
            failed: i64::try_from(count(vec!["failed", "not_found"]).await?).unwrap_or(i64::MAX),
            unconfigured: i64::try_from(count(vec!["unconfigured"]).await?).unwrap_or(i64::MAX),
        })
    }

    pub async fn list_indexed_downloads(
        &self,
        client: Option<&str>,
        limit: u64,
        offset: u64,
    ) -> Result<(Vec<IndexedDownload>, i64)> {
        let mut query = download_release_link::Entity::find()
            .filter(download_release_link::Column::Present.eq(true))
            .filter(download_release_link::Column::ResolutionState.eq("linked"))
            .filter(download_release_link::Column::ReleaseId.is_not_null());
        if let Some(client) = client {
            query = query.filter(download_release_link::Column::Client.eq(client));
        }
        let total = i64::try_from(query.clone().count(&self.connection).await?).unwrap_or(i64::MAX);
        let links = query
            .order_by_desc(download_release_link::Column::ClientAddedAt)
            .order_by_asc(download_release_link::Column::Client)
            .order_by_asc(download_release_link::Column::InfoHash)
            .offset(offset)
            .limit(limit)
            .all(&self.connection)
            .await?;
        let metadata = self.resolved_download_metadata(&links).await?;
        let mut indexed = Vec::with_capacity(links.len());
        for link in links {
            let Some((release, variant)) = resolved_link_release(&link, &metadata)? else {
                continue;
            };
            indexed.push(IndexedDownload {
                release,
                variant,
                info_hash: link.info_hash,
                live: link.observed_json.map(serde_json::from_value).transpose()?,
                observed_at: link
                    .observed_at
                    .as_deref()
                    .map(parse_timestamp)
                    .transpose()?,
            });
        }
        Ok((indexed, total))
    }

    pub async fn list_library_records(&self) -> Result<Vec<LibraryRecord>> {
        self.list_library_records_filtered(None, false).await
    }

    pub async fn library_projection_state(&self) -> Result<(i64, bool)> {
        Ok(library_projection_state::Entity::find_by_id(1)
            .one(&self.connection)
            .await?
            .map_or((0, false), |state| (state.revision, state.ready)))
    }

    pub async fn library_projection_dirty(
        &self,
        limit: u64,
    ) -> Result<Vec<LibraryProjectionDirtyRecord>> {
        Ok(library_projection_dirty::Entity::find()
            .order_by_asc(library_projection_dirty::Column::UpdatedAt)
            .limit(limit)
            .all(&self.connection)
            .await?
            .into_iter()
            .map(|row| LibraryProjectionDirtyRecord {
                release_id: row.release_id,
                version: row.version,
            })
            .collect())
    }

    pub async fn projected_library_releases(&self) -> Result<Vec<LibraryRelease>> {
        library_release_projection::Entity::find()
            .order_by_desc(library_release_projection::Column::SortYear)
            .order_by_asc(library_release_projection::Column::NormalizedTitle)
            .all(&self.connection)
            .await?
            .into_iter()
            .map(|row| Ok(serde_json::from_value(row.document_json)?))
            .collect()
    }

    fn library_release_query(
        filter: &LibraryProjectionFilter,
    ) -> sea_orm::Select<library_release_projection::Entity> {
        let mut query = library_release_projection::Entity::find();
        for term in &filter.search_terms {
            let term = term.trim().to_lowercase();
            if !term.is_empty() {
                query = query.filter(library_release_projection::Column::SearchText.contains(term));
            }
        }
        if let Some(tracker) = filter.tracker.as_deref().filter(|value| *value != "all") {
            query = query.filter(
                library_release_projection::Column::TrackerKeys
                    .contains(format!("|{}|", tracker.trim().to_lowercase())),
            );
        }
        if let Some(format) = filter.format.as_deref() {
            query = query.filter(
                library_release_projection::Column::FormatKeys
                    .contains(format!("|{}|", format.trim().to_lowercase())),
            );
        }
        if let Some(encoding) = filter.encoding.as_deref() {
            query = query.filter(
                library_release_projection::Column::EncodingKeys
                    .contains(format!("|{}|", encoding.trim().to_lowercase())),
            );
        }
        if let Some(media) = filter.media.as_deref() {
            query = query.filter(
                library_release_projection::Column::MediaKeys
                    .contains(format!("|{}|", media.trim().to_lowercase())),
            );
        }
        if let Some(year) = filter.year {
            query = query.filter(library_release_projection::Column::SortYear.eq(year));
        }
        if let Some(kind) = filter.release_type.as_deref() {
            query = query.filter(
                library_release_projection::Column::ReleaseType.eq(kind.trim().to_lowercase()),
            );
        }
        if let Some(availability) = filter
            .availability
            .as_deref()
            .filter(|value| *value != "all")
        {
            query = query.filter(
                library_release_projection::Column::Availability
                    .eq(availability.trim().to_lowercase()),
            );
        }
        query
    }

    pub async fn projected_library_releases_filtered(
        &self,
        filter: &LibraryProjectionFilter,
    ) -> Result<Vec<LibraryRelease>> {
        Self::library_release_query(filter)
            .order_by_desc(library_release_projection::Column::SortYear)
            .order_by_asc(library_release_projection::Column::NormalizedTitle)
            .all(&self.connection)
            .await?
            .into_iter()
            .map(|row| Ok(serde_json::from_value(row.document_json)?))
            .collect()
    }

    pub async fn projected_library_release_page(
        &self,
        filter: &LibraryProjectionFilter,
        title: Option<&str>,
        artist_key: Option<&str>,
        sort: &str,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<LibraryRelease>, usize)> {
        let mut query = Self::library_release_query(filter);
        if let Some(title) = title {
            query = query.filter(Expr::cust_with_values(
                "instr(normalized_title, ?) > 0",
                [title],
            ));
        }
        if let Some(artist_key) = artist_key {
            query = query.filter(Expr::cust_with_values(
                "EXISTS (SELECT 1 FROM library_artist_release_projections membership
                   WHERE membership.artist_key = ?
                     AND membership.release_id = library_release_projections.release_id)",
                [artist_key],
            ));
        }
        let total = query.clone().count(&self.connection).await? as usize;
        query = match sort {
            "title" => query.order_by_asc(library_release_projection::Column::NormalizedTitle),
            "added_desc" => query.order_by_desc(Expr::cust(
                "julianday(json_extract(document_json, '$.addedAt'))",
            )),
            _ => query
                .order_by_desc(Expr::cust("coalesce(sort_year, 0)"))
                .order_by_asc(library_release_projection::Column::NormalizedTitle),
        };
        let items = query
            .order_by_asc(library_release_projection::Column::ReleaseId)
            .limit(limit as u64)
            .offset(offset as u64)
            .all(&self.connection)
            .await?
            .into_iter()
            .map(|row| Ok(serde_json::from_value(row.document_json)?))
            .collect::<Result<Vec<_>>>()?;
        Ok((items, total))
    }

    pub async fn library_index_status(&self) -> Result<crate::model::LibraryIndexStatus> {
        if self.connection.has_snapshot() {
            return self.library_index_status_cached().await;
        }
        self.read_snapshot(self.library_index_status_cached())
            .await?
            .1
    }

    async fn library_index_status_cached(&self) -> Result<crate::model::LibraryIndexStatus> {
        let row = self.connection.query_one_raw(Statement::from_string(
            self.connection.get_database_backend(),
            "SELECT version, coalesce((SELECT revision FROM library_projection_state WHERE id = 1), 0) AS catalog
               FROM library_status_revision WHERE id = 1",
        )).await?.context("missing library status revision")?;
        let revision = (
            row.try_get::<i64>("", "catalog")?,
            row.try_get::<i64>("", "version")?,
        );
        let mut cache = self.library_status.lock().await;
        if let Some(cached) = cache.as_ref().filter(|cached| cached.revision == revision) {
            return Ok(cached.value.clone());
        }
        let value = self.compute_library_index_status().await?;
        if cache
            .as_ref()
            .is_none_or(|cached| cached.revision <= revision)
        {
            *cache = Some(CachedLibraryStatus {
                revision,
                value: value.clone(),
            });
        }
        Ok(value)
    }

    async fn compute_library_index_status(&self) -> Result<crate::model::LibraryIndexStatus> {
        let row = self.connection.query_one_raw(Statement::from_string(
            self.connection.get_database_backend(),
            r#"
            WITH singles AS (
                SELECT library.covered_single AS covered, coverage.state AS state
                  FROM library_release_projections library
                  LEFT JOIN single_album_coverages coverage
                    ON coverage.tracker = json_extract(library.document_json, '$.release.tracker')
                   AND coverage.single_group_id = json_extract(library.document_json, '$.release.groupId')
                 WHERE lower(library.release_type) = 'single'
            )
            SELECT count(*) AS total,
                   count(*) FILTER (WHERE covered OR state = 'ready') AS checked,
                   count(*) FILTER (WHERE covered) AS hidden,
                   count(*) FILTER (WHERE NOT covered AND state = 'resolving') AS resolving,
                   count(*) FILTER (WHERE NOT covered AND state = 'failed') AS failed,
                   count(*) FILTER (WHERE NOT covered AND coalesce(state, '') NOT IN ('ready', 'resolving', 'failed')) AS pending,
                   (SELECT count(*) FROM library_release_projections WHERE unresolved_credits) AS unresolved,
                   (SELECT min(last_successful_at) FROM download_client_scans) AS last_scan,
                   (SELECT count(*) FROM release_track_indexes WHERE state = 'indexed') AS tracks_indexed,
                   (SELECT count(*) FROM release_track_indexes WHERE state = 'pending') AS tracks_pending,
                   (SELECT count(*) FROM release_track_indexes WHERE state = 'resolving') AS tracks_resolving,
                   (SELECT count(*) FROM release_track_indexes WHERE state = 'failed') AS tracks_failed
              FROM singles
            "#,
        )).await?.context("missing library status aggregate")?;
        let count =
            |field| -> Result<usize> { Ok(usize::try_from(row.try_get::<i64>("", field)?)?) };
        let tracklists_indexed = count("tracks_indexed")?;
        let tracklists_pending = count("tracks_pending")?;
        let tracklists_resolving = count("tracks_resolving")?;
        let tracklists_failed = count("tracks_failed")?;
        Ok(crate::model::LibraryIndexStatus {
            unresolved_credits: count("unresolved")?,
            last_successful_scan_at: row
                .try_get::<Option<String>>("", "last_scan")?
                .map(|value| parse_timestamp(&value))
                .transpose()?,
            deduplication: crate::model::DeduplicationIndexStatus {
                total: count("total")?,
                checked: count("checked")?,
                hidden: count("hidden")?,
                resolving: count("resolving")?,
                failed: count("failed")?,
                pending: count("pending")?,
                tracklists_indexed,
                tracklists_pending,
                tracklists_resolving,
                tracklists_failed,
                tracklists_total: tracklists_indexed
                    + tracklists_pending
                    + tracklists_resolving
                    + tracklists_failed,
            },
        })
    }

    pub async fn projected_library_releases_for_ids(
        &self,
        release_ids: &[Uuid],
    ) -> Result<Vec<LibraryRelease>> {
        if release_ids.is_empty() {
            return Ok(Vec::new());
        }
        let requested = release_ids
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        let mut releases = Vec::new();
        for chunk in requested.chunks(300) {
            for row in library_release_projection::Entity::find()
                .filter(library_release_projection::Column::ReleaseId.is_in(chunk.iter().cloned()))
                .all(&self.connection)
                .await?
            {
                releases.push(serde_json::from_value(row.document_json)?);
            }
        }
        Ok(releases)
    }

    pub async fn projected_library_artist_page(
        &self,
        filter: &LibraryProjectionFilter,
        needle: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<LibraryArtistSummary>, usize)> {
        // Match/count in SQLite and deserialize only the selected artist documents.
        // The projected identity and spelling stay stable across release filters.
        let filters = |value: Option<&str>| {
            value
                .filter(|value| !value.is_empty() && *value != "all")
                .map(str::to_lowercase)
                .unwrap_or_default()
        };
        let mut query = library_artist_projection::Entity::find();
        if let Some(needle) = needle {
            query = query.filter(Expr::cust_with_values(
                "instr(CASE WHEN lower(substr(trim(json_extract(document_json, '$.name')), 1, 4)) = 'the '
                            THEN 'the ' || normalized_name ELSE normalized_name END, ?) > 0",
                [needle],
            ));
        }
        let tracker = filters(filter.tracker.as_deref());
        let format = filters(filter.format.as_deref());
        let availability = filters(filter.availability.as_deref());
        let connection = &self.connection;
        if tracker.is_empty() && format.is_empty() && availability.is_empty() {
            let total = query.clone().count(connection).await? as usize;
            let artists = query
                .order_by_asc(library_artist_projection::Column::NormalizedName)
                .order_by_asc(library_artist_projection::Column::ArtistKey)
                .limit(limit as u64)
                .offset(offset as u64)
                .all(connection)
                .await?
                .into_iter()
                .map(|row| Ok(serde_json::from_value(row.document_json)?))
                .collect::<Result<Vec<_>>>()?;
            return Ok((artists, total));
        }

        const FILTERED_ARTISTS: &str = r#"
            WITH query_args AS (SELECT ? AS tracker, ? AS format, ? AS availability, ? AS needle),
            matching AS (
                SELECT membership.artist_key, r.release_id, r.availability, r.document_json
                  FROM library_artist_release_projections membership
                  JOIN library_release_projections r USING (release_id)
                  CROSS JOIN query_args q
                 WHERE (q.tracker = '' OR instr(r.tracker_keys, '|' || q.tracker || '|') > 0)
                   AND (q.format = '' OR instr(r.format_keys, '|' || q.format || '|') > 0)
                   AND (q.availability = '' OR r.availability = q.availability)
                   AND (q.needle = '' OR instr(r.search_text, q.needle) > 0)
            ), eligible AS (
                SELECT match.artist_key, count(*) AS copies,
                       count(*) FILTER (WHERE match.availability <> 'present') AS missing
                  FROM matching match
                 GROUP BY match.artist_key
                HAVING max(EXISTS (
                    SELECT 1 FROM json_each(match.document_json, '$.release.artists') AS credit
                     WHERE json_extract(credit.value, '$.role') = 'primary'
                       AND coalesce(json_extract(credit.value, '$.canonicalId'),
                           lower(json_extract(credit.value, '$.tracker')) || ':' ||
                           json_extract(credit.value, '$.key')) = match.artist_key
                ))
            ), named AS (
                SELECT artist.artist_key, artist.normalized_name, artist.document_json, eligible.copies, eligible.missing
                  FROM eligible JOIN library_artist_projections artist USING (artist_key)
                  CROSS JOIN query_args q
                 WHERE instr(CASE WHEN lower(substr(trim(json_extract(artist.document_json, '$.name')), 1, 4)) = 'the '
                            THEN 'the ' || artist.normalized_name ELSE artist.normalized_name END, q.needle) > 0
            )
        "#;
        let args = [
            tracker.into(),
            format.into(),
            availability.into(),
            needle.unwrap_or_default().into(),
        ];
        let total = connection
            .query_one_raw(Statement::from_sql_and_values(
                connection.get_database_backend(),
                format!("{FILTERED_ARTISTS} SELECT count(*) AS count FROM named"),
                args.clone(),
            ))
            .await?
            .context("missing filtered artist count")?
            .try_get::<i64>("", "count")? as usize;
        let rows = connection.query_all_raw(Statement::from_sql_and_values(
            connection.get_database_backend(),
            format!(r#"{FILTERED_ARTISTS}
                SELECT named.document_json, named.copies, named.missing,
                    (SELECT json_group_array(artwork) FROM (
                        SELECT DISTINCT json_extract(match.document_json, '$.release.artwork') AS artwork
                          FROM matching match WHERE match.artist_key = named.artist_key
                           AND json_extract(match.document_json, '$.release.artwork') IS NOT NULL
                         ORDER BY artwork LIMIT 4
                    )) AS artworks
                  FROM named ORDER BY named.normalized_name, named.artist_key LIMIT ? OFFSET ?"#),
            args.into_iter().chain([(limit as i64).into(), (offset as i64).into()]),
        )).await?;
        let artists = rows
            .into_iter()
            .map(|row| {
                let mut artist: LibraryArtistSummary =
                    serde_json::from_str(&row.try_get::<String>("", "document_json")?)?;
                artist.release_count = row.try_get::<i64>("", "copies")? as usize;
                artist.missing_count = row.try_get::<i64>("", "missing")? as usize;
                artist.artworks = serde_json::from_str(&row.try_get::<String>("", "artworks")?)?;
                Ok(artist)
            })
            .collect::<Result<_>>()?;
        Ok((artists, total))
    }

    pub async fn projected_library_artist(
        &self,
        artist_key: &str,
    ) -> Result<Option<LibraryArtistSummary>> {
        library_artist_projection::Entity::find_by_id(artist_key)
            .one(&self.connection)
            .await?
            .map(|row| serde_json::from_value(row.document_json).map_err(Into::into))
            .transpose()
    }

    pub async fn projected_artist_keys_for_releases(
        &self,
        release_ids: &[Uuid],
    ) -> Result<HashSet<String>> {
        if release_ids.is_empty() {
            return Ok(HashSet::new());
        }
        let requested = release_ids
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        let mut keys = HashSet::new();
        for chunk in requested.chunks(300) {
            keys.extend(
                library_artist_release_projection::Entity::find()
                    .select_only()
                    .column(library_artist_release_projection::Column::ArtistKey)
                    .filter(
                        library_artist_release_projection::Column::ReleaseId
                            .is_in(chunk.iter().cloned()),
                    )
                    .into_tuple::<String>()
                    .all(&self.connection)
                    .await?,
            );
        }
        Ok(keys)
    }

    pub async fn projected_release_ids_for_artist_keys(
        &self,
        artist_keys: &HashSet<String>,
    ) -> Result<HashSet<Uuid>> {
        if artist_keys.is_empty() {
            return Ok(HashSet::new());
        }
        let requested = artist_keys.iter().cloned().collect::<Vec<_>>();
        let mut ids = HashSet::new();
        for chunk in requested.chunks(300) {
            for id in library_artist_release_projection::Entity::find()
                .select_only()
                .column(library_artist_release_projection::Column::ReleaseId)
                .filter(
                    library_artist_release_projection::Column::ArtistKey
                        .is_in(chunk.iter().cloned()),
                )
                .into_tuple::<String>()
                .all(&self.connection)
                .await?
            {
                ids.insert(Uuid::parse_str(&id)?);
            }
        }
        Ok(ids)
    }

    async fn incremental_library_projection_changed(
        &self,
        requested_ids: &[String],
        releases: &[LibraryRelease],
        artists: &[LibraryArtistSummary],
        relations: &[(String, Uuid)],
        affected_artist_keys: &HashSet<String>,
    ) -> Result<bool> {
        let mut stored_releases = HashMap::new();
        for chunk in requested_ids.chunks(300) {
            for row in library_release_projection::Entity::find()
                .filter(library_release_projection::Column::ReleaseId.is_in(chunk.iter().cloned()))
                .all(&self.connection)
                .await?
            {
                stored_releases.insert(
                    row.release_id,
                    library_projection_semantic_document(&row.document_json),
                );
            }
        }
        let projected_releases = releases
            .iter()
            .filter_map(|release| {
                release.release.id.map(|release_id| {
                    Ok((
                        release_id.to_string(),
                        library_projection_semantic_document(&serde_json::to_value(release)?),
                    ))
                })
            })
            .collect::<Result<HashMap<_, _>>>()?;
        if stored_releases != projected_releases {
            return Ok(true);
        }

        let affected = affected_artist_keys.iter().cloned().collect::<Vec<_>>();
        let mut stored_artists = HashMap::new();
        for chunk in affected.chunks(300) {
            for row in library_artist_projection::Entity::find()
                .filter(library_artist_projection::Column::ArtistKey.is_in(chunk.iter().cloned()))
                .all(&self.connection)
                .await?
            {
                stored_artists.insert(row.artist_key, row.document_json);
            }
        }
        let projected_artists = artists
            .iter()
            .map(|artist| {
                let artist_key = artist.id.map(|id| id.to_string()).unwrap_or_else(|| {
                    format!("{}:{}", artist.tracker.to_ascii_lowercase(), artist.key)
                });
                Ok((artist_key, serde_json::to_value(artist)?))
            })
            .collect::<Result<HashMap<_, _>>>()?;
        if stored_artists != projected_artists {
            return Ok(true);
        }

        let mut stored_relations = HashSet::new();
        for chunk in requested_ids.chunks(300) {
            stored_relations.extend(
                library_artist_release_projection::Entity::find()
                    .filter(
                        library_artist_release_projection::Column::ReleaseId
                            .is_in(chunk.iter().cloned()),
                    )
                    .all(&self.connection)
                    .await?
                    .into_iter()
                    .map(|row| (row.artist_key, row.release_id)),
            );
        }
        let projected_relations = relations
            .iter()
            .map(|(artist_key, release_id)| (artist_key.clone(), release_id.to_string()))
            .collect::<HashSet<_>>();
        Ok(stored_relations != projected_relations)
    }

    pub async fn library_projection_input_revision(&self) -> Result<i64> {
        Self::library_projection_input_revision_on(&self.connection).await
    }

    async fn library_projection_input_revision_on(
        connection: &impl ConnectionTrait,
    ) -> Result<i64> {
        let row = connection
            .query_one_raw(Statement::from_string(
                connection.get_database_backend(),
                "SELECT input_revision FROM library_projection_state WHERE id = 1",
            ))
            .await?;
        Ok(row
            .map(|row| row.try_get("", "input_revision"))
            .transpose()?
            .unwrap_or(0))
    }

    pub async fn store_library_projection(
        &self,
        full: bool,
        expected_inputs: Option<i64>,
        dirty: &[LibraryProjectionDirtyRecord],
        releases: &[LibraryRelease],
        artists: &[LibraryArtistSummary],
        relations: &[(String, Uuid)],
        affected_artist_keys: &HashSet<String>,
    ) -> Result<bool> {
        let (base_revision, _) = self.library_projection_state().await?;
        let now = Utc::now().to_rfc3339();
        let generation = if full {
            Some(
                self.stage_library_projection(releases, artists, relations, &now)
                    .await?,
            )
        } else {
            None
        };
        let requested_ids = dirty
            .iter()
            .filter(|row| row.release_id != "*")
            .map(|row| row.release_id.clone())
            .collect::<Vec<_>>();
        let projection_changed = full
            || self
                .incremental_library_projection_changed(
                    &requested_ids,
                    releases,
                    artists,
                    relations,
                    affected_artist_keys,
                )
                .await?;
        let transaction = self.begin_write().await?;
        let current = library_projection_state::Entity::find_by_id(1)
            .one(&transaction)
            .await?;
        if current.as_ref().map_or(0, |state| state.revision) != base_revision {
            return Ok(false);
        }
        if let Some(expected) = expected_inputs
            && Self::library_projection_input_revision_on(&transaction).await? != expected
        {
            return Ok(false);
        }
        if !projection_changed {
            for row in dirty {
                library_projection_dirty::Entity::delete_many()
                    .filter(library_projection_dirty::Column::ReleaseId.eq(row.release_id.clone()))
                    .filter(library_projection_dirty::Column::Version.eq(row.version))
                    .exec(&transaction)
                    .await?;
            }
            transaction.commit().await?;
            return Ok(false);
        }
        if full {
            library_artist_release_projection::Entity::delete_many()
                .exec(&transaction)
                .await?;
            library_artist_projection::Entity::delete_many()
                .exec(&transaction)
                .await?;
            library_release_projection::Entity::delete_many()
                .exec(&transaction)
                .await?;
        } else {
            for chunk in requested_ids.chunks(300) {
                library_artist_release_projection::Entity::delete_many()
                    .filter(
                        library_artist_release_projection::Column::ReleaseId
                            .is_in(chunk.iter().cloned()),
                    )
                    .exec(&transaction)
                    .await?;
                library_release_projection::Entity::delete_many()
                    .filter(
                        library_release_projection::Column::ReleaseId.is_in(chunk.iter().cloned()),
                    )
                    .exec(&transaction)
                    .await?;
            }
            let affected = affected_artist_keys.iter().cloned().collect::<Vec<_>>();
            for chunk in affected.chunks(300) {
                library_artist_projection::Entity::delete_many()
                    .filter(
                        library_artist_projection::Column::ArtistKey.is_in(chunk.iter().cloned()),
                    )
                    .exec(&transaction)
                    .await?;
            }
        }

        if let Some(generation) = &generation {
            Self::activate_library_projection_stage(&transaction, generation).await?;
        } else {
            for chunk in releases.chunks(200) {
                let rows = chunk
                    .iter()
                    .filter_map(|release| release.release.id.map(|id| (release, id)))
                    .map(|(release, id)| Self::library_release_row(release, id, &now))
                    .collect::<Result<Vec<_>>>()?;
                if !rows.is_empty() {
                    library_release_projection::Entity::insert_many(rows)
                        .on_conflict(
                            OnConflict::column(library_release_projection::Column::ReleaseId)
                                .update_columns([
                                    library_release_projection::Column::NormalizedTitle,
                                    library_release_projection::Column::SearchText,
                                    library_release_projection::Column::TrackerKeys,
                                    library_release_projection::Column::FormatKeys,
                                    library_release_projection::Column::EncodingKeys,
                                    library_release_projection::Column::MediaKeys,
                                    library_release_projection::Column::SortYear,
                                    library_release_projection::Column::ReleaseType,
                                    library_release_projection::Column::Availability,
                                    library_release_projection::Column::CoveredSingle,
                                    library_release_projection::Column::UnresolvedCredits,
                                    library_release_projection::Column::DocumentJson,
                                    library_release_projection::Column::UpdatedAt,
                                ])
                                .to_owned(),
                        )
                        .exec(&transaction)
                        .await?;
                }
            }
            for chunk in artists.chunks(200) {
                let rows = chunk
                    .iter()
                    .map(|artist| Self::library_artist_row(artist, &now))
                    .collect::<Result<Vec<_>>>()?;
                if !rows.is_empty() {
                    library_artist_projection::Entity::insert_many(rows)
                        .on_conflict(
                            OnConflict::column(library_artist_projection::Column::ArtistKey)
                                .update_columns([
                                    library_artist_projection::Column::CanonicalId,
                                    library_artist_projection::Column::NormalizedName,
                                    library_artist_projection::Column::DocumentJson,
                                    library_artist_projection::Column::UpdatedAt,
                                ])
                                .to_owned(),
                        )
                        .exec(&transaction)
                        .await?;
                }
            }
            for chunk in relations.chunks(300) {
                let rows = chunk
                    .iter()
                    .map(|(artist_key, release_id)| {
                        library_artist_release_projection::ActiveModel {
                            artist_key: Set(artist_key.clone()),
                            release_id: Set(release_id.to_string()),
                        }
                    })
                    .collect::<Vec<_>>();
                if !rows.is_empty() {
                    library_artist_release_projection::Entity::insert_many(rows)
                        .on_conflict(
                            OnConflict::columns([
                                library_artist_release_projection::Column::ArtistKey,
                                library_artist_release_projection::Column::ReleaseId,
                            ])
                            .do_nothing()
                            .to_owned(),
                        )
                        .exec(&transaction)
                        .await?;
                }
            }
        }
        for row in dirty {
            library_projection_dirty::Entity::delete_many()
                .filter(library_projection_dirty::Column::ReleaseId.eq(row.release_id.clone()))
                .filter(library_projection_dirty::Column::Version.eq(row.version))
                .exec(&transaction)
                .await?;
        }
        let revision = base_revision + 1;
        library_projection_state::ActiveModel {
            id: Set(1),
            revision: Set(revision),
            schema_version: Set(1),
            ready: Set(true),
            updated_at: Set(now),
        }
        .save(&transaction)
        .await?;
        if let Some(generation) = &generation {
            transaction
                .execute_raw(Statement::from_sql_and_values(
                    transaction.get_database_backend(),
                    "UPDATE library_projection_state SET generation = ? WHERE id = 1",
                    [generation.as_str().into()],
                ))
                .await?;
        }
        self.append_resource_change_event_on(
            &transaction,
            "catalog",
            "library",
            "library_projection_updated",
            None,
        )
        .await?;
        transaction.commit().await?;
        if let Some(generation) = generation
            && let Err(error) = self.prune_library_projection_stage(Some(&generation)).await
        {
            tracing::warn!(%error, "could not prune the published Library projection stage");
        }
        Ok(true)
    }

    pub async fn list_published_library_records(&self) -> Result<Vec<LibraryRecord>> {
        self.list_library_records_filtered(None, true).await
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub async fn list_library_records_for_releases(
        &self,
        release_ids: &[Uuid],
    ) -> Result<Vec<LibraryRecord>> {
        self.list_library_records_filtered(Some(release_ids), false)
            .await
    }

    pub async fn list_published_library_records_for_releases(
        &self,
        release_ids: &[Uuid],
    ) -> Result<Vec<LibraryRecord>> {
        self.list_library_records_filtered(Some(release_ids), true)
            .await
    }

    async fn list_library_records_filtered(
        &self,
        release_ids: Option<&[Uuid]>,
        admitted_only: bool,
    ) -> Result<Vec<LibraryRecord>> {
        if release_ids.is_some_and(|ids| ids.is_empty()) {
            return Ok(Vec::new());
        }
        let requested =
            release_ids.map(|ids| ids.iter().map(ToString::to_string).collect::<Vec<_>>());
        let mut query = download_release_link::Entity::find()
            .filter(download_release_link::Column::ResolutionState.eq("linked"))
            .filter(download_release_link::Column::LibraryAddedAt.is_not_null());
        if let Some(requested) = requested.as_ref() {
            query = query.filter(download_release_link::Column::ReleaseId.is_in(requested.clone()));
        }
        if admitted_only {
            let mut admissions = library_admission::Entity::find()
                .select_only()
                .column(library_admission::Column::ReleaseId)
                .filter(library_admission::Column::AdmittedAt.is_not_null());
            if let Some(requested) = requested {
                admissions =
                    admissions.filter(library_admission::Column::ReleaseId.is_in(requested));
            }
            let admitted = admissions
                .into_tuple::<String>()
                .all(&self.connection)
                .await?;
            query = query.filter(download_release_link::Column::ReleaseId.is_in(admitted));
        }
        self.library_records_from_links(query.all(&self.connection).await?)
            .await
    }

    async fn library_records_from_links(
        &self,
        links: Vec<download_release_link::Model>,
    ) -> Result<Vec<LibraryRecord>> {
        let metadata = self.resolved_download_metadata(&links).await?;
        let mut records = Vec::with_capacity(links.len());
        for link in links {
            let Some(library_added_at) = link.library_added_at.as_deref() else {
                continue;
            };
            let Some((release, variant)) = resolved_link_release(&link, &metadata)? else {
                continue;
            };
            let library_added_at = parse_timestamp(library_added_at)?;
            records.push(LibraryRecord {
                release,
                variant,
                client: link.client,
                info_hash: link.info_hash,
                present: link.present,
                library_added_at,
                completed_at: link
                    .completed_at
                    .as_deref()
                    .map(parse_timestamp)
                    .transpose()?
                    .unwrap_or(library_added_at),
                last_seen_at: parse_timestamp(&link.last_seen_at)?,
                missing_since: link
                    .missing_since
                    .as_deref()
                    .map(parse_timestamp)
                    .transpose()?,
            });
        }
        Ok(records)
    }

    async fn resolved_download_metadata(
        &self,
        links: &[download_release_link::Model],
    ) -> Result<ResolvedDownloadMetadata> {
        let identities = links
            .iter()
            .filter_map(|link| Some((link.tracker.clone()?, link.torrent_id?)))
            .collect::<Vec<_>>();
        let mut canonical_by_identity = HashMap::new();
        for chunk in identities.chunks(300) {
            if chunk.is_empty() {
                continue;
            }
            let condition =
                chunk
                    .iter()
                    .fold(Condition::any(), |condition, (tracker, torrent_id)| {
                        condition.add(
                            Condition::all()
                                .add(canonical_torrent::Column::Tracker.eq(tracker.clone()))
                                .add(canonical_torrent::Column::TorrentId.eq(*torrent_id)),
                        )
                    });
            for model in canonical_torrent::Entity::find()
                .filter(condition)
                .all(&self.connection)
                .await?
            {
                canonical_by_identity.insert((model.tracker.clone(), model.torrent_id), model);
            }
        }
        let release_ids = links
            .iter()
            .filter_map(|link| link.release_id.clone())
            .chain(
                canonical_by_identity
                    .values()
                    .filter_map(|canonical| canonical.release_id.clone()),
            )
            .collect::<Vec<_>>();
        let release_by_id = if release_ids.is_empty() {
            HashMap::new()
        } else {
            canonical_release::Entity::find()
                .filter(canonical_release::Column::Id.is_in(release_ids))
                .all(&self.connection)
                .await?
                .into_iter()
                .map(|model| (model.id.clone(), model))
                .collect()
        };
        Ok(ResolvedDownloadMetadata {
            canonical_by_identity,
            release_by_id,
        })
    }

    async fn add_event_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        id: Uuid,
        state: &DownloadState,
        detail: Option<&str>,
    ) -> Result<()> {
        download_event::ActiveModel {
            id: Default::default(),
            job_id: Set(id.to_string()),
            state: Set(state.as_str().into()),
            detail: Set(detail.map(str::to_owned)),
            created_at: Set(Utc::now().to_rfc3339()),
        }
        .insert(connection)
        .await?;
        Ok(())
    }
}

fn resolved_link_release(
    link: &download_release_link::Model,
    metadata: &ResolvedDownloadMetadata,
) -> Result<Option<(Cached<ReleaseSummary>, Option<crate::model::TorrentVariant>)>> {
    let exact = link
        .tracker
        .clone()
        .zip(link.torrent_id)
        .and_then(|identity| metadata.canonical_by_identity.get(&identity));
    if let Some(model) = exact {
        let canonical = canonical_from_model(model.clone())?;
        let release_id = model.release_id.as_deref().or(link.release_id.as_deref());
        let release = release_id
            .and_then(|id| metadata.release_by_id.get(id))
            .cloned()
            .map(cached_release_from_model)
            .transpose()?
            .unwrap_or_else(|| Cached {
                value: canonical.value.release.clone(),
                fetched_at: canonical.fetched_at,
                expires_at: canonical.expires_at,
            });
        return Ok(Some((release, Some(canonical.value.variant))));
    }
    let Some(release_id) = link.release_id.as_deref() else {
        return Ok(None);
    };
    let Some(release) = metadata.release_by_id.get(release_id).cloned() else {
        return Ok(None);
    };
    Ok(Some((cached_release_from_model(release)?, None)))
}

fn snapshot_from_model<T: DeserializeOwned>(model: tracker_snapshot::Model) -> Result<Cached<T>> {
    Ok(Cached {
        value: serde_json::from_value(model.normalized_json)?,
        fetched_at: parse_timestamp(&model.fetched_at)?,
        expires_at: parse_timestamp(&model.expires_at)?,
    })
}

fn provider_state_from_model(model: provider_state::Model) -> Result<StoredProviderState> {
    Ok(StoredProviderState {
        id: model.id,
        display_name: model.display_name,
        kind: model.kind,
        state: ProviderCircuitState::from_str(&model.state)?,
        reason_code: model.reason_code,
        message: model.message,
        last_request_at: model
            .last_request_at
            .as_deref()
            .map(parse_timestamp)
            .transpose()?,
        last_success_at: model
            .last_success_at
            .as_deref()
            .map(parse_timestamp)
            .transpose()?,
        last_failure_at: model
            .last_failure_at
            .as_deref()
            .map(parse_timestamp)
            .transpose()?,
        retry_at: model.retry_at.as_deref().map(parse_timestamp).transpose()?,
        last_background_request_at: model
            .last_background_request_at
            .as_deref()
            .map(parse_timestamp)
            .transpose()?,
        consecutive_failures: u32::try_from(model.consecutive_failures).unwrap_or(u32::MAX),
        minimum_interval_ms: u64::try_from(model.minimum_interval_ms).unwrap_or_default(),
        background_minimum_interval_ms: u64::try_from(model.background_minimum_interval_ms)
            .unwrap_or_default(),
        max_concurrency: u32::try_from(model.max_concurrency).unwrap_or(1).max(1),
    })
}

fn stored_background_job(model: &background_job::Model) -> Result<StoredBackgroundJob> {
    Ok(StoredBackgroundJob {
        id: Uuid::parse_str(&model.id)?,
        kind: model.kind.clone(),
        payload: model.payload_json.clone(),
        provider_id: model.provider_id.clone(),
        lane: model.lane.clone(),
        attempts: u32::try_from(model.attempts).unwrap_or(u32::MAX),
        max_attempts: u32::try_from(model.max_attempts).unwrap_or(u32::MAX),
    })
}

fn background_job_status(model: background_job::Model) -> Result<BackgroundJobStatus> {
    let state = BackgroundJobState::from_str(&model.state)?;
    Ok(BackgroundJobStatus {
        id: Uuid::parse_str(&model.id)?,
        deduplication_key: model.deduplication_key,
        kind: model.kind,
        state,
        provider_id: model.provider_id,
        lane: model.lane,
        priority: model.priority,
        attempts: u32::try_from(model.attempts).unwrap_or(u32::MAX),
        deferrals: u64::try_from(model.deferrals).unwrap_or(u64::MAX),
        max_attempts: u32::try_from(model.max_attempts).unwrap_or(u32::MAX),
        next_run_at: model
            .next_run_at
            .map(|value| parse_timestamp(&value))
            .transpose()?,
        lease_until: model
            .lease_until
            .map(|value| parse_timestamp(&value))
            .transpose()?,
        progress_completed: u64::try_from(model.progress_completed).unwrap_or_default(),
        progress_total: model
            .progress_total
            .and_then(|value| u64::try_from(value).ok()),
        progress_message: model.progress_message,
        last_error_code: model.last_error_code,
        last_error_message: model.last_error_message,
        parent_id: model
            .parent_id
            .map(|value| Uuid::parse_str(&value))
            .transpose()?,
        created_at: parse_timestamp(&model.created_at)?,
        updated_at: parse_timestamp(&model.updated_at)?,
        started_at: model
            .started_at
            .map(|value| parse_timestamp(&value))
            .transpose()?,
        finished_at: model
            .finished_at
            .map(|value| parse_timestamp(&value))
            .transpose()?,
        can_cancel: matches!(
            state,
            BackgroundJobState::Pending
                | BackgroundJobState::Running
                | BackgroundJobState::Retrying
                | BackgroundJobState::Waiting
        ),
        can_retry: matches!(
            state,
            BackgroundJobState::Failed | BackgroundJobState::Cancelled
        ),
    })
}

fn channel_run_trigger(value: &ChannelRunTrigger) -> &'static str {
    match value {
        ChannelRunTrigger::Scheduled => "scheduled",
        ChannelRunTrigger::Manual => "manual",
    }
}

fn channel_run_status(value: &ChannelRunStatus) -> &'static str {
    match value {
        ChannelRunStatus::Running => "running",
        ChannelRunStatus::Successful => "successful",
        ChannelRunStatus::Partial => "partial",
        ChannelRunStatus::Failed => "failed",
    }
}

fn channel_run_phase(value: &ChannelRunPhase) -> &'static str {
    match value {
        ChannelRunPhase::Discovering => "discovering",
        ChannelRunPhase::Matching => "matching",
        ChannelRunPhase::WaitingProvider => "waiting_provider",
        ChannelRunPhase::Planning => "planning",
        ChannelRunPhase::Saving => "saving",
    }
}

fn channel_pack_decision(value: &ChannelPackDecision) -> &'static str {
    match value {
        ChannelPackDecision::Open => "open",
        ChannelPackDecision::Accepted => "accepted",
        ChannelPackDecision::Rejected => "rejected",
    }
}

fn channel_run_from_model(model: channel_run::Model) -> Result<ChannelRun> {
    Ok(ChannelRun {
        id: Uuid::parse_str(&model.id)?,
        channel_id: model.channel_id,
        trigger: match model.trigger.as_str() {
            "scheduled" => ChannelRunTrigger::Scheduled,
            _ => ChannelRunTrigger::Manual,
        },
        status: match model.status.as_str() {
            "successful" => ChannelRunStatus::Successful,
            "partial" => ChannelRunStatus::Partial,
            "failed" => ChannelRunStatus::Failed,
            _ => ChannelRunStatus::Running,
        },
        phase: match model.phase.as_deref() {
            Some("discovering") => Some(ChannelRunPhase::Discovering),
            Some("matching") => Some(ChannelRunPhase::Matching),
            Some("waiting_provider") => Some(ChannelRunPhase::WaitingProvider),
            Some("planning") => Some(ChannelRunPhase::Planning),
            Some("saving") => Some(ChannelRunPhase::Saving),
            _ => None,
        },
        progress_completed: model.progress_completed.max(0) as u32,
        progress_total: model.progress_total.map(|value| value.max(0) as u32),
        progress_message: model.progress_message,
        retry_at: model.retry_at.as_deref().map(parse_timestamp).transpose()?,
        pack_id: model.pack_id.as_deref().map(Uuid::parse_str).transpose()?,
        error: model.error,
        started_at: parse_timestamp(&model.started_at)?,
        updated_at: if model.updated_at.is_empty() {
            parse_timestamp(&model.started_at)?
        } else {
            parse_timestamp(&model.updated_at)?
        },
        finished_at: model
            .finished_at
            .as_deref()
            .map(parse_timestamp)
            .transpose()?,
    })
}

fn channel_pack_from_model(
    model: channel_pack::Model,
    mut items: Vec<ChannelPackItem>,
    current_fingerprint: &str,
) -> Result<ChannelPack> {
    for item in &mut items {
        if let Some(plan) = &mut item.plan
            && plan.use_token
            && plan.token_cost == 0
            && let Some(token_cost) =
                crate::model::ReleasePreferences::token_cost(&plan.tracker, plan.size)
        {
            plan.token_cost = token_cost;
        }
    }
    let mut summary = crate::model::ChannelPlanSummary::default();
    for item in &items {
        if matches!(
            item.plan_state,
            crate::model::PackItemPlanState::Executable
                | crate::model::PackItemPlanState::CleanupReady
                | crate::model::PackItemPlanState::Submitted
        ) || (item.replacement.is_some()
            && item.plan_state == crate::model::PackItemPlanState::AlreadyDownloading)
        {
            summary.executable += 1;
            if let Some(plan) = &item.plan {
                summary.total_size += plan.size.unwrap_or_default();
                summary.token_uses += plan.token_cost as usize;
                *summary.by_tracker.entry(plan.tracker.clone()).or_default() += 1;
            } else if let Some(replacement) = &item.replacement {
                *summary
                    .by_tracker
                    .entry(replacement.tracker.clone())
                    .or_default() += 1;
            }
        } else {
            summary.skipped += 1;
            let reason = item
                .reason
                .clone()
                .unwrap_or_else(|| format!("{:?}", item.plan_state).to_ascii_lowercase());
            *summary.by_reason.entry(reason).or_default() += 1;
        }
    }
    let decision = match model.decision.as_str() {
        "accepted" => ChannelPackDecision::Accepted,
        "rejected" => ChannelPackDecision::Rejected,
        _ => ChannelPackDecision::Open,
    };
    Ok(ChannelPack {
        id: Uuid::parse_str(&model.id)?,
        channel_id: model.channel_id,
        decision: decision.clone(),
        partial: model.partial,
        source_title: model.source_title,
        plan_version: model.plan_version,
        plan_stale: decision == ChannelPackDecision::Open
            && !current_fingerprint.is_empty()
            && model.preference_fingerprint != current_fingerprint,
        summary,
        items,
        created_at: parse_timestamp(&model.created_at)?,
        decided_at: model
            .decided_at
            .as_deref()
            .map(parse_timestamp)
            .transpose()?,
    })
}

fn canonical_from_model(model: canonical_torrent::Model) -> Result<Cached<CanonicalTorrent>> {
    Ok(Cached {
        value: serde_json::from_value(model.canonical_json)?,
        fetched_at: parse_timestamp(&model.fetched_at)?,
        expires_at: parse_timestamp(&model.expires_at)?,
    })
}

fn metadata_completeness(release: &ReleaseSummary) -> usize {
    usize::from(!release.title.trim().is_empty())
        + usize::from(
            release
                .artist
                .as_deref()
                .is_some_and(|value| !value.trim().is_empty()),
        )
        + usize::from(release.year.is_some())
        + usize::from(
            release
                .artwork
                .as_deref()
                .is_some_and(|value| value.starts_with("http")),
        ) * 2
        + usize::from(
            release
                .release_type
                .as_deref()
                .is_some_and(|value| !value.trim().is_empty()),
        )
        + release
            .artists
            .iter()
            .filter(|artist| artist.source == ArtistCreditSource::Structured)
            .count()
}

fn title_field_score(release: &ReleaseSummary) -> usize {
    let normalized = crate::release_matcher::normalized(&release.title);
    usize::from(!normalized.is_empty()) * 10
        + usize::from(!normalized.starts_with("release ")) * 5
        + normalized.len().min(100)
}

fn artist_field_score(release: &ReleaseSummary) -> usize {
    usize::from(
        release
            .artist
            .as_deref()
            .is_some_and(|value| !value.trim().is_empty()),
    ) * 10
        + release
            .artists
            .iter()
            .filter(|artist| artist.source == ArtistCreditSource::Structured)
            .count()
}

fn artwork_field_score(release: &ReleaseSummary) -> usize {
    release.artwork.as_deref().map_or(0, |artwork| {
        usize::from(artwork.starts_with("https://")) * 20
            + usize::from(artwork.starts_with("http://")) * 10
            + artwork.len().min(100)
    })
}

fn release_type_field_score(release: &ReleaseSummary) -> usize {
    usize::from(
        release
            .release_type
            .as_deref()
            .is_some_and(|value| !value.trim().is_empty()),
    )
}

fn link_from_model(model: download_release_link::Model) -> DownloadReleaseLink {
    DownloadReleaseLink {
        client: model.client,
        info_hash: model.info_hash,
        announce_host: model.announce_host,
        torrent_name: model.torrent_name,
        tracker: model.tracker,
        torrent_id: model.torrent_id,
        resolution_state: model.resolution_state,
    }
}

fn cached_release_from_model(model: canonical_release::Model) -> Result<Cached<ReleaseSummary>> {
    let id = Uuid::parse_str(&model.id)?;
    let fetched_at = parse_timestamp(&model.updated_at)?;
    let mut value: ReleaseSummary = serde_json::from_value(model.metadata_json)?;
    value.id = Some(id);
    Ok(Cached {
        value,
        fetched_at,
        expires_at: DateTime::<Utc>::MAX_UTC,
    })
}

fn release_downloads_from_links(
    links: Vec<download_release_link::Model>,
) -> Result<Vec<ReleaseDownload>> {
    links
        .into_iter()
        .filter_map(|link| {
            let observed = link.observed_json.clone()?;
            Some((link, observed))
        })
        .map(|(link, observed)| {
            Ok(ReleaseDownload {
                name: link.torrent_name.unwrap_or_else(|| link.info_hash.clone()),
                tracker: link.tracker,
                in_library: link.library_added_at.is_some(),
                live: serde_json::from_value(observed)?,
            })
        })
        .collect()
}

fn artist_sort_name(name: &str) -> String {
    let normalized = name.trim().to_lowercase();
    normalized
        .strip_prefix("the ")
        .unwrap_or(&normalized)
        .to_owned()
}

fn job_from_model(model: download_job::Model) -> Result<DownloadJob> {
    Ok(DownloadJob {
        id: Uuid::parse_str(&model.id)?,
        tracker: model.tracker,
        torrent_id: model.torrent_id,
        group_id: model.group_id,
        profile: model.profile,
        use_token: model.use_token,
        info_hash: model.info_hash,
        name: model.name,
        state: DownloadState::from_str(&model.state)?,
        progress: model.progress,
        download_speed: model.download_speed,
        upload_speed: model.upload_speed,
        eta: model.eta,
        error_code: model.error_code,
        error_message: model.error_message,
        created_at: parse_timestamp(&model.created_at)?,
        updated_at: parse_timestamp(&model.updated_at)?,
    })
}

fn parse_timestamp(value: &str) -> Result<DateTime<Utc>> {
    Ok(DateTime::parse_from_rfc3339(value)?.with_timezone(&Utc))
}

fn import_state_for_link(
    link: &download_release_link::Model,
    live: Option<&LiveDownloadStatus>,
) -> (ImportTaskState, Option<String>) {
    if link.present && live.is_some_and(|value| value.progress < 1.0) {
        return (ImportTaskState::Downloading, None);
    }
    if matches!(link.resolution_state.as_str(), "pending" | "resolving") {
        return (
            ImportTaskState::Resolving,
            Some("Resolving the tracker release".into()),
        );
    }
    if link.error_code.is_some() || link.release_id.is_none() {
        return (
            ImportTaskState::NeedsReview,
            link.error_message
                .clone()
                .or_else(|| Some("The download is not linked to a canonical release".into())),
        );
    }
    if link.completed_at.is_some() || link.library_added_at.is_some() {
        return (ImportTaskState::Complete, None);
    }
    (ImportTaskState::Ready, None)
}

fn import_task_state_name(state: &ImportTaskState) -> &'static str {
    match state {
        ImportTaskState::Downloading => "downloading",
        ImportTaskState::Resolving => "resolving",
        ImportTaskState::NeedsReview => "needs_review",
        ImportTaskState::Ready => "ready",
        ImportTaskState::Processing => "processing",
        ImportTaskState::Complete => "complete",
        ImportTaskState::Blocked => "blocked",
        ImportTaskState::Failed => "failed",
        ImportTaskState::Dismissed => "dismissed",
    }
}

fn parse_import_task_state(value: &str) -> Result<ImportTaskState> {
    Ok(match value {
        "downloading" => ImportTaskState::Downloading,
        "resolving" => ImportTaskState::Resolving,
        "needs_review" => ImportTaskState::NeedsReview,
        "ready" => ImportTaskState::Ready,
        "processing" => ImportTaskState::Processing,
        "complete" => ImportTaskState::Complete,
        "blocked" => ImportTaskState::Blocked,
        "failed" => ImportTaskState::Failed,
        "dismissed" => ImportTaskState::Dismissed,
        _ => anyhow::bail!("unknown import task state {value}"),
    })
}

fn parse_cleanup_mode(value: &str) -> Result<ImportCleanupMode> {
    Ok(match value {
        "keep" => ImportCleanupMode::Keep,
        "remove_torrent" => ImportCleanupMode::RemoveTorrent,
        "delete_files" => ImportCleanupMode::DeleteFiles,
        _ => anyhow::bail!("unknown import cleanup mode {value}"),
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use chrono::{Duration, Utc};
    use sea_orm::{
        ActiveModelTrait, ActiveValue::Set, ColumnTrait, ConnectionTrait, Database as SeaDatabase,
        EntityTrait, IntoActiveModel, PaginatorTrait, QueryFilter, Statement,
    };
    use sea_orm_migration::MigratorTrait;
    use tempfile::tempdir;
    use uuid::Uuid;

    use crate::{
        entity::{
            artist_source, background_job, canonical_artist, canonical_release,
            canonical_release_credit, canonical_torrent, dedupe_catalog_membership,
            download_client_scan, download_release_link, library_admission,
            library_artist_projection, library_asset, library_asset_reference,
            library_projection_dirty, release_source, release_track_index, tracker_snapshot,
        },
        migration::Migrator,
        model::{
            ArtistCatalogRelease, ArtistCatalogRole, CanonicalTorrent, ChannelPackItem,
            ChannelRunStatus, ChannelRunTrigger, ClientDownloadState, ImportCleanupMode,
            ImportTaskState, LibraryAvailability, LibraryCopy, LibraryRelease, LiveDownloadStatus,
            PackItemPlanState, Provenance, ProviderCircuitState, RecommendationMatchState,
            RecommendationSource, ReleaseSummary, TorrentVariant, TrumpedDownloadRef,
        },
        plex::PlexScanTarget,
        tracker::fallback_artist_credit,
    };

    use super::{
        CreateReplacementImport, DOWNLOAD_WRITE_BATCH_SIZE, Database, DownloadObservation,
        EnqueueBackgroundJob, StoredProviderState,
    };

    fn tracker_release(
        tracker: &str,
        group_id: i64,
        torrent_id: i64,
        title: &str,
        year: i64,
        release_type: &str,
    ) -> CanonicalTorrent {
        CanonicalTorrent {
            release: ReleaseSummary {
                id: None,
                tracker: tracker.into(),
                group_id,
                title: title.into(),
                artist: Some("Bring Me the Horizon".into()),
                artists: vec![fallback_artist_credit(tracker, "Bring Me the Horizon")],
                year: Some(year),
                artwork: None,
                release_type: Some(release_type.into()),
                sources: vec![crate::model::ReleaseSource {
                    tracker: tracker.into(),
                    group_id,
                    match_score: 1.0,
                }],
                album_coverage: None,
            },
            variant: TorrentVariant {
                tracker: tracker.into(),
                torrent_id,
                group_id,
                info_hash: None,
                format: Some("FLAC".into()),
                encoding: Some("Lossless".into()),
                media: Some("WEB".into()),
                size: Some(100),
                seeders: None,
                leechers: None,
                snatched: None,
                freeleech: false,
                leech_status: crate::model::LeechStatus::Regular,
                can_use_token: false,
                token_eligibility_known: false,
                eligibility: None,
                remaster_title: None,
                downloads: Vec::new(),
                library: None,
            },
            tags: Vec::new(),
            description: None,
            record_label: None,
        }
    }

    fn catalog_membership_group(
        tracker: &str,
        group_id: i64,
        artist_id: i64,
        release_type: &str,
    ) -> ArtistCatalogRelease {
        let mut release = tracker_release(
            tracker,
            group_id,
            group_id * 10,
            &format!("Release {group_id}"),
            2026,
            release_type,
        );
        release.release.artists = vec![crate::model::ArtistCredit {
            canonical_id: None,
            key: format!("id:{artist_id}"),
            tracker: tracker.into(),
            artist_id: Some(artist_id),
            name: format!("Artist {artist_id}"),
            role: crate::model::ArtistRole::Primary,
            source: crate::model::ArtistCreditSource::Structured,
        }];
        ArtistCatalogRelease {
            release: release.release,
            tags: Vec::new(),
            variants: vec![release.variant],
            roles: vec![ArtistCatalogRole::Primary],
            listed_on_tracker: true,
            library_availability: None,
            library_added_at: None,
        }
    }

    #[tokio::test]
    async fn library_album_channel_selects_missing_primary_albums() {
        let directory = tempdir().expect("temporary directory");
        let token_file = directory.path().join("tracker-token");
        std::fs::write(&token_file, "test-token").expect("fixture token");
        let config = crate::config::Config {
            database_path: directory.path().join("library-albums.sqlite"),
            trackers: [
                ("ops", crate::config::TrackerKind::Ops),
                ("red", crate::config::TrackerKind::Red),
            ]
            .into_iter()
            .map(|(name, kind)| {
                (
                    name.into(),
                    crate::config::TrackerConfig {
                        kind,
                        base_url: "http://127.0.0.1:1".into(),
                        token_file: token_file.clone(),
                        announce_hosts: Vec::new(),
                    },
                )
            })
            .collect(),
            ..Default::default()
        };
        let state = crate::api::AppState::new(&config)
            .await
            .expect("application state");
        let db = &state.db;
        let now = Utc::now();
        let mut wanted_id = None;
        for (tracker, artist_id, group_id, release_type, role) in [
            ("ops", 10, 1, "Album", ArtistCatalogRole::Primary),
            ("ops", 10, 2, "Album", ArtistCatalogRole::Primary),
            ("red", 10, 2, "Album", ArtistCatalogRole::Primary),
            ("ops", 10, 3, "Album", ArtistCatalogRole::Primary),
            ("ops", 10, 4, "EP", ArtistCatalogRole::Primary),
            ("ops", 10, 5, "Album", ArtistCatalogRole::Guest),
            ("ops", 99, 6, "Album", ArtistCatalogRole::Primary),
            ("red", 10, 7, "Album", ArtistCatalogRole::Primary),
        ] {
            let mut group = catalog_membership_group(tracker, group_id, artist_id, release_type);
            group.roles = vec![role];
            let id = db
                .put_catalog_group(&group.release, &group.variants, &[], now, now)
                .await
                .expect("catalog release");
            if group_id == 2 {
                assert_eq!(*wanted_id.get_or_insert(id), id, "canonical release");
            }
            dedupe_catalog_membership::ActiveModel {
                tracker: Set(tracker.into()),
                artist_id: Set(artist_id),
                group_id: Set(group_id),
                group_json: Set(serde_json::to_value(group).expect("catalog group JSON")),
                updated_at: Set(now.to_rfc3339()),
            }
            .insert(&db.connection)
            .await
            .expect("catalog membership");
        }
        let artist = artist_source::Entity::find_by_id(("ops".into(), "id:10".into()))
            .one(&db.connection)
            .await
            .expect("artist source query")
            .expect("artist source");
        library_artist_projection::ActiveModel {
            artist_key: Set(artist.canonical_artist_id.clone()),
            canonical_id: Set(Some(artist.canonical_artist_id)),
            normalized_name: Set(artist.normalized_name),
            document_json: Set(serde_json::json!({})),
            updated_at: Set(now.to_rfc3339()),
        }
        .insert(&db.connection)
        .await
        .expect("library artist");
        for (group_id, hash) in [(1, "owned"), (3, "active")] {
            db.seed_download_link("music", hash, "ops", Some(group_id), group_id * 10, true)
                .await
                .expect("download link");
        }
        let mut owned = download_release_link::Entity::find_by_id(("music".into(), "owned".into()))
            .one(&db.connection)
            .await
            .expect("owned download query")
            .expect("owned download")
            .into_active_model();
        owned.library_added_at = Set(Some(now.to_rfc3339()));
        owned.present = Set(false);
        owned.update(&db.connection).await.expect("missing copy");

        let wanted_id = wanted_id.expect("canonical candidate ID");
        let red_only_id = db
            .release_id_for_source("red", 7)
            .await
            .expect("RED release query")
            .expect("RED release ID");
        for (trackers, mut expected) in [
            (vec!["ops".into()], vec![wanted_id]),
            (
                vec!["ops".into(), "red".into()],
                vec![wanted_id, red_only_id],
            ),
        ] {
            let mut albums = db
                .missing_library_artist_album_ids(&trackers)
                .await
                .expect("missing album IDs");
            albums.sort_unstable();
            expected.sort_unstable();
            assert_eq!(albums, expected);
        }

        let channel = db
            .get_channel("library_albums")
            .await
            .expect("channel query")
            .expect("library albums channel");
        let run = db
            .create_channel_run(&channel.id, ChannelRunTrigger::Manual)
            .await
            .expect("create refresh run")
            .expect("refresh run");
        let (pack_id, status) = crate::channel::refresh_channel(state.clone(), channel, run.id)
            .await
            .expect("refresh library albums");
        assert_eq!(status, ChannelRunStatus::Successful);
        let pack = db
            .get_channel_pack(pack_id, "")
            .await
            .expect("pack query")
            .expect("library album pack");
        assert_eq!(pack.items.len(), 2);
        assert!(pack.items.iter().any(|item| {
            item.match_state == RecommendationMatchState::Matched
                && item.release.as_ref().and_then(|release| release.id) == Some(wanted_id)
        }));
    }

    #[tokio::test]
    async fn single_coverage_queries_only_relevant_catalog_rows_and_indexes() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("targeted-coverage.sqlite"))
            .await
            .expect("database");
        let now = Utc::now().to_rfc3339();
        for (tracker, artist_id, group_id, release_type) in [
            ("ops", 10, 1, "Single"),
            ("ops", 10, 2, "Album"),
            ("ops", 99, 3, "Album"),
            ("red", 10, 4, "Album"),
        ] {
            dedupe_catalog_membership::ActiveModel {
                tracker: Set(tracker.into()),
                artist_id: Set(artist_id),
                group_id: Set(group_id),
                group_json: Set(serde_json::to_value(catalog_membership_group(
                    tracker,
                    group_id,
                    artist_id,
                    release_type,
                ))
                .expect("catalog group JSON")),
                updated_at: Set(now.clone()),
            }
            .insert(&db.connection)
            .await
            .expect("catalog membership");
        }
        for (tracker, group_id) in [("ops", 1), ("ops", 2), ("ops", 3), ("red", 2)] {
            release_track_index::ActiveModel {
                tracker: Set(tracker.into()),
                group_id: Set(group_id),
                state: Set("indexed".into()),
                index_json: Set(Some(
                    serde_json::to_value(crate::dedupe::ReleaseTrackIndex {
                        tracker: tracker.into(),
                        group_id,
                        title: format!("Release {group_id}"),
                        release_type: Some(if group_id == 1 { "Single" } else { "Album" }.into()),
                        artists: Vec::new(),
                        variants: Vec::new(),
                    })
                    .expect("track index JSON"),
                )),
                attempts: Set(0),
                next_retry_at: Set(None),
                error_message: Set(None),
                fetched_at: Set(Some(now.clone())),
                expires_at: Set(None),
                updated_at: Set(now.clone()),
                priority: Set(0),
            }
            .insert(&db.connection)
            .await
            .expect("track index");
        }

        let mut membership_ids = db
            .catalog_memberships_for_single("OPS", 1)
            .await
            .expect("targeted memberships")
            .into_iter()
            .map(|membership| membership.group.release.group_id)
            .collect::<Vec<_>>();
        membership_ids.sort_unstable();
        assert_eq!(membership_ids, vec![1, 2]);

        let mut index_ids = db
            .track_indexes_for_groups("OPS", &[1, 2])
            .await
            .expect("targeted indexes")
            .into_iter()
            .map(|index| index.group_id)
            .collect::<Vec<_>>();
        index_ids.sort();
        assert_eq!(index_ids, vec![1, 2]);
    }

    #[tokio::test]
    async fn merges_shared_gazelle_release_variations_at_ingest() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("gazelle-matches.sqlite"))
            .await
            .expect("database");
        let cases = [
            (
                tracker_release("ops", 10, 100, "That's the Spirit", 2015, "Album"),
                tracker_release("red", 20, 200, "That&#39;s the Spirit", 2015, "Album"),
                "That's the Spirit",
            ),
            (
                tracker_release("ops", 11, 101, "The Chillout Sessions", 2012, "EP"),
                tracker_release("red", 21, 201, "The Chill Out Sessions", 2012, "EP"),
                "The Chill Out Sessions",
            ),
            (
                tracker_release("ops", 12, 102, "Lo-files", 2025, "Album"),
                tracker_release("red", 22, 202, "Lo-files", 2025, "Remix"),
                "Lo-files",
            ),
        ];
        for (ops, red, expected_title) in cases {
            db.put_canonical(&ops, Utc::now(), Utc::now() + Duration::hours(1))
                .await
                .expect("OPS release");
            db.put_canonical(&red, Utc::now(), Utc::now() + Duration::hours(1))
                .await
                .expect("RED release");
            let ops_id = db
                .release_id_for_source("ops", ops.release.group_id)
                .await
                .expect("OPS identity")
                .expect("OPS release");
            let red_id = db
                .release_id_for_source("red", red.release.group_id)
                .await
                .expect("RED identity")
                .expect("RED release");
            assert_eq!(ops_id, red_id, "{} should merge", ops.release.title);
            let detail = db
                .get_release_detail(ops_id)
                .await
                .expect("release detail")
                .expect("canonical release");
            assert_eq!(detail.release.title, expected_title);
            assert_eq!(detail.release.sources.len(), 2);
        }
    }

    #[tokio::test]
    async fn merges_release_summaries_without_torrent_variants() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("summary-matches.sqlite"))
            .await
            .expect("database");
        let ops = tracker_release(
            "ops",
            1_417_744,
            1,
            "Kerrang! The Album '09",
            2009,
            "Compilation",
        );
        let red = tracker_release(
            "red",
            1_147_969,
            2,
            "Kerrang! The Album &#39;09",
            2009,
            "Compilation",
        );

        let ops_id = db
            .put_release_summary(&ops.release, Utc::now(), Utc::now() + Duration::hours(1))
            .await
            .expect("OPS release summary");
        let red_id = db
            .put_release_summary(&red.release, Utc::now(), Utc::now() + Duration::hours(1))
            .await
            .expect("RED release summary");

        assert_eq!(ops_id, red_id);
        let detail = db
            .get_release_detail(ops_id)
            .await
            .expect("release detail")
            .expect("canonical release");
        assert_eq!(detail.release.title, "Kerrang! The Album '09");
        assert_eq!(detail.release.sources.len(), 2);
        assert!(detail.variants.is_empty());
    }

    #[tokio::test]
    async fn catalog_groups_reconcile_release_identity_once_for_all_variants() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("catalog-group.sqlite"))
            .await
            .expect("database");
        let ops = tracker_release("ops", 10, 100, "That's the Spirit", 2015, "Album");
        let red = tracker_release("red", 20, 200, "That&#39;s the Spirit", 2015, "Album");
        let mut ops_variants = vec![ops.variant.clone()];
        ops_variants.push(TorrentVariant {
            torrent_id: 101,
            info_hash: Some("OPS101".into()),
            ..ops.variant.clone()
        });
        let mut red_variants = vec![red.variant.clone()];
        red_variants.push(TorrentVariant {
            torrent_id: 201,
            info_hash: Some("RED201".into()),
            ..red.variant.clone()
        });

        let ops_id = db
            .put_catalog_group(
                &ops.release,
                &ops_variants,
                &[],
                Utc::now(),
                Utc::now() + Duration::hours(1),
            )
            .await
            .expect("OPS catalog group");
        let red_id = db
            .put_catalog_group(
                &red.release,
                &red_variants,
                &[],
                Utc::now(),
                Utc::now() + Duration::hours(1),
            )
            .await
            .expect("RED catalog group");

        assert_eq!(ops_id, red_id);
        let torrents = canonical_torrent::Entity::find()
            .filter(canonical_torrent::Column::ReleaseId.eq(ops_id.to_string()))
            .all(&db.connection)
            .await
            .expect("canonical torrents");
        assert_eq!(torrents.len(), 4);
        assert!(torrents.iter().all(|torrent| {
            serde_json::from_value::<CanonicalTorrent>(torrent.canonical_json.clone())
                .is_ok_and(|canonical| canonical.release.id == Some(ops_id))
        }));
    }

    #[tokio::test]
    async fn reconciliation_repairs_preexisting_split_tracker_identities() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("reconciliation.sqlite"))
            .await
            .expect("database");
        let ops = tracker_release("ops", 30, 300, "That's the Spirit", 2015, "Album");
        let mut red = tracker_release("red", 40, 400, "Temporary mismatch", 2015, "Album");
        db.put_canonical(&ops, Utc::now(), Utc::now() + Duration::hours(1))
            .await
            .expect("OPS release");
        db.put_canonical(&red, Utc::now(), Utc::now() + Duration::hours(1))
            .await
            .expect("initial RED release");
        let original_ops_id = db
            .release_id_for_source("ops", 30)
            .await
            .expect("OPS identity")
            .expect("OPS release");
        let original_red_id = db
            .release_id_for_source("red", 40)
            .await
            .expect("RED identity")
            .expect("RED release");
        assert_ne!(original_ops_id, original_red_id);

        red.release.title = "That&#39;s the Spirit".into();
        let model = release_source::Entity::find_by_id(("red".to_owned(), 40))
            .one(&db.connection)
            .await
            .expect("source lookup")
            .expect("RED source");
        let mut active = model.into_active_model();
        active.normalized_title = Set("that and 39 s the spirit".into());
        active.source_json = Set(serde_json::to_value(&red.release).expect("source JSON"));
        active.matcher_version = Set(0);
        active.update(&db.connection).await.expect("stale source");

        while db
            .reconcile_canonical_release_identities(10)
            .await
            .expect("reconciliation")
            > 0
        {}
        let repaired_ops_id = db
            .release_id_for_source("ops", 30)
            .await
            .expect("OPS identity")
            .expect("OPS release");
        let repaired_red_id = db
            .release_id_for_source("red", 40)
            .await
            .expect("RED identity")
            .expect("RED release");
        assert_eq!(repaired_ops_id, repaired_red_id);
        assert_eq!(repaired_ops_id, original_ops_id);
        assert!(
            db.get_release_detail(original_red_id)
                .await
                .expect("alias")
                .is_some()
        );
    }

    #[tokio::test]
    async fn replacement_imports_persist_exact_supersessions_without_backfill_cleanup() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("imports.sqlite"))
            .await
            .expect("database");
        let source = TrumpedDownloadRef {
            client: "music".into(),
            info_hash: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            name: "Artist - Old Album".into(),
            tracker: "ops".into(),
        };
        let id = db
            .create_replacement_import(CreateReplacementImport {
                request_key: None,
                download_job_id: None,
                target_client: Some("music"),
                target_info_hash: Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"),
                release_id: None,
                tracker: "ops",
                torrent_id: 42,
                display_name: "Album",
                target_complete: true,
                sources: &[source],
                cleanup_mode: ImportCleanupMode::DeleteFiles,
            })
            .await
            .expect("replacement import");

        let page = db.list_imports(100, 0).await.expect("imports page");
        let task = page.items.iter().find(|task| task.id == id).expect("task");
        assert_eq!(task.state, ImportTaskState::Ready);
        assert!(!task.baseline);
        assert_eq!(task.supersessions.len(), 1);
        assert_eq!(
            task.supersessions[0].cleanup_mode,
            ImportCleanupMode::DeleteFiles
        );
        assert_eq!(
            task.supersessions[0].source_info_hash,
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        );
    }

    #[tokio::test]
    async fn distinct_authorizations_share_a_physical_import_target() {
        let dir = tempdir().unwrap();
        let db = Database::open(&dir.path().join("shared-target.sqlite"))
            .await
            .unwrap();
        let mut tasks = Vec::new();
        for (key, source_hash) in [("one", "aaaa"), ("two", "bbbb")] {
            let source = TrumpedDownloadRef {
                client: "music".into(),
                info_hash: source_hash.into(),
                name: "Old".into(),
                tracker: "ops".into(),
            };
            let id = db
                .create_replacement_import(CreateReplacementImport {
                    request_key: Some(key),
                    download_job_id: None,
                    target_client: Some("music"),
                    target_info_hash: Some("cccc"),
                    release_id: None,
                    tracker: "ops",
                    torrent_id: 42,
                    display_name: "Replacement",
                    target_complete: true,
                    sources: &[source],
                    cleanup_mode: ImportCleanupMode::RemoveTorrent,
                })
                .await
                .unwrap();
            tasks.push(id);
        }
        assert_ne!(tasks[0], tasks[1]);
        let (_, first) = db.import_task_models(tasks[0]).await.unwrap().unwrap();
        let (_, second) = db.import_task_models(tasks[1]).await.unwrap().unwrap();
        assert_eq!(first[0].source_info_hash, "aaaa");
        assert_eq!(second[0].source_info_hash, "bbbb");
    }

    #[tokio::test]
    async fn removal_recovery_keeps_a_single_source_plex_obligation() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("cleanup.sqlite");
        let db = Database::open(&path).await.unwrap();
        let source = TrumpedDownloadRef {
            client: "music".into(),
            info_hash: "aabbcc".into(),
            name: "Old".into(),
            tracker: "ops".into(),
        };
        let id = db
            .create_replacement_import(CreateReplacementImport {
                request_key: None,
                download_job_id: None,
                target_client: Some("music"),
                target_info_hash: Some("ddeeff"),
                release_id: None,
                tracker: "ops",
                torrent_id: 42,
                display_name: "Replacement",
                target_complete: true,
                sources: &[source],
                cleanup_mode: ImportCleanupMode::RemoveTorrent,
            })
            .await
            .unwrap();
        let scan = PlexScanTarget {
            section_id: 4,
            root: "/music/old".into(),
        };
        assert!(
            db.record_cleanup_intent(id, "music", "aabbcc", &scan)
                .await
                .unwrap()
        );
        drop(db);

        let recovered = Database::open(&path).await.unwrap();
        for _ in 0..2 {
            recovered
                .settle_cleanup_removal(id, "music", "aabbcc", "Observed absent on restart")
                .await
                .unwrap();
        }
        assert!(matches!(
            recovered.cleanup_scan_status(id).await.unwrap(),
            super::CleanupScanStatus::Pending
        ));
        let work = recovered
            .claim_background_job("worker", "event", std::time::Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(work.kind, crate::background::NOTIFY_PLEX);
        assert_eq!(
            work.payload,
            serde_json::json!({"sectionId": 4, "root": "/music/old"})
        );
        recovered
            .complete_background_job(work.id, "worker")
            .await
            .unwrap();
        assert!(matches!(
            recovered.cleanup_scan_status(id).await.unwrap(),
            super::CleanupScanStatus::Complete
        ));
        assert!(
            recovered
                .claim_background_job("worker", "event", std::time::Duration::from_secs(10))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn dependency_events_resume_only_affected_coverage_jobs() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("targeted-resume.sqlite"))
            .await
            .expect("database");
        db.ensure_single_coverage("ops", 1)
            .await
            .expect("first coverage");
        db.ensure_single_coverage("ops", 2)
            .await
            .expect("second coverage");
        background_job::Entity::update_many()
            .col_expr(
                background_job::Column::State,
                sea_orm::sea_query::Expr::value("waiting"),
            )
            .filter(background_job::Column::Kind.eq("compute_single_coverage"))
            .exec(&db.connection)
            .await
            .expect("park coverage jobs");

        assert_eq!(
            db.resume_waiting_single_coverages("ops", &[1])
                .await
                .expect("targeted resume"),
            1
        );
        let first = background_job::Entity::find()
            .filter(background_job::Column::DeduplicationKey.eq("single-coverage:ops:1:v2"))
            .one(&db.connection)
            .await
            .expect("first query")
            .expect("first job");
        let second = background_job::Entity::find()
            .filter(background_job::Column::DeduplicationKey.eq("single-coverage:ops:2:v2"))
            .one(&db.connection)
            .await
            .expect("second query")
            .expect("second job");
        assert_eq!(first.state, "pending");
        assert_eq!(second.state, "waiting");

        assert_eq!(
            db.reconcile_waiting_single_coverages()
                .await
                .expect("startup reconciliation"),
            1
        );
        let second = background_job::Entity::find()
            .filter(background_job::Column::DeduplicationKey.eq("single-coverage:ops:2:v2"))
            .one(&db.connection)
            .await
            .expect("second reconciled query")
            .expect("second reconciled job");
        assert_eq!(second.state, "pending");
    }

    #[tokio::test]
    async fn startup_reconciliation_ensures_waiting_single_track_indexes() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("coverage-index-recovery.sqlite"))
            .await
            .expect("database");
        db.ensure_single_coverage("ops", 42)
            .await
            .expect("single coverage");
        background_job::Entity::update_many()
            .col_expr(
                background_job::Column::State,
                sea_orm::sea_query::Expr::value("waiting"),
            )
            .col_expr(
                background_job::Column::LastErrorMessage,
                sea_orm::sea_query::Expr::value("Waiting for the Single tracklist"),
            )
            .filter(background_job::Column::Kind.eq("compute_single_coverage"))
            .exec(&db.connection)
            .await
            .expect("park coverage job");

        assert_eq!(
            db.reconcile_waiting_single_coverage_track_indexes()
                .await
                .expect("reconcile track index"),
            1
        );
        let index = release_track_index::Entity::find_by_id(("ops".to_owned(), 42))
            .one(&db.connection)
            .await
            .expect("track index query")
            .expect("track index");
        assert_eq!(index.state, "pending");
        let job = background_job::Entity::find()
            .filter(background_job::Column::DeduplicationKey.eq("track-index:ops:42:v2"))
            .one(&db.connection)
            .await
            .expect("track index job query")
            .expect("track index job");
        assert_eq!(job.state, "pending");
    }

    #[tokio::test]
    async fn expired_store_execution_resumes_checkpoint_with_fresh_budget() {
        let dir = tempdir().unwrap();
        let db = Database::open(&dir.path().join("schedule.sqlite"))
            .await
            .unwrap();
        let request = || EnqueueBackgroundJob {
            deduplication_key: "reconcile-library-store:v1",
            kind: crate::background::RECONCILE_LIBRARY_STORE,
            payload: serde_json::json!({}),
            provider_id: None,
            lane: "maintenance",
            priority: 1,
            max_attempts: 1,
            next_run_at: None,
            parent_id: None,
            recurring_interval_seconds: Some(300),
        };
        let id = db.enqueue_background_job(request()).await.unwrap();
        let duration = std::time::Duration::from_secs(120);
        db.claim_background_job("old", "maintenance", duration)
            .await
            .unwrap()
            .unwrap();
        db.checkpoint_store_batch((id, "old"), "catalog")
            .await
            .unwrap();
        background_job::Entity::update_many()
            .col_expr(
                background_job::Column::LeaseUntil,
                sea_orm::sea_query::Expr::value("2000-01-01T00:00:00Z"),
            )
            .filter(background_job::Column::Id.eq(id.to_string()))
            .exec(&db.connection)
            .await
            .unwrap();
        assert_eq!(db.recover_expired_background_jobs().await.unwrap(), 1);
        assert!(
            db.checkpoint_store_batch((id, "old"), "prune")
                .await
                .is_err()
        );
        db.enqueue_background_job(request()).await.unwrap();
        let row = background_job::Entity::find_by_id(id.to_string())
            .one(&db.connection)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.state, "pending");
        assert_eq!(row.attempts, 0);
        assert_eq!(row.last_error_code.as_deref(), Some("worker_lease_expired"));
        assert_eq!(row.payload_json["phase"], "catalog");
        assert!(
            db.claim_background_job("next", "maintenance", duration)
                .await
                .unwrap()
                .is_none()
        );
        assert!(db.cancel_background_job(id).await.unwrap());
        db.enqueue_background_job(request()).await.unwrap();
        assert_eq!(
            background_job::Entity::find_by_id(id.to_string())
                .one(&db.connection)
                .await
                .unwrap()
                .unwrap()
                .state,
            "cancelled"
        );
    }

    #[tokio::test]
    async fn successful_recurring_jobs_reset_failure_counters() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("recurring-jobs.sqlite"))
            .await
            .expect("database");
        let id = db
            .enqueue_background_job(EnqueueBackgroundJob {
                deduplication_key: "test:recurring",
                kind: "test_job",
                payload: serde_json::json!({}),
                provider_id: None,
                lane: "maintenance",
                priority: 1,
                max_attempts: 3,
                next_run_at: None,
                parent_id: None,
                recurring_interval_seconds: Some(60),
            })
            .await
            .expect("enqueue recurring job");
        background_job::Entity::update_many()
            .col_expr(
                background_job::Column::Attempts,
                sea_orm::sea_query::Expr::value(2),
            )
            .col_expr(
                background_job::Column::Deferrals,
                sea_orm::sea_query::Expr::value(5),
            )
            .filter(background_job::Column::Id.eq(id.to_string()))
            .exec(&db.connection)
            .await
            .expect("seed counters");

        let claimed = db
            .claim_background_job(
                "maintenance-worker",
                "maintenance",
                std::time::Duration::from_secs(60),
            )
            .await
            .expect("claim recurring job")
            .expect("recurring job");
        db.complete_background_job(claimed.id, "maintenance-worker")
            .await
            .expect("complete recurring job");

        let job = background_job::Entity::find_by_id(id.to_string())
            .one(&db.connection)
            .await
            .expect("query recurring job")
            .expect("recurring job remains");
        assert_eq!(job.state, "pending");
        assert_eq!(job.attempts, 0);
        assert_eq!(job.deferrals, 0);
        assert!(job.next_run_at.is_some());
    }

    #[tokio::test]
    async fn completed_refresh_jobs_reactivate_and_accept_priority_upgrades() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("refresh-jobs.sqlite"))
            .await
            .expect("database");
        let key = "refresh-artist-catalog:ops:10:v1";
        let id = db
            .enqueue_background_job(EnqueueBackgroundJob {
                deduplication_key: key,
                kind: "refresh_artist_catalog",
                payload: serde_json::json!({
                    "tracker": "ops",
                    "artistId": 10,
                    "interactive": false,
                }),
                provider_id: Some("tracker:ops".into()),
                lane: "sync",
                priority: 5,
                max_attempts: 8,
                next_run_at: None,
                parent_id: None,
                recurring_interval_seconds: None,
            })
            .await
            .expect("enqueue refresh");
        background_job::Entity::update_many()
            .col_expr(
                background_job::Column::State,
                sea_orm::sea_query::Expr::value("completed"),
            )
            .filter(background_job::Column::Id.eq(id.to_string()))
            .exec(&db.connection)
            .await
            .expect("complete refresh");

        assert!(
            db.retry_completed_background_job_by_key(key)
                .await
                .expect("reactivate refresh")
        );
        db.enqueue_background_job(EnqueueBackgroundJob {
            deduplication_key: key,
            kind: "refresh_artist_catalog",
            payload: serde_json::json!({
                "tracker": "ops",
                "artistId": 10,
                "interactive": true,
            }),
            provider_id: Some("tracker:ops".into()),
            lane: "sync",
            priority: 35,
            max_attempts: 8,
            next_run_at: None,
            parent_id: None,
            recurring_interval_seconds: None,
        })
        .await
        .expect("upgrade refresh");

        let stored = background_job::Entity::find_by_id(id.to_string())
            .one(&db.connection)
            .await
            .expect("load refresh")
            .expect("refresh exists");
        assert_eq!(stored.state, "pending");
        assert_eq!(stored.priority, 35);
        assert_eq!(
            stored
                .payload_json
                .get("interactive")
                .and_then(serde_json::Value::as_bool),
            Some(true)
        );
        assert_eq!(
            db.background_job_by_key(key)
                .await
                .expect("refresh status")
                .expect("refresh status exists")
                .state,
            crate::model::BackgroundJobState::Pending
        );
    }

    #[tokio::test]
    async fn job_claims_respect_provider_windows_and_in_flight_work() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("provider-claims.sqlite"))
            .await
            .expect("database");
        let mut provider = StoredProviderState {
            id: "tracker:ops".into(),
            display_name: "OPS".into(),
            kind: "tracker".into(),
            state: ProviderCircuitState::Available,
            reason_code: None,
            message: None,
            last_request_at: Some(Utc::now()),
            last_success_at: None,
            last_failure_at: None,
            retry_at: None,
            last_background_request_at: Some(Utc::now()),
            consecutive_failures: 0,
            minimum_interval_ms: 0,
            background_minimum_interval_ms: 60_000,
            max_concurrency: 1,
        };
        db.put_provider_state(&provider)
            .await
            .expect("provider state");
        let transaction = db.begin_write().await.unwrap();
        for index in 0..2_001 {
            let key = format!("provider:{index:04}");
            db.enqueue_background_job_on(
                &transaction,
                EnqueueBackgroundJob {
                    deduplication_key: &key,
                    kind: "provider_job",
                    payload: serde_json::json!({}),
                    provider_id: Some("tracker:ops".into()),
                    lane: "sync",
                    priority: 100,
                    max_attempts: 3,
                    next_run_at: None,
                    parent_id: None,
                    recurring_interval_seconds: None,
                },
            )
            .await
            .expect("provider job");
        }
        transaction.commit().await.unwrap();
        let local_id = db
            .enqueue_background_job(EnqueueBackgroundJob {
                deduplication_key: "local:first",
                kind: "local_job",
                payload: serde_json::json!({}),
                provider_id: None,
                lane: "sync",
                priority: 1,
                max_attempts: 3,
                next_run_at: None,
                parent_id: None,
                recurring_interval_seconds: None,
            })
            .await
            .expect("local job");

        let local = db
            .claim_background_job("local-worker", "sync", std::time::Duration::from_secs(60))
            .await
            .expect("claim")
            .expect("local job is eligible");
        assert_eq!(local.id, local_id);
        db.complete_background_job(local.id, "local-worker")
            .await
            .expect("complete local");
        assert!(
            db.claim_background_job("early-worker", "sync", std::time::Duration::from_secs(60))
                .await
                .expect("early claim")
                .is_none()
        );

        provider.last_background_request_at = Some(Utc::now() - Duration::minutes(2));
        db.put_provider_state(&provider)
            .await
            .expect("provider due");
        let claimed = db
            .claim_background_job(
                "provider-worker",
                "sync",
                std::time::Duration::from_secs(60),
            )
            .await
            .expect("provider claim")
            .expect("provider job due");
        assert_eq!(claimed.provider_id.as_deref(), Some("tracker:ops"));
        assert!(
            db.claim_background_job("other-worker", "sync", std::time::Duration::from_secs(60))
                .await
                .expect("concurrent claim")
                .is_none()
        );
    }

    #[tokio::test]
    async fn background_jobs_are_deduplicated_leased_recovered_and_controllable() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("jobs.sqlite"))
            .await
            .expect("database");
        let request = || EnqueueBackgroundJob {
            deduplication_key: "test:durable-job",
            kind: "test_job",
            payload: serde_json::json!({ "value": 1 }),
            provider_id: None,
            lane: "sync",
            priority: 10,
            max_attempts: 3,
            next_run_at: None,
            parent_id: None,
            recurring_interval_seconds: None,
        };

        let id = db.enqueue_background_job(request()).await.expect("enqueue");
        assert_eq!(
            db.enqueue_background_job(request())
                .await
                .expect("deduplicated enqueue"),
            id
        );
        assert_eq!(
            db.background_jobs_overview(10)
                .await
                .expect("overview")
                .counts
                .pending,
            1
        );

        let claimed = db
            .claim_background_job("worker-one", "sync", std::time::Duration::ZERO)
            .await
            .expect("claim")
            .expect("claimed job");
        assert_eq!(claimed.id, id);
        assert_eq!(
            db.recover_expired_background_jobs().await.expect("recover"),
            1
        );
        let claimed = db
            .claim_background_job("worker-two", "sync", std::time::Duration::from_secs(60))
            .await
            .expect("second claim")
            .expect("recovered job");
        assert_eq!(claimed.id, id);
        assert!(
            !db.heartbeat_background_job(
                id,
                "wrong-worker",
                std::time::Duration::from_secs(60),
                0,
                None,
                Some("wrong owner"),
            )
            .await
            .expect("wrong-owner heartbeat")
        );
        assert!(
            db.heartbeat_background_job(
                id,
                "worker-two",
                std::time::Duration::from_secs(60),
                1,
                Some(2),
                Some("working"),
            )
            .await
            .expect("owned heartbeat")
        );
        assert_eq!(
            db.release_background_job_lease("worker-two")
                .await
                .expect("release on shutdown"),
            1
        );
        let claimed = db
            .claim_background_job("worker-three", "sync", std::time::Duration::from_secs(60))
            .await
            .expect("third claim")
            .expect("released job");
        assert_eq!(claimed.id, id);
        assert!(db.cancel_background_job(id).await.expect("cancel"));
        db.complete_background_job(id, "worker-three")
            .await
            .expect("stale completion ignored");
        assert_eq!(
            db.background_jobs_overview(10)
                .await
                .expect("overview")
                .jobs[0]
                .state,
            crate::model::BackgroundJobState::Cancelled
        );

        assert!(
            db.retry_failed_background_job(id)
                .await
                .expect("manual retry")
        );
        let claimed = db
            .claim_background_job("worker-four", "sync", std::time::Duration::from_secs(60))
            .await
            .expect("fourth claim")
            .expect("retried job");
        db.complete_background_job(claimed.id, "worker-four")
            .await
            .expect("complete");
        assert_eq!(
            db.background_jobs_overview(10)
                .await
                .expect("overview")
                .jobs[0]
                .state,
            crate::model::BackgroundJobState::Completed
        );
    }

    #[tokio::test]
    async fn concurrent_job_enqueues_are_serialized_and_deduplicated() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("concurrent-jobs.sqlite"))
            .await
            .expect("database");
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..32 {
            let db = db.clone();
            tasks.spawn(async move {
                db.enqueue_background_job(EnqueueBackgroundJob {
                    deduplication_key: "test:concurrent-job",
                    kind: "test_job",
                    payload: serde_json::json!({ "value": 1 }),
                    provider_id: None,
                    lane: "sync",
                    priority: 10,
                    max_attempts: 3,
                    next_run_at: None,
                    parent_id: None,
                    recurring_interval_seconds: None,
                })
                .await
            });
        }
        let mut ids = std::collections::HashSet::new();
        while let Some(result) = tasks.join_next().await {
            ids.insert(result.expect("task").expect("enqueue"));
        }
        assert_eq!(ids.len(), 1);
        assert_eq!(
            db.background_jobs_overview(10)
                .await
                .expect("overview")
                .counts
                .pending,
            1
        );
    }

    #[tokio::test]
    async fn domain_changes_enqueue_background_work_transactionally() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("transactional-jobs.sqlite"))
            .await
            .expect("database");

        db.enqueue_track_index_with_priority("ops", 42, 20)
            .await
            .expect("track index");
        db.ensure_single_coverage("ops", 42)
            .await
            .expect("single coverage");
        let overview = db.background_jobs_overview(10).await.expect("overview");
        assert_eq!(overview.counts.pending, 2);
        assert!(
            overview
                .jobs
                .iter()
                .any(|job| job.kind == "index_tracklist")
        );
        assert!(
            overview
                .jobs
                .iter()
                .any(|job| job.kind == "compute_single_coverage")
        );
    }

    #[tokio::test]
    async fn library_deduplication_seeding_is_batched_durable_and_idempotent() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("library-deduplication.sqlite"))
            .await
            .expect("database");
        let artists = vec![("ops".to_owned(), 10), ("ops".to_owned(), 20)];
        let singles = vec![("ops".to_owned(), 100), ("ops".to_owned(), 200)];

        db.ensure_artist_catalog_refreshes(&artists)
            .await
            .expect("artist catalogs");
        db.seed_single_deduplications(&singles)
            .await
            .expect("single coverage dependencies");
        db.ensure_artist_catalog_refreshes(&artists)
            .await
            .expect("duplicate artist catalogs");
        db.seed_single_deduplications(&singles)
            .await
            .expect("duplicate single coverage dependencies");

        let overview = db.background_jobs_overview(20).await.expect("overview");
        assert_eq!(overview.counts.pending, 6);
        for key in [
            "refresh-artist-catalog:ops:10:v1",
            "refresh-artist-catalog:ops:20:v1",
            "track-index:ops:100:v2",
            "track-index:ops:200:v2",
            "single-coverage:ops:100:v2",
            "single-coverage:ops:200:v2",
        ] {
            assert!(
                overview.jobs.iter().any(|job| job.deduplication_key == key),
                "missing durable job {key}"
            );
        }
    }

    #[tokio::test]
    async fn first_download_completion_enqueues_one_debounced_plex_scan() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("plex-jobs.sqlite"))
            .await
            .expect("database");
        let target = PlexScanTarget {
            section_id: 4,
            root: "/downloads/ops".into(),
        };
        let mut live = LiveDownloadStatus {
            client: "music".into(),
            info_hash: "abcdef0123456789abcdef0123456789abcdef01".into(),
            state: ClientDownloadState::Downloading,
            client_state: "downloading".into(),
            diagnostic: None,
            progress: 0.5,
            size: 100,
            downloaded: 50,
            uploaded: 0,
            download_speed: 1,
            upload_speed: 0,
            eta: Some(60),
            ratio: 0.0,
            save_path: "/downloads/ops/Artist/Album".into(),
            content_path: Some("/downloads/ops/Artist/Album".into()),
            added_at: None,
            completed_at: None,
        };

        db.observe_download(&live, None, None, Some(&target))
            .await
            .expect("observe incomplete");
        assert_eq!(
            db.active_background_jobs_by_kind("notify_plex")
                .await
                .expect("active jobs"),
            0
        );

        live.state = ClientDownloadState::Seeding;
        live.client_state = "stalledUP".into();
        live.progress = 1.0;
        live.downloaded = 100;
        live.completed_at = Some(Utc::now());
        db.observe_download(&live, None, None, Some(&target))
            .await
            .expect("observe completion");
        db.observe_download(&live, None, None, Some(&target))
            .await
            .expect("observe repeated completion");

        let overview = db.background_jobs_overview(10).await.expect("overview");
        let jobs = overview
            .jobs
            .iter()
            .filter(|job| job.kind == "notify_plex")
            .collect::<Vec<_>>();
        assert_eq!(jobs.len(), 1);
        assert!(jobs[0].next_run_at.is_some());
    }

    #[tokio::test]
    async fn migrates_and_keeps_multi_client_hash_associations() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("wotbox.sqlite"))
            .await
            .expect("database");
        let hash = "abcdef0123456789abcdef0123456789abcdef01";

        db.seed_download_link("one", hash, "ops", Some(10), 20, false)
            .await
            .expect("first link");
        db.seed_download_link("two", hash, "ops", Some(10), 20, false)
            .await
            .expect("second link");

        assert!(db.get_link("one", hash).await.expect("lookup").is_some());
        assert!(db.get_link("two", hash).await.expect("lookup").is_some());
        assert_eq!(db.index_counts().await.expect("counts").pending, 2);
    }

    #[tokio::test]
    async fn persists_runtime_preferences() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("wotbox.sqlite"))
            .await
            .expect("database");
        let mut preferences = crate::model::RuntimePreferences::default();
        preferences.release.quality_cutoff_index = 3;
        db.put_runtime_preferences(&preferences)
            .await
            .expect("save preferences");
        assert_eq!(
            db.get_runtime_preferences()
                .await
                .expect("load preferences"),
            preferences
        );
    }

    #[tokio::test]
    async fn external_release_links_reuse_manual_decisions_and_invalidate_stale_auto_decisions() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("wotbox.sqlite"))
            .await
            .expect("database");
        let release_id = Uuid::new_v4();
        db.put_external_release_link(
            "apple",
            "42",
            release_id,
            "auto",
            "current",
            Some(0.93),
            serde_json::json!({"alias": "edition"}),
        )
        .await
        .expect("put auto link");
        assert_eq!(
            db.external_release_link("apple", "42", "current")
                .await
                .expect("current link"),
            Some(release_id)
        );
        assert_eq!(
            db.external_release_link("apple", "42", "changed")
                .await
                .expect("stale link"),
            None
        );

        db.put_external_release_link(
            "apple",
            "42",
            release_id,
            "manual",
            "old identity",
            None,
            serde_json::json!({}),
        )
        .await
        .expect("put manual link");
        assert_eq!(
            db.external_release_link("apple", "42", "changed again")
                .await
                .expect("manual link"),
            Some(release_id)
        );
    }

    fn sample_pack_item() -> ChannelPackItem {
        ChannelPackItem {
            ordinal: 1,
            source: RecommendationSource {
                id: "apple:42".into(),
                rank: 1,
                artist: "Artist".into(),
                title: "Album".into(),
                year: Some(2026),
                artwork: None,
                url: None,
                mbid: None,
                score: None,
                catalog_country: None,
                substituted_from: None,
                trumped_downloads: Vec::new(),
                lookup_files: Vec::new(),
            },
            match_state: RecommendationMatchState::Unmatched,
            release: None,
            variants: Vec::new(),
            candidates: Vec::new(),
            downloads: Vec::new(),
            plan_state: PackItemPlanState::Unmatched,
            plan: None,
            replacement: None,
            reason: Some("Unavailable".into()),
            job_id: None,
            job: None,
            acquisition: None,
            fulfillment: None,
            disposition: Default::default(),
            selectable: false,
        }
    }

    #[tokio::test]
    async fn persists_channel_configuration_and_immutable_pack_items() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("wotbox.sqlite"))
            .await
            .expect("database");
        db.ensure_default_channels().await.expect("seed channels");
        let channels = db.list_channels().await.expect("channels");
        assert_eq!(channels.len(), 4);
        let library_albums = channels
            .iter()
            .find(|channel| channel.id == "library_albums")
            .expect("library albums");
        assert!(!library_albums.enabled);
        crate::channel::validate_channel_refresh(library_albums, false)
            .expect("manual refresh without external credentials");
        assert!(
            !channels
                .iter()
                .find(|channel| channel.id == "country_chart")
                .expect("chart")
                .enabled
        );
        assert!(
            channels
                .iter()
                .find(|channel| channel.id == "trumped_downloads")
                .expect("trumped downloads")
                .enabled
        );
        let item = sample_pack_item();
        let id = db
            .create_channel_pack("country_chart", "AU Top 100", false, "fingerprint", &[item])
            .await
            .expect("create pack");
        let pack = db
            .get_channel_pack(id, "fingerprint")
            .await
            .expect("load pack")
            .expect("pack");
        assert_eq!(pack.items.len(), 1);
        assert_eq!(pack.summary.skipped, 1);
        assert!(!pack.plan_stale);
        assert!(
            db.get_channel_pack(id, "changed")
                .await
                .expect("load stale pack")
                .expect("pack")
                .plan_stale
        );
    }

    #[tokio::test]
    async fn pack_decision_rolls_back_and_replays_the_winning_work() {
        use super::PackDecisionResult;
        use crate::model::{
            ChannelPackDecision, DownloadProfile, PlannedDownload, RuntimePreferences,
        };

        let dir = tempdir().unwrap();
        let db = Database::open(&dir.path().join("decisions.sqlite"))
            .await
            .unwrap();
        db.ensure_default_channels().await.unwrap();
        let mut item = sample_pack_item();
        item.selectable = true;
        item.plan = Some(PlannedDownload {
            tracker: "ops".into(),
            torrent_id: 42,
            profile: "music".into(),
            use_token: false,
            token_cost: 0,
            size: None,
            format: None,
            encoding: None,
            media: None,
        });
        let id = db
            .create_channel_pack(
                "country_chart",
                "Test pack",
                false,
                "current",
                &[item.clone()],
            )
            .await
            .unwrap();
        let pack = db.get_channel_pack(id, "current").await.unwrap().unwrap();
        let profiles = std::collections::HashMap::from([(
            "music".to_owned(),
            DownloadProfile {
                name: "music".into(),
                client: "client".into(),
                save_path: "/music".into(),
                tag: String::new(),
                start_paused: false,
            },
        )]);
        let preferences = RuntimePreferences::default();
        let accept = serde_json::json!({"decision": "accepted", "version": pack.plan_version});
        let reject = serde_json::json!({"decision": "rejected", "version": pack.plan_version});
        let revision = db.pack_input_revision().await.unwrap();
        let free_bytes = std::collections::HashMap::new();
        let mut invalid = pack.clone();
        item.ordinal += 1;
        invalid.items.push(item);
        assert!(
            db.commit_channel_pack_decision(
                invalid,
                accept.clone(),
                None,
                Some(revision),
                "current",
                ChannelPackDecision::Accepted,
                &preferences,
                &profiles,
                &free_bytes,
            )
            .await
            .is_err()
        );
        assert!(db.list_jobs().await.unwrap().is_empty());
        assert!(db.pack_receipt(id, &accept).await.unwrap().is_none());

        let (accepted, rejected) = tokio::join!(
            db.commit_channel_pack_decision(
                pack.clone(),
                accept.clone(),
                None,
                Some(revision),
                "current",
                ChannelPackDecision::Accepted,
                &preferences,
                &profiles,
                &free_bytes,
            ),
            db.commit_channel_pack_decision(
                pack,
                reject.clone(),
                None,
                None,
                "current",
                ChannelPackDecision::Rejected,
                &preferences,
                &profiles,
                &free_bytes,
            ),
        );
        let jobs = db.list_jobs().await.unwrap();
        match (accepted.unwrap(), rejected.unwrap()) {
            (PackDecisionResult::Committed(result), PackDecisionResult::Conflict) => {
                assert_eq!(jobs.len(), 1);
                assert_eq!(result.jobs[0].id, jobs[0].id);
                assert!(matches!(db.pack_receipt(id, &accept).await.unwrap(),
                    Some(PackDecisionResult::Committed(replay)) if replay.jobs[0].id == jobs[0].id));
                assert_eq!(
                    db.download_destination(jobs[0].id)
                        .await
                        .unwrap()
                        .unwrap()
                        .save_path,
                    "/music"
                );
            }
            (PackDecisionResult::Conflict, PackDecisionResult::Committed(_)) => {
                assert!(jobs.is_empty())
            }
            _ => panic!("one decision must win"),
        }
        assert_eq!(db.change_events_after(0, 10).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn independent_packs_share_destination_capacity_and_failed_decisions_roll_back() {
        use super::PackDecisionResult;
        use crate::model::{
            ChannelPackDecision, DownloadProfile, PlannedDownload, RuntimePreferences,
        };
        let dir = tempdir().unwrap();
        let db = Database::open(&dir.path().join("reservations.sqlite"))
            .await
            .unwrap();
        db.ensure_default_channels().await.unwrap();
        let profiles = std::collections::HashMap::from([(
            "music".to_owned(),
            DownloadProfile {
                name: "music".into(),
                client: "client".into(),
                save_path: "/music".into(),
                tag: String::new(),
                start_paused: false,
            },
        )]);
        let free = std::collections::HashMap::from([("client".into(), 100)]);
        let preferences = RuntimePreferences::default();
        for torrent_id in [42, 43] {
            let mut item = sample_pack_item();
            item.selectable = true;
            item.plan = Some(PlannedDownload {
                tracker: "ops".into(),
                torrent_id,
                profile: "music".into(),
                use_token: false,
                token_cost: 0,
                size: Some(60),
                format: None,
                encoding: None,
                media: None,
            });
            let id = db
                .create_channel_pack("country_chart", "Test pack", false, "current", &[item])
                .await
                .unwrap();
            let pack = db.get_channel_pack(id, "current").await.unwrap().unwrap();
            let request = serde_json::json!({"decision": "accepted", "version": pack.plan_version});
            let revision = db.pack_input_revision().await.unwrap();
            let result = db
                .commit_channel_pack_decision(
                    pack,
                    request.clone(),
                    None,
                    Some(revision),
                    "current",
                    ChannelPackDecision::Accepted,
                    &preferences,
                    &profiles,
                    &free,
                )
                .await
                .unwrap();
            if torrent_id == 42 {
                assert!(matches!(result, PackDecisionResult::Committed(_)));
            } else {
                assert!(
                    matches!(result, PackDecisionResult::CapacityChanged(client) if client == "client")
                );
                assert!(db.pack_receipt(id, &request).await.unwrap().is_none());
                assert_eq!(
                    db.get_channel_pack(id, "current")
                        .await
                        .unwrap()
                        .unwrap()
                        .decision,
                    ChannelPackDecision::Open
                );
            }
        }
        assert_eq!(db.list_jobs().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn upgrades_queued_work_and_protects_legacy_partial_decisions_on_restart() {
        use crate::{
            api::AppState,
            config::Config,
            model::{ChannelPackDecision, RuntimePreferences},
        };

        let dir = tempdir().unwrap();
        let file = dir.path().join("upgrade.sqlite");
        let raw = SeaDatabase::connect(format!("sqlite://{}?mode=rwc", file.display()))
            .await
            .unwrap();
        Migrator::up(&raw, Some(23)).await.unwrap();
        let legacy = Database {
            connection: super::SnapshotConnection::new(raw),
            library_status: Default::default(),
        };
        legacy.ensure_default_channels().await.unwrap();
        let pack_id = legacy
            .create_channel_pack(
                "country_chart",
                "Legacy",
                false,
                "current",
                &[sample_pack_item()],
            )
            .await
            .unwrap();
        let key = format!("channel-pack:{pack_id}:item:1:plan:1");
        let job = legacy
            .create_job("ops", 55, "old-profile", true, Some(&key))
            .await
            .unwrap()
            .0;
        legacy
            .set_job_state(job.id, crate::model::DownloadState::Submitting, None)
            .await
            .unwrap();
        let leased = legacy
            .claim_background_job("expired-worker", "download", std::time::Duration::ZERO)
            .await
            .unwrap()
            .unwrap();
        let stages = dir.path().join("download-staging");
        std::fs::create_dir(&stages).unwrap();
        let staged_path = stages.join(format!("{}.torrent", job.id));
        crate::submission::write_staged_download(&staged_path, b"d4:infod4:name4:testee").unwrap();
        // Interrupt a late migration and verify both the earlier schema changes
        // and their migration records roll back, so reopening can retry.
        legacy
            .connection
            .execute_unprepared("CREATE TABLE library_status_revision (id INTEGER PRIMARY KEY)")
            .await
            .unwrap();
        assert!(Database::open(&file).await.is_err());
        let state = legacy
            .connection
            .query_one_raw(Statement::from_string(
                legacy.connection.get_database_backend(),
                "SELECT (SELECT count(*) FROM seaql_migrations) AS migrations,
                        (SELECT count(*) FROM sqlite_master
                         WHERE name = 'pack_capacity_reservations') AS reservations_schema",
            ))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state.try_get::<i64>("", "migrations").unwrap(), 23);
        assert_eq!(state.try_get::<i64>("", "reservations_schema").unwrap(), 0);
        legacy
            .connection
            .execute_unprepared("DROP TABLE library_status_revision")
            .await
            .unwrap();
        drop(legacy);

        let config = Config {
            database_path: file,
            ..Config::default()
        };
        for _ in 0..2 {
            let state = AppState::new(&config).await.unwrap();
            assert!(staged_path.exists());
            let job = state.db.get_job(job.id).await.unwrap().unwrap();
            assert_eq!(job.state, crate::model::DownloadState::Submitting);
            let pack = state
                .db
                .get_channel_pack(pack_id, "current")
                .await
                .unwrap()
                .unwrap();
            let result = state
                .db
                .commit_channel_pack_decision(
                    pack,
                    serde_json::json!({"decision":"accepted","version":1}),
                    None,
                    None,
                    "current",
                    ChannelPackDecision::Accepted,
                    &RuntimePreferences::default(),
                    &std::collections::HashMap::new(),
                    &std::collections::HashMap::new(),
                )
                .await
                .unwrap();
            assert!(matches!(result, super::PackDecisionResult::Conflict));
            assert_eq!(state.db.list_jobs().await.unwrap().len(), 1);
            state.db.recover_expired_background_jobs().await.unwrap();
            assert!(
                !state
                    .db
                    .owns_background_job(leased.id, "expired-worker")
                    .await
                    .unwrap()
            );
        }
    }

    #[tokio::test]
    async fn read_snapshot_holds_its_cursor_across_a_concurrent_commit() {
        let dir = tempdir().unwrap();
        let db = Database::open(&dir.path().join("snapshot.sqlite"))
            .await
            .unwrap();
        let first = db.append_change_event("activity", "initial").await.unwrap();
        let (cursor, (records, later)) = db
            .read_snapshot(async {
                let writer = db.clone();
                let later = tokio::spawn(async move {
                    writer
                        .append_change_event("activity", "later")
                        .await
                        .unwrap()
                })
                .await
                .unwrap();
                (db.change_events_after(0, 10).await.unwrap(), later)
            })
            .await
            .unwrap();
        assert_eq!(cursor, first);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].id, first);
        db.prune_change_events(Utc::now() + Duration::minutes(1))
            .await
            .unwrap();
        assert_eq!(db.latest_change_cursor().await.unwrap(), later);
    }

    #[tokio::test]
    async fn reused_download_request_key_requires_the_same_request() {
        let dir = tempdir().unwrap();
        let db = Database::open(&dir.path().join("requests.sqlite"))
            .await
            .unwrap();
        let job = db
            .create_job("ops", 42, "music", false, Some("one"))
            .await
            .unwrap()
            .0;
        assert_eq!(
            db.create_job("ops", 42, "music", false, Some("two"))
                .await
                .unwrap()
                .0
                .id,
            job.id
        );
        let error = db
            .create_job("ops", 43, "music", false, Some("two"))
            .await
            .unwrap_err();
        assert!(error.is::<super::DownloadRequestConflict>());
        assert_eq!(db.list_jobs().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn recovers_interrupted_channel_runs_with_visible_retry_state() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("wotbox.sqlite"))
            .await
            .expect("database");
        db.ensure_default_channels().await.expect("seed channels");
        let run = db
            .create_channel_run("country_chart", ChannelRunTrigger::Scheduled)
            .await
            .expect("create run")
            .expect("new run");

        assert!(
            db.background_job_by_key(&format!("channel-refresh:{}", run.id))
                .await
                .unwrap()
                .is_some()
        );
        db.recover_channel_runs().await.unwrap();
        assert_eq!(
            db.get_channel_run(run.id).await.unwrap().unwrap().status,
            ChannelRunStatus::Running
        );
        background_job::Entity::delete_many()
            .filter(
                background_job::Column::DeduplicationKey.eq(format!("channel-refresh:{}", run.id)),
            )
            .exec(&db.connection)
            .await
            .unwrap();

        db.recover_channel_runs().await.expect("recover runs");

        let recovered = db
            .get_channel_run(run.id)
            .await
            .expect("load run")
            .expect("run");
        assert_eq!(recovered.status, ChannelRunStatus::Failed);
        assert!(
            recovered
                .error
                .as_deref()
                .is_some_and(|error| error.contains("restarted"))
        );
        let channel = db
            .get_channel("country_chart")
            .await
            .expect("load channel")
            .expect("channel");
        assert_eq!(channel.failure_count, 1);
        assert!(
            channel
                .last_error
                .as_deref()
                .is_some_and(|error| error.contains("restarted"))
        );
    }

    #[tokio::test]
    async fn channel_runs_expose_provider_wait_progress_and_retry_time() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("channel-wait.sqlite"))
            .await
            .expect("database");
        db.ensure_default_channels().await.expect("seed channels");
        let run = db
            .create_channel_run("trumped_downloads", ChannelRunTrigger::Manual)
            .await
            .expect("create run")
            .expect("new run");
        let retry_at = Utc::now() + Duration::minutes(15);

        db.wait_channel_run_for_provider(
            run.id,
            12,
            53,
            "tracker:ops is temporarily limited",
            retry_at,
        )
        .await
        .expect("wait for provider");

        let waiting = db
            .get_channel_run(run.id)
            .await
            .expect("load run")
            .expect("run exists");
        assert_eq!(
            waiting.phase,
            Some(crate::model::ChannelRunPhase::WaitingProvider)
        );
        assert_eq!(waiting.progress_completed, 12);
        assert_eq!(waiting.progress_total, Some(53));
        assert_eq!(waiting.retry_at, Some(retry_at));
    }

    #[tokio::test]
    async fn failed_download_jobs_can_be_retried_with_a_new_idempotency_key() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("wotbox.sqlite"))
            .await
            .expect("database");
        let (job, created) = db
            .create_job("ops", 3026589, "ops", false, Some("first-request"))
            .await
            .expect("create job");
        assert!(created);
        let submission_key = format!("submit-download:{}:v1", job.id);
        let submission = background_job::Entity::find()
            .filter(background_job::Column::DeduplicationKey.eq(&submission_key))
            .one(&db.connection)
            .await
            .expect("submission lookup")
            .expect("durable submission");
        assert_eq!(submission.state, "pending");
        assert_eq!(submission.lane, "download");
        db.set_job_state(
            job.id,
            crate::model::DownloadState::Failed,
            Some(("download_failed", "tracker omitted its info hash")),
        )
        .await
        .expect("fail job");

        let (replayed, created) = db
            .create_job("ops", 3026589, "ops", false, Some("first-request"))
            .await
            .expect("replay job");
        assert!(!created);
        assert_eq!(replayed.state, crate::model::DownloadState::Failed);

        let (retried, created) = db
            .create_job("ops", 3026589, "ops", true, Some("retry-request"))
            .await
            .expect("retry job");
        assert!(created);
        assert_eq!(retried.id, job.id);
        assert_eq!(retried.state, crate::model::DownloadState::Queued);
        assert!(retried.use_token);
        assert!(retried.error_message.is_none());
        let submission = background_job::Entity::find()
            .filter(background_job::Column::DeduplicationKey.eq(&submission_key))
            .one(&db.connection)
            .await
            .expect("submission lookup")
            .expect("durable submission");
        assert_eq!(submission.state, "pending");
        assert_eq!(
            db.get_job(job.id)
                .await
                .expect("job lookup")
                .expect("job")
                .state,
            crate::model::DownloadState::Queued
        );
    }

    #[tokio::test]
    async fn pages_only_linked_downloads_in_client_added_order() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("wotbox.sqlite"))
            .await
            .expect("database");
        let canonical = CanonicalTorrent {
            release: ReleaseSummary {
                id: None,
                tracker: "ops".into(),
                group_id: 10,
                title: "Indexed release".into(),
                artist: Some("Artist".into()),
                artists: vec![fallback_artist_credit("ops", "Artist")],
                year: Some(2026),
                artwork: None,
                release_type: Some("Album".into()),
                sources: vec![crate::model::ReleaseSource {
                    tracker: "ops".into(),
                    group_id: 10,
                    match_score: 1.0,
                }],
                album_coverage: None,
            },
            variant: TorrentVariant {
                tracker: "ops".into(),
                torrent_id: 20,
                group_id: 10,
                info_hash: None,
                format: Some("FLAC".into()),
                encoding: Some("Lossless".into()),
                media: Some("WEB".into()),
                size: Some(100),
                seeders: None,
                leechers: None,
                snatched: None,
                freeleech: false,
                leech_status: crate::model::LeechStatus::Regular,
                can_use_token: false,
                token_eligibility_known: false,
                eligibility: None,
                remaster_title: None,
                downloads: Vec::new(),
                library: None,
            },
            tags: Vec::new(),
            description: None,
            record_label: None,
        };
        db.put_canonical(&canonical, Utc::now(), Utc::now() + Duration::hours(1))
            .await
            .expect("canonical");
        let base = Utc::now() - Duration::minutes(10);
        for (index, hash) in ["aaa", "bbb", "ccc"].into_iter().enumerate() {
            db.seed_download_link("music", hash, "ops", Some(10), 20, true)
                .await
                .expect("seed link");
            db.observe_download(
                &LiveDownloadStatus {
                    client: "music".into(),
                    info_hash: hash.into(),
                    state: ClientDownloadState::Downloading,
                    client_state: "downloading".into(),
                    diagnostic: None,
                    progress: 0.5,
                    size: 100,
                    downloaded: 50,
                    uploaded: 0,
                    download_speed: 1,
                    upload_speed: 0,
                    eta: Some(50),
                    ratio: 0.0,
                    save_path: "/downloads/ops".into(),
                    content_path: Some(format!("/downloads/ops/{hash}")),
                    added_at: Some(base + Duration::minutes(index as i64)),
                    completed_at: None,
                },
                Some("home.opsfet.ch"),
                Some("ops"),
                None,
            )
            .await
            .expect("observe link");
        }
        db.observe_download(
            &LiveDownloadStatus {
                client: "music".into(),
                info_hash: "unconfigured".into(),
                state: ClientDownloadState::Downloading,
                client_state: "downloading".into(),
                diagnostic: None,
                progress: 0.1,
                size: 100,
                downloaded: 10,
                uploaded: 0,
                download_speed: 1,
                upload_speed: 0,
                eta: Some(90),
                ratio: 0.0,
                save_path: "/downloads/other".into(),
                content_path: Some("/downloads/other/unconfigured".into()),
                added_at: Some(Utc::now()),
                completed_at: None,
            },
            None,
            None,
            None,
        )
        .await
        .expect("observe unconfigured");

        let (page, total) = db
            .list_indexed_downloads(Some("music"), 1, 1)
            .await
            .expect("page");
        assert_eq!(total, 3);
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].info_hash, "bbb");
        assert!(page[0].live.is_some());
    }

    #[tokio::test]
    async fn download_snapshot_mutations_cross_bounded_transaction_batches() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("download-batches.sqlite"))
            .await
            .expect("database");
        let download_count = DOWNLOAD_WRITE_BATCH_SIZE * 2 + 3;
        let observations = (0..download_count)
            .map(|index| {
                let info_hash = format!("{index:040x}");
                DownloadObservation {
                    torrent_name: Some(format!("Download {index}")),
                    live: LiveDownloadStatus {
                        client: "music".into(),
                        info_hash,
                        state: ClientDownloadState::Downloading,
                        client_state: "downloading".into(),
                        diagnostic: None,
                        progress: 0.5,
                        size: 100,
                        downloaded: 50,
                        uploaded: 0,
                        download_speed: 1,
                        upload_speed: 0,
                        eta: Some(50),
                        ratio: 0.0,
                        save_path: "/downloads/music".into(),
                        content_path: None,
                        added_at: Some(Utc::now()),
                        completed_at: None,
                    },
                    announce_host: None,
                    tracker: None,
                    plex_target: None,
                }
            })
            .collect::<Vec<_>>();

        db.observe_downloads(&observations)
            .await
            .expect("batched observations");
        assert_eq!(
            download_release_link::Entity::find()
                .count(&db.connection)
                .await
                .expect("observed links"),
            download_count as u64
        );

        let removed = observations[..DOWNLOAD_WRITE_BATCH_SIZE + 1]
            .iter()
            .map(|observation| observation.live.info_hash.clone())
            .collect::<Vec<_>>();
        db.mark_downloads_removed("music", &removed)
            .await
            .expect("batched removals");
        assert_eq!(
            download_release_link::Entity::find()
                .count(&db.connection)
                .await
                .expect("remaining links"),
            (download_count - removed.len()) as u64
        );

        db.complete_client_scan("music", Utc::now() + Duration::seconds(1))
            .await
            .expect("batched full-scan cleanup");
        assert_eq!(
            download_release_link::Entity::find()
                .count(&db.connection)
                .await
                .expect("cleaned links"),
            0
        );
        assert!(
            download_client_scan::Entity::find_by_id("music")
                .one(&db.connection)
                .await
                .expect("scan state")
                .is_some()
        );
    }

    #[tokio::test]
    async fn release_level_matches_leave_torrent_identity_unknown_but_complete_import_review() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("release-match.sqlite"))
            .await
            .expect("database");
        let canonical = CanonicalTorrent {
            release: ReleaseSummary {
                id: None,
                tracker: "ops".into(),
                group_id: 10,
                title: "Afterglow".into(),
                artist: Some("Sleep Theory".into()),
                artists: vec![fallback_artist_credit("ops", "Sleep Theory")],
                year: Some(2025),
                artwork: None,
                release_type: Some("Album".into()),
                sources: vec![crate::model::ReleaseSource {
                    tracker: "ops".into(),
                    group_id: 10,
                    match_score: 1.0,
                }],
                album_coverage: None,
            },
            variant: TorrentVariant {
                tracker: "ops".into(),
                torrent_id: 20,
                group_id: 10,
                info_hash: None,
                format: Some("FLAC".into()),
                encoding: Some("Lossless".into()),
                media: Some("WEB".into()),
                size: Some(100),
                seeders: None,
                leechers: None,
                snatched: None,
                freeleech: false,
                leech_status: crate::model::LeechStatus::Regular,
                can_use_token: false,
                token_eligibility_known: false,
                eligibility: None,
                remaster_title: None,
                downloads: Vec::new(),
                library: None,
            },
            tags: Vec::new(),
            description: None,
            record_label: None,
        };
        db.put_canonical(&canonical, Utc::now(), Utc::now() + Duration::hours(1))
            .await
            .expect("canonical");
        let release_id = db.list_release_summaries().await.expect("releases")[0]
            .id
            .expect("release id");
        let live = LiveDownloadStatus {
            client: "music".into(),
            info_hash: "redhash".into(),
            state: ClientDownloadState::Seeding,
            client_state: "stalledUP".into(),
            diagnostic: None,
            progress: 1.0,
            size: 100,
            downloaded: 100,
            uploaded: 50,
            download_speed: 0,
            upload_speed: 0,
            eta: None,
            ratio: 0.5,
            save_path: "/downloads/red".into(),
            content_path: Some("/downloads/red/Afterglow".into()),
            added_at: Some(Utc::now()),
            completed_at: Some(Utc::now()),
        };
        db.observe_downloads(&[DownloadObservation {
            torrent_name: Some("Sleep Theory — Afterglow (2025) [WEB-FLAC 24-48]".into()),
            live: live.clone(),
            announce_host: Some("flacsfor.me".into()),
            tracker: None,
            plex_target: None,
        }])
        .await
        .expect("observation");
        db.set_automatic_release_match("music", "redhash", release_id, Some("red"))
            .await
            .expect("automatic match");
        db.sync_import_tasks().await.expect("sync imports");

        let (downloads, total) = db
            .list_indexed_downloads(Some("music"), 10, 0)
            .await
            .expect("downloads");
        assert_eq!(total, 1);
        assert_eq!(downloads[0].release.value.title, "Afterglow");
        assert!(downloads[0].variant.is_none());
        let library = db.list_library_records().await.expect("library");
        assert_eq!(library.len(), 1);
        assert!(library[0].variant.is_none());
        assert_eq!(library[0].release.value.id, Some(release_id));
        let imports = db.list_imports(10, 0).await.expect("imports");
        assert_eq!(imports.counts.review, 0);
        assert_eq!(imports.counts.complete, 1);

        db.observe_downloads(&[DownloadObservation {
            torrent_name: Some("Sleep Theory — Afterglow (2025) [WEB-FLAC 24-48]".into()),
            live,
            announce_host: Some("flacsfor.me".into()),
            tracker: Some("red".into()),
            plex_target: None,
        }])
        .await
        .expect("configured tracker observation");
        assert!(
            db.background_job_by_key("resolve-hash:red:redhash:v3")
                .await
                .expect("resolution job")
                .is_some(),
            "release-level matches must be replaced by exact tracker hash resolution"
        );
        assert_eq!(
            db.links_for_tracker_hash("red", "redhash")
                .await
                .expect("resolvable links")
                .len(),
            1,
            "the resolver must include linked records without exact torrent identity"
        );
    }

    #[tokio::test]
    async fn persists_negative_results_and_recovers_in_progress_links() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("wotbox.sqlite"))
            .await
            .expect("database");
        let hash = "abcdef0123456789abcdef0123456789abcdef01";
        db.seed_download_link("music", hash, "ops", None, 20, false)
            .await
            .expect("link");
        let model =
            download_release_link::Entity::find_by_id(("music".to_owned(), hash.to_owned()))
                .one(&db.connection)
                .await
                .expect("lookup link")
                .expect("link");
        let mut active = model.into_active_model();
        active.first_seen_at = Set((Utc::now() - Duration::hours(25)).to_rfc3339());
        active.update(&db.connection).await.expect("age link");

        db.set_link_failure("music", hash, true, "not_found", "not found")
            .await
            .expect("negative result");
        let link = db
            .get_link("music", hash)
            .await
            .expect("lookup")
            .expect("link");
        assert_eq!(link.resolution_state, "not_found");
        assert!(db.due_links(10).await.expect("due links").is_empty());
        assert!(db.retry_link("music", hash).await.expect("retry"));

        db.set_link_resolving("music", hash)
            .await
            .expect("resolving");
        db.recover_resolving_links().await.expect("recover");
        assert_eq!(
            db.get_link("music", hash)
                .await
                .expect("lookup")
                .expect("link")
                .resolution_state,
            "pending"
        );
    }

    #[tokio::test]
    async fn lists_only_completed_downloads_with_explicit_unregistered_evidence() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("wotbox.sqlite"))
            .await
            .expect("database");
        let hash = "abcdef0123456789abcdef0123456789abcdef01";
        db.seed_download_link("music", hash, "ops", None, 20, false)
            .await
            .expect("link");
        let model =
            download_release_link::Entity::find_by_id(("music".to_owned(), hash.to_owned()))
                .one(&db.connection)
                .await
                .expect("lookup link")
                .expect("link");
        let mut active = model.into_active_model();
        active.torrent_name = Set(Some("Artist - Album (2026) [FLAC]".into()));
        active.library_added_at = Set(Some(Utc::now().to_rfc3339()));
        active.update(&db.connection).await.expect("complete link");

        db.set_link_failure("music", hash, true, "torrent_unregistered", "unregistered")
            .await
            .expect("unregistered result");
        let downloads = db
            .unregistered_downloads()
            .await
            .expect("unregistered downloads");
        assert_eq!(downloads.len(), 1);
        assert_eq!(
            downloads[0].torrent_name.as_deref(),
            Some("Artist - Album (2026) [FLAC]")
        );
        assert_eq!(
            db.downloaded_torrent_ids("ops", &[20, 21])
                .await
                .expect("downloaded torrent ids"),
            vec![20]
        );
        assert!(
            db.downloaded_torrent_ids("red", &[20])
                .await
                .expect("other tracker ids")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn keeps_completed_library_links_when_the_client_no_longer_reports_them() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("wotbox.sqlite"))
            .await
            .expect("database");
        let hash = "abcdef0123456789abcdef0123456789abcdef01";
        let canonical = CanonicalTorrent {
            release: ReleaseSummary {
                id: None,
                tracker: "ops".into(),
                group_id: 10,
                title: "A Complete Release".into(),
                artist: Some("The Artist".into()),
                artists: vec![fallback_artist_credit("ops", "The Artist")],
                year: Some(2020),
                artwork: None,
                release_type: Some("Album".into()),
                sources: vec![crate::model::ReleaseSource {
                    tracker: "ops".into(),
                    group_id: 10,
                    match_score: 1.0,
                }],
                album_coverage: None,
            },
            variant: TorrentVariant {
                tracker: "ops".into(),
                torrent_id: 20,
                group_id: 10,
                info_hash: Some(hash.into()),
                format: Some("FLAC".into()),
                encoding: Some("Lossless".into()),
                media: Some("WEB".into()),
                size: Some(100),
                seeders: None,
                leechers: None,
                snatched: None,
                freeleech: false,
                leech_status: crate::model::LeechStatus::Regular,
                can_use_token: false,
                token_eligibility_known: false,
                eligibility: None,
                remaster_title: None,
                downloads: Vec::new(),
                library: None,
            },
            tags: Vec::new(),
            description: None,
            record_label: None,
        };
        db.put_canonical(&canonical, Utc::now(), Utc::now() + Duration::hours(24))
            .await
            .expect("canonical");
        let mut partial_catalog_variant = canonical.clone();
        partial_catalog_variant.variant.info_hash = None;
        db.put_canonical(
            &partial_catalog_variant,
            Utc::now(),
            Utc::now() + Duration::hours(24),
        )
        .await
        .expect("partial catalog canonical");
        assert_eq!(
            db.get_canonical("ops", 20)
                .await
                .expect("canonical lookup")
                .expect("canonical row")
                .value
                .variant
                .info_hash
                .as_deref(),
            Some(hash)
        );
        db.seed_download_link("music", hash, "ops", Some(10), 20, true)
            .await
            .expect("link");
        let completed_at = Utc::now() - Duration::days(2);
        db.observe_download(
            &LiveDownloadStatus {
                client: "music".into(),
                info_hash: hash.into(),
                state: ClientDownloadState::Seeding,
                client_state: "stalledUP".into(),
                diagnostic: None,
                progress: 1.0,
                size: 100,
                downloaded: 100,
                uploaded: 25,
                download_speed: 0,
                upload_speed: 0,
                eta: None,
                ratio: 0.25,
                save_path: "/downloads/ops".into(),
                content_path: Some("/downloads/ops/A Complete Release".into()),
                added_at: None,
                completed_at: Some(completed_at),
            },
            Some("home.opsfet.ch"),
            Some("ops"),
            None,
        )
        .await
        .expect("observe complete");

        let scan_started_at = Utc::now() + Duration::seconds(1);
        db.complete_client_scan("music", scan_started_at)
            .await
            .expect("complete scan");
        let records = db.list_library_records().await.expect("library records");
        assert_eq!(records.len(), 1);
        assert!(!records[0].present);
        assert!(records[0].missing_since.is_some());
        assert_eq!(records[0].completed_at, completed_at);
        let release_id = records[0].release.value.id.expect("canonical release id");
        assert_eq!(
            db.list_library_records_for_releases(&[release_id])
                .await
                .expect("scoped library records")
                .len(),
            1
        );
        assert!(
            db.list_library_records_for_releases(&[uuid::Uuid::new_v4()])
                .await
                .expect("unrelated library records")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn canonical_ids_merge_confirmed_sources_and_survive_restart() {
        let directory = tempdir().expect("temporary directory");
        let path = directory.path().join("wotbox.sqlite");
        let db = Database::open(&path).await.expect("database");
        let now = Utc::now();
        let mut source = CanonicalTorrent {
            release: ReleaseSummary {
                id: None,
                tracker: "ops".into(),
                group_id: 100,
                title: "A Shared Album".into(),
                artist: Some("The Artist".into()),
                artists: vec![fallback_artist_credit("ops", "The Artist")],
                year: Some(2024),
                artwork: Some("https://example.test/cover.jpg".into()),
                release_type: Some("Album".into()),
                sources: vec![crate::model::ReleaseSource {
                    tracker: "ops".into(),
                    group_id: 100,
                    match_score: 1.0,
                }],
                album_coverage: None,
            },
            variant: TorrentVariant {
                tracker: "ops".into(),
                torrent_id: 1000,
                group_id: 100,
                info_hash: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()),
                format: Some("FLAC".into()),
                encoding: Some("Lossless".into()),
                media: Some("WEB".into()),
                size: Some(100),
                seeders: Some(10),
                leechers: Some(0),
                snatched: Some(20),
                freeleech: true,
                leech_status: crate::model::LeechStatus::Freeleech,
                can_use_token: true,
                token_eligibility_known: true,
                eligibility: None,
                remaster_title: None,
                downloads: Vec::new(),
                library: None,
            },
            tags: vec!["rock".into()],
            description: Some("OPS description".into()),
            record_label: None,
        };
        db.put_canonical(&source, now, now + Duration::hours(24))
            .await
            .expect("OPS source");
        let ops_id = db
            .release_id_for_source("ops", 100)
            .await
            .expect("OPS identity")
            .expect("OPS UUID");

        source.release.tracker = "red".into();
        source.release.group_id = 200;
        source.release.sources[0].tracker = "red".into();
        source.release.sources[0].group_id = 200;
        source.release.artists[0] = fallback_artist_credit("red", "The Artist");
        source.variant.tracker = "red".into();
        source.variant.group_id = 200;
        source.variant.torrent_id = 2000;
        source.variant.info_hash = Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into());
        db.put_canonical(&source, now, now + Duration::hours(24))
            .await
            .expect("RED source");
        let red_id = db
            .release_id_for_source("red", 200)
            .await
            .expect("RED identity")
            .expect("RED UUID");
        assert_eq!(ops_id, red_id);
        let detail = db
            .get_release_detail(ops_id)
            .await
            .expect("canonical detail")
            .expect("release");
        assert_eq!(detail.release.sources.len(), 2);
        assert_eq!(detail.variants.len(), 2);
        assert!(
            detail
                .release
                .artists
                .iter()
                .all(|artist| artist.canonical_id.is_some())
        );
        assert_eq!(detail.release.artists.len(), 1);
        let artist_sources = artist_source::Entity::find()
            .all(&db.connection)
            .await
            .expect("artist sources");
        assert_eq!(artist_sources.len(), 2);
        assert_eq!(
            artist_sources
                .iter()
                .map(|source| &source.canonical_artist_id)
                .collect::<HashSet<_>>()
                .len(),
            1
        );
        let source_ids = db
            .release_ids_for_sources(&[
                ("ops".into(), 100),
                ("red".into(), 200),
                ("ops".into(), 999),
            ])
            .await
            .expect("bulk source identities");
        assert_eq!(source_ids.get(&("ops".into(), 100)), Some(&ops_id));
        assert_eq!(source_ids.get(&("red".into(), 200)), Some(&ops_id));
        assert!(!source_ids.contains_key(&("ops".into(), 999)));
        let details = db
            .get_release_details(&[ops_id])
            .await
            .expect("bulk canonical details");
        assert_eq!(details[&ops_id].variants.len(), 2);

        drop(db);
        let reopened = Database::open(&path).await.expect("reopened database");
        assert_eq!(
            reopened
                .release_id_for_source("red", 200)
                .await
                .expect("stable identity"),
            Some(ops_id)
        );
    }

    #[tokio::test]
    async fn canonical_artist_audit_only_repairs_strong_evidence() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("artist-repair.sqlite"))
            .await
            .expect("database");
        let now = Utc::now().to_rfc3339();
        let release_id = Uuid::new_v4();
        let shared = [Uuid::new_v4(), Uuid::new_v4()];
        let ambiguous = [Uuid::new_v4(), Uuid::new_v4()];
        for (index, artist_id) in shared.into_iter().chain(ambiguous).enumerate() {
            let name = if index < 2 {
                "Shared Artist"
            } else {
                "Name Only"
            };
            canonical_artist::ActiveModel {
                id: Set(artist_id.to_string()),
                name: Set(name.into()),
                normalized_name: Set(crate::release_matcher::normalized(name)),
                artwork: Set(None),
                metadata_json: Set(serde_json::json!({ "name": name })),
                provenance_json: Set(serde_json::json!({})),
                overrides_json: Set(serde_json::json!({})),
                created_at: Set(now.clone()),
                updated_at: Set(now.clone()),
            }
            .insert(&db.connection)
            .await
            .expect("canonical artist");
            let tracker = if index % 2 == 0 { "ops" } else { "red" };
            artist_source::ActiveModel {
                tracker: Set(tracker.into()),
                source_key: Set(format!("id:{}", index + 1)),
                artist_id: Set(Some(index as i64 + 1)),
                canonical_artist_id: Set(artist_id.to_string()),
                name: Set(name.into()),
                normalized_name: Set(crate::release_matcher::normalized(name)),
                matcher_version: Set(super::ARTIST_MATCHER_VERSION),
                source_json: Set(serde_json::json!({ "name": name })),
                fetched_at: Set(now.clone()),
                expires_at: Set(now.clone()),
                last_error: Set(None),
            }
            .insert(&db.connection)
            .await
            .expect("artist source");
            if index < 2 {
                canonical_release_credit::ActiveModel {
                    release_id: Set(release_id.to_string()),
                    artist_id: Set(artist_id.to_string()),
                    role: Set("primary".into()),
                    source_count: Set(1),
                }
                .insert(&db.connection)
                .await
                .expect("release credit");
            }
        }
        for (index, (tracker, group_id, artist_id)) in
            [("ops", 10_i64, shared[0]), ("red", 20_i64, shared[1])]
                .into_iter()
                .enumerate()
        {
            let mut summary = tracker_release(
                tracker,
                group_id,
                group_id * 10,
                "Shared Release",
                2026,
                "Album",
            )
            .release;
            summary.artists = vec![crate::model::ArtistCredit {
                canonical_id: Some(artist_id),
                key: format!("id:{}", index + 1),
                tracker: tracker.into(),
                artist_id: Some(index as i64 + 1),
                name: "Shared Artist".into(),
                role: crate::model::ArtistRole::Primary,
                source: crate::model::ArtistCreditSource::Structured,
            }];
            release_source::ActiveModel {
                tracker: Set(tracker.into()),
                group_id: Set(group_id),
                release_id: Set(release_id.to_string()),
                normalized_title: Set("shared release".into()),
                normalized_artist: Set("shared artist".into()),
                year: Set(Some(2026)),
                release_type: Set(Some("Album".into())),
                matcher_version: Set(crate::release_matcher::MATCHER_VERSION),
                source_json: Set(serde_json::to_value(summary).expect("release summary")),
                fetched_at: Set(now.clone()),
                expires_at: Set(now.clone()),
                last_error: Set(None),
            }
            .insert(&db.connection)
            .await
            .expect("release source");
        }
        download_release_link::ActiveModel {
            client: Set("music".into()),
            info_hash: Set("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()),
            announce_host: Set(None),
            torrent_name: Set(Some("Shared Artist - Shared Release".into())),
            tracker: Set(Some("ops".into())),
            group_id: Set(Some(10)),
            torrent_id: Set(Some(100)),
            release_id: Set(Some(release_id.to_string())),
            resolution_state: Set("linked".into()),
            attempts: Set(0),
            next_retry_at: Set(None),
            error_code: Set(None),
            error_message: Set(None),
            first_seen_at: Set(now.clone()),
            last_seen_at: Set(now.clone()),
            updated_at: Set(now.clone()),
            present: Set(true),
            missing_since: Set(None),
            library_added_at: Set(Some(now.clone())),
            completed_at: Set(Some(now.clone())),
            observed_json: Set(None),
            observed_at: Set(None),
            client_added_at: Set(None),
        }
        .insert(&db.connection)
        .await
        .expect("library link");
        let historical_release = Uuid::new_v4();
        for artist_id in ambiguous {
            canonical_release_credit::ActiveModel {
                release_id: Set(historical_release.to_string()),
                artist_id: Set(artist_id.to_string()),
                role: Set("primary".into()),
                source_count: Set(1),
            }
            .insert(&db.connection)
            .await
            .expect("historical release credit");
        }

        let plan = db
            .audit_canonical_identity_repair()
            .await
            .expect("identity audit");
        assert_eq!(plan.components.len(), 1);
        assert_eq!(plan.ambiguous_names, 0);
        db.apply_canonical_identity_repair(&plan.fingerprint, 10)
            .await
            .expect("identity repair");
        let mut remaining_shared = 0;
        for id in shared {
            if canonical_artist::Entity::find_by_id(id.to_string())
                .one(&db.connection)
                .await
                .expect("shared artist lookup")
                .is_some()
            {
                remaining_shared += 1;
            }
        }
        assert_eq!(remaining_shared, 1);
        for id in ambiguous {
            assert!(
                canonical_artist::Entity::find_by_id(id.to_string())
                    .one(&db.connection)
                    .await
                    .expect("ambiguous artist lookup")
                    .is_some()
            );
        }
    }

    #[tokio::test]
    async fn canonical_artist_repair_migration_upgrades_populated_database() {
        let directory = tempdir().expect("temporary directory");
        let path = directory.path().join("artist-repair-upgrade.sqlite");
        let url = format!("sqlite://{}?mode=rwc", path.to_string_lossy());
        let connection = SeaDatabase::connect(&url).await.expect("legacy database");
        Migrator::up(&connection, Some(15))
            .await
            .expect("legacy migrations");
        connection
            .execute_unprepared(
                r#"
                ALTER TABLE artist_sources DROP COLUMN matcher_version;
                INSERT INTO canonical_artists
                    (id, name, normalized_name, artwork, metadata_json, provenance_json, overrides_json, created_at, updated_at)
                VALUES
                    ('00000000-0000-0000-0000-000000000001', 'Artist', 'artist', NULL, '{}', '{}', '{}', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
                INSERT INTO artist_sources
                    (tracker, source_key, artist_id, canonical_artist_id, name, normalized_name, source_json, fetched_at, expires_at, last_error)
                VALUES
                    ('ops', 'id:1', 1, '00000000-0000-0000-0000-000000000001', 'Artist', 'artist', '{}', '2026-01-01T00:00:00Z', '2026-01-02T00:00:00Z', NULL);
                "#,
            )
            .await
            .expect("legacy artist source");
        connection.close().await.expect("close legacy database");

        let db = Database::open(&path).await.expect("upgraded database");
        let source = artist_source::Entity::find_by_id(("ops".to_owned(), "id:1".to_owned()))
            .one(&db.connection)
            .await
            .expect("artist source lookup")
            .expect("artist source");
        assert_eq!(source.matcher_version, 0);
    }

    #[tokio::test]
    async fn local_library_closure_migration_normalizes_legacy_asset_failures() {
        let directory = tempdir().expect("temporary directory");
        let path = directory.path().join("library-closure-upgrade.sqlite");
        let url = format!("sqlite://{}?mode=rwc", path.to_string_lossy());
        let connection = SeaDatabase::connect(&url).await.expect("legacy database");
        Migrator::up(&connection, Some(17))
            .await
            .expect("legacy migrations");
        connection
            .execute_unprepared(
                r#"
                ALTER TABLE library_assets DROP COLUMN retry_after;
                ALTER TABLE library_assets DROP COLUMN materializer_version;
                INSERT INTO library_assets
                    (source_hash, source_url, state, blob_hash, original_extension, mime_type,
                     width, height, byte_size, error_code, error_message, fetched_at, updated_at)
                VALUES
                    ('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
                     'https://example.test/missing.jpg', 'failed', NULL, NULL, NULL,
                     NULL, NULL, NULL, 'materialization_failed',
                     'artwork is definitively absent (404 Not Found)', NULL,
                     '2026-08-31T00:00:00Z');
                "#,
            )
            .await
            .expect("legacy asset");
        connection.close().await.expect("close legacy database");

        let db = Database::open(&path).await.expect("upgraded database");
        let asset = library_asset::Entity::find_by_id("a".repeat(64))
            .one(&db.connection)
            .await
            .expect("asset lookup")
            .expect("asset");
        assert_eq!(asset.state, "absent");
        assert_eq!(asset.materializer_version, 1);
        assert!(asset.retry_after.is_none());
        assert_eq!(
            library_asset_reference::Entity::find()
                .count(&db.connection)
                .await
                .expect("reference table"),
            0
        );
    }

    #[tokio::test]
    async fn change_events_are_durable_ordered_and_prunable() {
        let directory = tempdir().expect("temporary directory");
        let path = directory.path().join("changes.sqlite");
        let db = Database::open(&path).await.expect("database");
        let first = db
            .append_change_event("activity,channels", "first")
            .await
            .expect("first event");
        let second = db
            .append_resource_change_event(
                "catalog",
                "library",
                "second",
                Some(serde_json::json!({ "releaseId": "release" })),
            )
            .await
            .expect("second event");
        assert!(second > first);
        let replay = db.change_events_after(first, 10).await.expect("replay");
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].id, second);
        assert_eq!(replay[0].reason, "second");
        assert_eq!(replay[0].resources, "library");
        assert_eq!(
            replay[0].payload,
            Some(serde_json::json!({ "releaseId": "release" }))
        );
        drop(db);

        let reopened = Database::open(&path).await.expect("reopened database");
        assert_eq!(
            reopened.latest_change_cursor().await.expect("cursor"),
            second
        );
        assert_eq!(
            reopened
                .prune_change_events(Utc::now() + Duration::seconds(1))
                .await
                .expect("prune"),
            2
        );
        assert!(
            reopened
                .oldest_change_cursor()
                .await
                .expect("oldest")
                .is_none()
        );
    }

    #[tokio::test]
    async fn library_projection_publishes_only_semantic_document_changes() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("projection-publication.sqlite"))
            .await
            .expect("database");
        library_projection_dirty::Entity::delete_many()
            .exec(&db.connection)
            .await
            .expect("clear initial rebuild marker");
        let release_id = Uuid::new_v4();
        let now = Utc::now();
        let mut release = LibraryRelease {
            release: ReleaseSummary {
                id: Some(release_id),
                tracker: "ops".into(),
                group_id: 1,
                title: "Stable projection".into(),
                artist: Some("Artist".into()),
                artists: vec![fallback_artist_credit("ops", "Artist")],
                year: Some(2026),
                artwork: None,
                release_type: Some("Album".into()),
                sources: Vec::new(),
                album_coverage: None,
            },
            variants: Vec::new(),
            release_copies: vec![LibraryCopy {
                client: "music".into(),
                info_hash: "hash".into(),
                present: true,
                completed_at: now,
                last_seen_at: now,
                missing_since: None,
            }],
            availability: LibraryAvailability::Present,
            added_at: now,
            provenance: Provenance {
                tracker: "ops".into(),
                fetched_at: Some(now),
                cache_age_seconds: Some(0),
                stale: false,
                sources: Vec::new(),
            },
        };
        let credit = &release.release.artists[0];
        let artist_key = format!("ops:{}", credit.key);
        let artist = crate::model::LibraryArtistSummary {
            id: None,
            key: credit.key.clone(),
            tracker: credit.tracker.clone(),
            artist_id: None,
            credit_source: credit.source.clone(),
            sources: Vec::new(),
            name: credit.name.clone(),
            release_count: 1,
            missing_count: 0,
            artworks: Vec::new(),
        };
        let filter = super::LibraryProjectionFilter {
            tracker: Some("ops".into()),
            ..Default::default()
        };
        assert!(
            db.store_library_projection(
                true,
                None,
                &[],
                &[release.clone()],
                &[artist],
                &[(artist_key.clone(), release_id)],
                &HashSet::new(),
            )
            .await
            .expect("initial projection")
        );
        assert_eq!(db.library_projection_state().await.expect("state").0, 1);

        let (artists, total) = db
            .projected_library_artist_page(&filter, Some("artist"), 1, 0)
            .await
            .unwrap();
        assert_eq!(total, 1);
        assert_eq!(artists[0].release_count, 1);
        let (releases, total) = db
            .projected_library_release_page(
                &filter,
                Some("stable"),
                Some(&artist_key),
                "title",
                1,
                0,
            )
            .await
            .unwrap();
        assert_eq!(total, 1);
        assert_eq!(releases[0].release.id, Some(release_id));

        db.connection.execute_unprepared("DELETE FROM library_artist_projections; DELETE FROM library_artist_release_projections;")
            .await.unwrap();

        library_projection_dirty::ActiveModel {
            release_id: Set(release_id.to_string()),
            version: Set(1),
            updated_at: Set(now.to_rfc3339()),
        }
        .insert(&db.connection)
        .await
        .expect("telemetry invalidation");
        release.provenance.fetched_at = Some(now + Duration::hours(1));
        release.provenance.cache_age_seconds = Some(60);
        release.provenance.stale = true;
        release.release_copies[0].last_seen_at = now + Duration::minutes(1);
        let dirty = db.library_projection_dirty(10).await.expect("dirty rows");
        assert!(
            !db.store_library_projection(
                false,
                None,
                &dirty,
                &[release.clone()],
                &[],
                &[],
                &HashSet::new(),
            )
            .await
            .expect("telemetry-only refresh")
        );
        assert_eq!(db.library_projection_state().await.expect("state").0, 1);
        assert!(
            db.library_projection_dirty(10)
                .await
                .expect("cleared dirty rows")
                .is_empty()
        );

        library_projection_dirty::ActiveModel {
            release_id: Set(release_id.to_string()),
            version: Set(1),
            updated_at: Set((now + Duration::hours(1)).to_rfc3339()),
        }
        .insert(&db.connection)
        .await
        .expect("semantic invalidation");
        release.release_copies[0].present = false;
        let dirty = db.library_projection_dirty(10).await.expect("dirty rows");
        assert!(
            db.store_library_projection(false, None, &dirty, &[release], &[], &[], &HashSet::new(),)
                .await
                .expect("semantic refresh")
        );
        assert_eq!(db.library_projection_state().await.expect("state").0, 2);
    }

    #[tokio::test]
    async fn library_projection_triggers_track_semantic_catalog_changes_only() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("projection-dirty.sqlite"))
            .await
            .expect("database");
        library_projection_dirty::Entity::delete_many()
            .exec(&db.connection)
            .await
            .expect("clear initial rebuild marker");
        let release_id = Uuid::new_v4();
        let now = Utc::now().to_rfc3339();
        canonical_release::ActiveModel {
            id: Set(release_id.to_string()),
            title: Set("Projected release".into()),
            normalized_title: Set("projected release".into()),
            artist: Set(Some("Artist".into())),
            year: Set(Some(2026)),
            release_type: Set(Some("Album".into())),
            artwork: Set(None),
            metadata_json: Set(serde_json::json!({})),
            provenance_json: Set(serde_json::json!({})),
            overrides_json: Set(serde_json::json!({})),
            created_at: Set(now.clone()),
            updated_at: Set(now.clone()),
        }
        .insert(&db.connection)
        .await
        .expect("canonical release");
        let dirty = db.library_projection_dirty(10).await.expect("dirty rows");
        assert_eq!(dirty.len(), 1);
        assert_eq!(dirty[0].release_id, release_id.to_string());

        library_projection_dirty::Entity::delete_many()
            .exec(&db.connection)
            .await
            .expect("clear release invalidation");
        db.connection
            .execute_unprepared(&format!(
                r#"
                INSERT INTO download_release_links
                    (client, info_hash, announce_host, torrent_name, tracker, group_id,
                     torrent_id, release_id, resolution_state, attempts, next_retry_at,
                     error_code, error_message, first_seen_at, last_seen_at, updated_at,
                     present, missing_since, library_added_at, completed_at, observed_json,
                     observed_at, client_added_at)
                VALUES
                    ('music', 'hash', NULL, NULL, 'ops', 1, 2, '{release_id}',
                     'linked', 0, NULL, NULL, NULL, '{now}', '{now}', '{now}',
                     1, NULL, '{now}', '{now}', NULL, NULL, NULL);
                "#
            ))
            .await
            .expect("download link");
        library_projection_dirty::Entity::delete_many()
            .exec(&db.connection)
            .await
            .expect("clear link invalidation");
        db.connection
            .execute_unprepared(
                "UPDATE download_release_links SET present = present, observed_json = '{}' WHERE client = 'music' AND info_hash = 'hash'",
            )
            .await
            .expect("telemetry-only download update");
        assert!(
            db.library_projection_dirty(10)
                .await
                .expect("dirty rows")
                .is_empty(),
            "writing an unchanged semantic column must not invalidate the catalog"
        );
        db.connection
            .execute_unprepared(
                "UPDATE download_release_links SET present = 0 WHERE client = 'music' AND info_hash = 'hash'",
            )
            .await
            .expect("semantic download update");
        assert_eq!(
            db.library_projection_dirty(10)
                .await
                .expect("dirty rows")
                .len(),
            1,
            "a real availability transition must invalidate its release"
        );

        library_asset::ActiveModel {
            source_hash: Set("a".repeat(64)),
            source_url: Set("https://example.test/art.jpg".into()),
            state: Set("pending".into()),
            blob_hash: Set(None),
            original_extension: Set(None),
            mime_type: Set(None),
            width: Set(None),
            height: Set(None),
            byte_size: Set(None),
            error_code: Set(None),
            error_message: Set(None),
            retry_after: Set(None),
            materializer_version: Set(1),
            fetched_at: Set(None),
            updated_at: Set(now.clone()),
        }
        .insert(&db.connection)
        .await
        .expect("asset");
        assert_eq!(
            db.library_projection_dirty(10)
                .await
                .expect("dirty rows")
                .len(),
            1,
            "asset readiness is not a catalog dependency"
        );

        library_projection_dirty::Entity::delete_many()
            .exec(&db.connection)
            .await
            .expect("clear semantic invalidation");
        db.connection
            .execute_unprepared(&format!(
                "UPDATE canonical_releases SET updated_at = '{now}' WHERE id = '{release_id}'"
            ))
            .await
            .expect("canonical telemetry update");
        assert!(
            db.library_projection_dirty(10)
                .await
                .expect("dirty rows")
                .is_empty(),
            "canonical timestamps are not projection inputs"
        );

        release_source::ActiveModel {
            tracker: Set("ops".into()),
            group_id: Set(1),
            release_id: Set(release_id.to_string()),
            normalized_title: Set("projected release".into()),
            normalized_artist: Set("artist".into()),
            year: Set(Some(2026)),
            release_type: Set(Some("Album".into())),
            matcher_version: Set(1),
            source_json: Set(serde_json::json!({ "title": "Projected release" })),
            fetched_at: Set(now.clone()),
            expires_at: Set(now.clone()),
            last_error: Set(None),
        }
        .insert(&db.connection)
        .await
        .expect("release source");
        library_projection_dirty::Entity::delete_many()
            .exec(&db.connection)
            .await
            .expect("clear source invalidation");
        db.connection
            .execute_unprepared(
                "UPDATE release_sources SET fetched_at = '2027-01-01T00:00:00Z', expires_at = '2027-01-02T00:00:00Z' WHERE tracker = 'ops' AND group_id = 1",
            )
            .await
            .expect("release source telemetry update");
        assert!(
            db.library_projection_dirty(10)
                .await
                .expect("dirty rows")
                .is_empty(),
            "release source cache timestamps are not projection inputs"
        );

        let artist_id = Uuid::new_v4();
        canonical_artist::ActiveModel {
            id: Set(artist_id.to_string()),
            name: Set("Artist".into()),
            normalized_name: Set("artist".into()),
            artwork: Set(None),
            metadata_json: Set(serde_json::json!({})),
            provenance_json: Set(serde_json::json!({})),
            overrides_json: Set(serde_json::json!({})),
            created_at: Set(now.clone()),
            updated_at: Set(now.clone()),
        }
        .insert(&db.connection)
        .await
        .expect("canonical artist");
        canonical_release_credit::ActiveModel {
            release_id: Set(release_id.to_string()),
            artist_id: Set(artist_id.to_string()),
            role: Set("primary".into()),
            source_count: Set(1),
        }
        .insert(&db.connection)
        .await
        .expect("release credit");
        artist_source::ActiveModel {
            tracker: Set("ops".into()),
            source_key: Set("id:1".into()),
            artist_id: Set(Some(1)),
            canonical_artist_id: Set(artist_id.to_string()),
            name: Set("Artist".into()),
            normalized_name: Set("artist".into()),
            matcher_version: Set(1),
            source_json: Set(serde_json::json!({ "name": "Artist" })),
            fetched_at: Set(now.clone()),
            expires_at: Set(now.clone()),
            last_error: Set(None),
        }
        .insert(&db.connection)
        .await
        .expect("artist source");
        library_projection_dirty::Entity::delete_many()
            .exec(&db.connection)
            .await
            .expect("clear artist invalidation");
        db.connection
            .execute_unprepared(
                "UPDATE artist_sources SET fetched_at = '2027-01-01T00:00:00Z', expires_at = '2027-01-02T00:00:00Z' WHERE tracker = 'ops' AND source_key = 'id:1'",
            )
            .await
            .expect("artist source telemetry update");
        assert!(
            db.library_projection_dirty(10)
                .await
                .expect("dirty rows")
                .is_empty(),
            "artist source cache timestamps are not projection inputs"
        );
    }

    #[tokio::test]
    async fn library_closure_is_scoped_and_admission_is_continuously_reconciled() {
        let directory = tempdir().expect("temporary directory");
        let db = Database::open(&directory.path().join("library-closure.sqlite"))
            .await
            .expect("database");
        let now = Utc::now().to_rfc3339();
        let release_id = Uuid::new_v4();
        let artist_id = Uuid::new_v4();
        let release_artwork = "https://example.test/release.jpg";
        let artist_artwork = "https://example.test/artist.jpg";
        let catalog_artwork = "https://example.test/catalog.jpg";
        canonical_release::ActiveModel {
            id: Set(release_id.to_string()),
            title: Set("Release".into()),
            normalized_title: Set("release".into()),
            artist: Set(Some("Artist".into())),
            year: Set(Some(2026)),
            release_type: Set(Some("Album".into())),
            artwork: Set(Some(release_artwork.into())),
            metadata_json: Set(serde_json::json!({})),
            provenance_json: Set(serde_json::json!({})),
            overrides_json: Set(serde_json::json!({})),
            created_at: Set(now.clone()),
            updated_at: Set(now.clone()),
        }
        .insert(&db.connection)
        .await
        .expect("canonical release");
        canonical_artist::ActiveModel {
            id: Set(artist_id.to_string()),
            name: Set("Artist".into()),
            normalized_name: Set("artist".into()),
            artwork: Set(Some(artist_artwork.into())),
            metadata_json: Set(serde_json::json!({})),
            provenance_json: Set(serde_json::json!({})),
            overrides_json: Set(serde_json::json!({})),
            created_at: Set(now.clone()),
            updated_at: Set(now.clone()),
        }
        .insert(&db.connection)
        .await
        .expect("canonical artist");
        canonical_release_credit::ActiveModel {
            release_id: Set(release_id.to_string()),
            artist_id: Set(artist_id.to_string()),
            role: Set("primary".into()),
            source_count: Set(1),
        }
        .insert(&db.connection)
        .await
        .expect("primary credit");
        artist_source::ActiveModel {
            tracker: Set("ops".into()),
            source_key: Set("id:42".into()),
            artist_id: Set(Some(42)),
            canonical_artist_id: Set(artist_id.to_string()),
            name: Set("Artist".into()),
            normalized_name: Set("artist".into()),
            matcher_version: Set(1),
            source_json: Set(serde_json::json!({})),
            fetched_at: Set(now.clone()),
            expires_at: Set(now.clone()),
            last_error: Set(None),
        }
        .insert(&db.connection)
        .await
        .expect("artist source");
        tracker_snapshot::ActiveModel {
            id: sea_orm::ActiveValue::NotSet,
            tracker: Set("ops".into()),
            resource_kind: Set("artist".into()),
            resource_key: Set("42".into()),
            normalized_json: Set(serde_json::json!({})),
            sanitized_raw_json: Set(serde_json::json!({})),
            fetched_at: Set(now.clone()),
            expires_at: Set(now.clone()),
            schema_version: Set(1),
        }
        .insert(&db.connection)
        .await
        .expect("artist snapshot");
        download_release_link::ActiveModel {
            client: Set("music".into()),
            info_hash: Set("a".repeat(40)),
            announce_host: Set(None),
            torrent_name: Set(Some("Release".into())),
            tracker: Set(Some("ops".into())),
            group_id: Set(Some(1)),
            torrent_id: Set(Some(10)),
            release_id: Set(Some(release_id.to_string())),
            resolution_state: Set("linked".into()),
            attempts: Set(0),
            next_retry_at: Set(None),
            error_code: Set(None),
            error_message: Set(None),
            first_seen_at: Set(now.clone()),
            last_seen_at: Set(now.clone()),
            updated_at: Set(now.clone()),
            present: Set(true),
            missing_since: Set(None),
            library_added_at: Set(Some(now.clone())),
            completed_at: Set(Some(now.clone())),
            observed_json: Set(None),
            observed_at: Set(None),
            client_added_at: Set(None),
        }
        .insert(&db.connection)
        .await
        .expect("held release");
        let mut group = catalog_membership_group("ops", 7, 42, "Album");
        group.release.artwork = Some(catalog_artwork.into());
        dedupe_catalog_membership::ActiveModel {
            tracker: Set("ops".into()),
            artist_id: Set(42),
            group_id: Set(7),
            group_json: Set(serde_json::to_value(group).expect("catalog JSON")),
            updated_at: Set(now.clone()),
        }
        .insert(&db.connection)
        .await
        .expect("catalog membership");
        let mut unrelated = catalog_membership_group("red", 8, 999, "Album");
        unrelated.release.artwork = Some("https://example.test/unrelated.jpg".into());
        dedupe_catalog_membership::ActiveModel {
            tracker: Set("red".into()),
            artist_id: Set(999),
            group_id: Set(8),
            group_json: Set(serde_json::to_value(unrelated).expect("catalog JSON")),
            updated_at: Set(now.clone()),
        }
        .insert(&db.connection)
        .await
        .expect("unrelated catalog membership");

        db.reconcile_library_asset_references()
            .await
            .expect("asset references");
        let references = library_asset_reference::Entity::find()
            .all(&db.connection)
            .await
            .expect("references");
        assert_eq!(references.len(), 3);
        assert!(
            references
                .iter()
                .all(|reference| !reference.source_url.contains("unrelated"))
        );
        for (url, state) in [
            (release_artwork, "ready"),
            (artist_artwork, "absent"),
            (catalog_artwork, "unsupported"),
        ] {
            let source_hash = crate::asset::AssetStore::source_hash(url);
            library_asset::ActiveModel {
                source_hash: Set(source_hash.clone()),
                source_url: Set(url.into()),
                state: Set(state.into()),
                blob_hash: Set((state == "ready").then_some(source_hash)),
                original_extension: Set((state == "ready").then_some("jpg".into())),
                mime_type: Set((state == "ready").then_some("image/jpeg".into())),
                width: Set(None),
                height: Set(None),
                byte_size: Set(None),
                error_code: Set(None),
                error_message: Set(None),
                retry_after: Set(None),
                materializer_version: Set(crate::asset::MATERIALIZER_VERSION),
                fetched_at: Set(None),
                updated_at: Set(now.clone()),
            }
            .insert(&db.connection)
            .await
            .expect("asset");
        }
        assert_eq!(
            db.reconcile_library_admissions(100)
                .await
                .expect("admission"),
            1
        );
        let admission = library_admission::Entity::find_by_id(release_id.to_string())
            .one(&db.connection)
            .await
            .expect("admission lookup")
            .expect("admission");
        assert_eq!(admission.state, "published");
        assert!(admission.admitted_at.is_some());

        let missing_artist = Uuid::new_v4();
        canonical_release_credit::ActiveModel {
            release_id: Set(release_id.to_string()),
            artist_id: Set(missing_artist.to_string()),
            role: Set("primary".into()),
            source_count: Set(1),
        }
        .insert(&db.connection)
        .await
        .expect("missing primary credit");
        db.reconcile_library_admissions(100)
            .await
            .expect("readmission");
        let admission = library_admission::Entity::find_by_id(release_id.to_string())
            .one(&db.connection)
            .await
            .expect("admission lookup")
            .expect("admission");
        assert_eq!(admission.state, "preparing");
        assert_eq!(
            admission.error_code.as_deref(),
            Some("artist_source_missing")
        );
        assert!(admission.admitted_at.is_some());

        let replacement_artwork = "https://example.test/release-v2.jpg";
        let release = canonical_release::Entity::find_by_id(release_id.to_string())
            .one(&db.connection)
            .await
            .expect("release lookup")
            .expect("release");
        let mut release = release.into_active_model();
        release.artwork = Set(Some(replacement_artwork.into()));
        release
            .update(&db.connection)
            .await
            .expect("release artwork update");
        let artist = canonical_artist::Entity::find_by_id(artist_id.to_string())
            .one(&db.connection)
            .await
            .expect("artist lookup")
            .expect("artist");
        let mut artist = artist.into_active_model();
        artist.artwork = Set(None);
        artist
            .update(&db.connection)
            .await
            .expect("artist artwork removal");
        dedupe_catalog_membership::Entity::delete_many()
            .filter(dedupe_catalog_membership::Column::Tracker.eq("ops"))
            .filter(dedupe_catalog_membership::Column::ArtistId.eq(42))
            .filter(dedupe_catalog_membership::Column::GroupId.eq(7))
            .exec(&db.connection)
            .await
            .expect("catalog removal");

        db.reconcile_library_asset_references()
            .await
            .expect("asset reference diff");
        let references = library_asset_reference::Entity::find()
            .all(&db.connection)
            .await
            .expect("reconciled references");
        assert_eq!(references.len(), 1);
        assert_eq!(references[0].owner_kind, "release");
        assert_eq!(references[0].source_url, replacement_artwork);
    }
}
