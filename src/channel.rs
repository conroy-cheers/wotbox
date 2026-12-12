use std::{
    cmp::Ordering,
    collections::{HashMap, HashSet},
    sync::Arc,
};

use anyhow::{Context, Result, bail};
use chrono::{
    DateTime, Datelike, Duration as ChronoDuration, IsoWeek, LocalResult, NaiveTime, TimeZone, Utc,
    Weekday,
};
use chrono_tz::Tz;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{
    api::{AppState, assign_search_ids, cache_search_canonical},
    change::{ChangeScope, ChangeSet},
    db::UnlinkedDownload,
    model::{
        ChannelConfig, ChannelKind, ChannelPackItem, ChannelRunPhase, ChannelRunStatus,
        DownloadFile, LastfmChannelSettings, PackItemPlanState, PlannedDownload,
        RecommendationMatchState, RecommendationSource, RecommendationSubstitution,
        ReleaseDownload, ReleasePreferences, ReleaseSummary, ReplacementTarget,
        ReplacementTargetState, RuntimePreferences, SearchGroup, TorrentVariant,
        TrumpedDownloadRef, value_i64,
    },
    provider::{
        ProviderFailure, ProviderFailureKind, ProviderRequestError, RequestClass,
        is_provider_unavailable, retry_after,
    },
    release_matcher::{
        AUTO_MERGE_MARGIN, AUTO_MERGE_THRESHOLD, REVIEW_THRESHOLD, external_match_score,
        external_score, is_download_metadata_token, is_long_form_release, normalized,
        parse_download_release_name, strip_leading_catalog_code, title_aliases,
    },
    tracker::{SearchRequest, TrackerClient},
};

const APPLE_FEED_ROOT: &str = "https://rss.applemarketingtools.com/api/v2";
const APPLE_SEARCH_ROOT: &str = "https://itunes.apple.com";
const LASTFM_ROOT: &str = "https://ws.audioscrobbler.com/2.0/";
const LIBRARY_ALBUM_SOURCE_PREFIX: &str = "library_album:";
const LIBRARY_ALBUM_PACK_SIZE: usize = 100;

#[derive(Default)]
struct ReleaseDownloadIndex {
    downloads: Vec<UnlinkedDownload>,
}

struct TrumpedSourceGroup {
    tracker: String,
    artist: String,
    title: String,
    year: Option<i64>,
    links: Vec<crate::db::DownloadReleaseLink>,
}

async fn update_run_progress(
    state: &AppState,
    run_id: uuid::Uuid,
    phase: ChannelRunPhase,
    completed: u32,
    total: Option<u32>,
    message: Option<&str>,
) -> Result<()> {
    state
        .db
        .update_channel_run_progress(run_id, phase, completed, total, message)
        .await?;
    state
        .publish(
            ChangeSet::new("channel_progress", [ChangeScope::Channels])
                .with_resources(["channels"]),
        )
        .await;
    Ok(())
}

impl ReleaseDownloadIndex {
    async fn load(state: &AppState) -> Result<Self> {
        Ok(Self {
            downloads: state.db.list_unlinked_downloads().await?,
        })
    }

    fn matching(
        &self,
        source: &RecommendationSource,
        release: &ReleaseSummary,
    ) -> Vec<ReleaseDownload> {
        self.matching_identity(
            source,
            release.artist.as_deref().unwrap_or(&source.artist),
            &release.title,
            release.year,
        )
    }

    fn matching_source(&self, source: &RecommendationSource) -> Vec<ReleaseDownload> {
        self.matching_identity(source, &source.artist, &source.title, source.year)
    }

    fn matching_identity(
        &self,
        source: &RecommendationSource,
        target_artist: &str,
        target_title: &str,
        target_year: Option<i64>,
    ) -> Vec<ReleaseDownload> {
        self.downloads
            .iter()
            .filter_map(|download| {
                let identity = parse_download_release_name(&download.torrent_name);
                let (artist, title, year) = (identity.artist, identity.title, identity.year);
                let title_matches = trumped_identity_component(&title)
                    == trumped_identity_component(target_title)
                    || trumped_identity_component(&title)
                        == trumped_identity_component(&source.title);
                let artist_matches = artist.trim().is_empty()
                    || target_artist.trim().is_empty()
                    || trumped_identity_component(&artist)
                        == trumped_identity_component(target_artist)
                    || trumped_identity_component(&artist)
                        == trumped_identity_component(&source.artist);
                let year_matches = year.is_none()
                    || target_year.is_none()
                    || year == target_year
                    || year == source.year;
                (title_matches && artist_matches && year_matches).then(|| ReleaseDownload {
                    name: download.torrent_name.clone(),
                    tracker: download.tracker.clone(),
                    in_library: download.in_library,
                    live: download.live.clone(),
                })
            })
            .collect()
    }
}

pub fn validate_channel(channel: &ChannelConfig, lastfm_configured: bool) -> Result<()> {
    if channel.id != channel.kind.as_str() {
        bail!("channel id must be {}", channel.kind.as_str());
    }
    if !(1..=7).contains(&channel.schedule.weekday) {
        bail!("schedule weekday must be between 1 and 7");
    }
    NaiveTime::parse_from_str(&channel.schedule.time, "%H:%M")
        .context("schedule time must use HH:MM")?;
    channel
        .schedule
        .timezone
        .parse::<Tz>()
        .context("schedule timezone must be an IANA timezone")?;
    match channel.kind {
        ChannelKind::CountryChart => {
            let settings = channel
                .country_chart
                .as_ref()
                .context("country chart settings are required")?;
            let country = settings.country.trim();
            if country.len() != 2 || !country.chars().all(|value| value.is_ascii_alphabetic()) {
                bail!("country must be a two-letter code");
            }
            if !(1..=100).contains(&settings.album_count) {
                bail!("country chart album count must be between 1 and 100");
            }
        }
        ChannelKind::Lastfm => {
            let settings = channel
                .lastfm
                .as_ref()
                .context("Last.fm settings are required")?;
            if channel.enabled && (!lastfm_configured || settings.username.trim().is_empty()) {
                bail!(
                    "Last.fm username and API key must be configured before enabling the channel"
                );
            }
            if !matches!(
                settings.period.as_str(),
                "7day" | "1month" | "3month" | "6month" | "12month" | "overall"
            ) {
                bail!("unsupported Last.fm seed period");
            }
            if !(1..=100).contains(&settings.pack_size) {
                bail!("Last.fm pack size must be between 1 and 100");
            }
            if settings.suppression_packs > 52 {
                bail!("Last.fm suppression window cannot exceed 52 packs");
            }
            let country = settings.catalog_country.trim();
            if country.len() != 2 || !country.chars().all(|value| value.is_ascii_alphabetic()) {
                bail!("Last.fm catalog country must be a two-letter code");
            }
        }
        ChannelKind::LibraryAlbums | ChannelKind::TrumpedDownloads => {
            if channel.country_chart.is_some() || channel.lastfm.is_some() {
                bail!("{} does not accept source settings", channel.kind.as_str());
            }
        }
    }
    Ok(())
}

pub fn validate_channel_refresh(channel: &ChannelConfig, lastfm_configured: bool) -> Result<()> {
    validate_channel(channel, lastfm_configured)?;
    if matches!(channel.kind, ChannelKind::Lastfm) {
        let settings = channel
            .lastfm
            .as_ref()
            .context("Last.fm settings are required")?;
        if !lastfm_configured {
            bail!("Last.fm API key must be configured before refreshing");
        }
        if settings.username.trim().is_empty() {
            bail!("Last.fm username is required before refreshing");
        }
    }
    Ok(())
}

pub fn next_occurrence(channel: &ChannelConfig, after: DateTime<Utc>) -> Result<DateTime<Utc>> {
    scheduled_occurrence(channel, after, false)
}

pub fn channel_is_due(channel: &ChannelConfig, now: DateTime<Utc>) -> Result<bool> {
    if !channel.enabled {
        return Ok(false);
    }
    if channel.last_error.is_some()
        && let Some(last_attempt) = channel.last_attempt_at
    {
        return Ok(last_attempt + retry_delay(channel.failure_count) <= now);
    }
    let since = channel
        .last_attempt_at
        .or(channel.last_successful_at)
        .unwrap_or(now - ChronoDuration::days(8));
    Ok(next_occurrence(channel, since)? <= now)
}

pub fn next_refresh_at(channel: &ChannelConfig, now: DateTime<Utc>) -> Result<DateTime<Utc>> {
    if channel.last_error.is_some()
        && let Some(last_attempt) = channel.last_attempt_at
    {
        return Ok(last_attempt + retry_delay(channel.failure_count));
    }
    next_occurrence(channel, now)
}

fn retry_delay(failure_count: u32) -> ChronoDuration {
    let exponent = failure_count.saturating_sub(1).min(6);
    ChronoDuration::minutes(15 * (1_i64 << exponent))
}

fn scheduled_occurrence(
    channel: &ChannelConfig,
    after: DateTime<Utc>,
    inclusive: bool,
) -> Result<DateTime<Utc>> {
    let timezone = channel.schedule.timezone.parse::<Tz>()?;
    let time = NaiveTime::parse_from_str(&channel.schedule.time, "%H:%M")?;
    let target = weekday(channel.schedule.weekday)?;
    let local_after = after.with_timezone(&timezone);
    for offset in 0..=8 {
        let date = local_after.date_naive() + ChronoDuration::days(offset);
        if date.weekday() != target {
            continue;
        }
        let naive = date.and_time(time);
        let local = resolve_local_time(timezone, naive)?;
        let utc = local.with_timezone(&Utc);
        if utc > after || (inclusive && utc == after) {
            return Ok(utc);
        }
    }
    bail!("could not calculate the next channel schedule")
}

fn resolve_local_time(timezone: Tz, mut naive: chrono::NaiveDateTime) -> Result<DateTime<Tz>> {
    for _ in 0..=120 {
        match timezone.from_local_datetime(&naive) {
            LocalResult::Single(value) => return Ok(value),
            LocalResult::Ambiguous(first, _) => return Ok(first),
            LocalResult::None => naive += ChronoDuration::minutes(1),
        }
    }
    bail!("scheduled local time does not exist")
}

fn weekday(value: u8) -> Result<Weekday> {
    Ok(match value {
        1 => Weekday::Mon,
        2 => Weekday::Tue,
        3 => Weekday::Wed,
        4 => Weekday::Thu,
        5 => Weekday::Fri,
        6 => Weekday::Sat,
        7 => Weekday::Sun,
        _ => bail!("invalid weekday"),
    })
}

pub async fn refresh_channel(
    state: Arc<AppState>,
    channel: ChannelConfig,
    run_id: uuid::Uuid,
) -> Result<(uuid::Uuid, ChannelRunStatus)> {
    let empty_source_is_valid = matches!(
        channel.kind,
        ChannelKind::LibraryAlbums | ChannelKind::TrumpedDownloads
    );
    let (sources, mut partial, title) = match channel.kind {
        ChannelKind::CountryChart => {
            let settings = channel
                .country_chart
                .as_ref()
                .context("country chart settings disappeared")?;
            (
                fetch_apple_chart(&state, &settings.country, settings.album_count).await?,
                false,
                format!(
                    "{} Top {} Albums",
                    settings.country.to_ascii_uppercase(),
                    settings.album_count
                ),
            )
        }
        ChannelKind::Lastfm => {
            let settings = channel
                .lastfm
                .as_ref()
                .context("Last.fm settings disappeared")?;
            let (items, was_partial) =
                fetch_lastfm_recommendations(&state, settings, run_id).await?;
            (
                items,
                was_partial,
                format!("Last.fm discovery for {}", settings.username),
            )
        }
        ChannelKind::LibraryAlbums => (
            library_album_sources(&state, &channel).await?,
            false,
            "Missing library albums".into(),
        ),
        ChannelKind::TrumpedDownloads => {
            let items = trumped_download_sources(&state).await?;
            let count = items.len();
            (
                items,
                false,
                format!("Trumped downloads · {count} detected"),
            )
        }
    };
    if sources.is_empty() && !empty_source_is_valid {
        bail!("recommendation source returned no usable albums");
    }
    if matches!(channel.kind, ChannelKind::TrumpedDownloads) {
        for tracker in sources
            .iter()
            .filter_map(|source| trumped_source_tracker(&source.id))
            .collect::<HashSet<_>>()
        {
            if !state
                .trackers
                .keys()
                .any(|configured| configured.eq_ignore_ascii_case(tracker))
            {
                bail!("origin tracker {tracker} is not configured");
            }
        }
    }

    let preferences = state.db.get_runtime_preferences().await?;
    let fingerprint = preference_fingerprint(&state, &preferences)?;
    let download_index = ReleaseDownloadIndex::load(&state).await?;
    let mut items = Vec::with_capacity(sources.len());
    let source_total = sources.len() as u32;
    update_run_progress(
        &state,
        run_id,
        ChannelRunPhase::Matching,
        0,
        Some(source_total),
        Some(if channel.kind == ChannelKind::LibraryAlbums {
            "Checking indexed albums against your downloads"
        } else {
            "Matching recommendations on configured trackers"
        }),
    )
    .await?;
    for (index, source) in sources.into_iter().enumerate() {
        update_run_progress(
            &state,
            run_id,
            ChannelRunPhase::Matching,
            index as u32,
            Some(source_total),
            Some(&format!("Matching {} — {}", source.artist, source.title)),
        )
        .await?;
        let item = match resolve_source_with_provider_recovery(
            &state,
            run_id,
            index as u32,
            source_total,
            source.clone(),
            &preferences,
            &download_index,
        )
        .await
        {
            Ok(item) => item,
            Err(error) if is_provider_unavailable(&error) => {
                return Err(error).with_context(|| {
                    format!(
                        "tracker became unavailable while matching {} — {}",
                        source.artist, source.title
                    )
                });
            }
            Err(error) => {
                partial = true;
                ChannelPackItem {
                    ordinal: source.rank,
                    source,
                    match_state: RecommendationMatchState::Error,
                    release: None,
                    variants: Vec::new(),
                    candidates: Vec::new(),
                    downloads: Vec::new(),
                    plan_state: PackItemPlanState::SourceError,
                    plan: None,
                    replacement: None,
                    reason: Some(format!("Tracker lookup failed: {error}")),
                    job_id: None,
                    job: None,
                    acquisition: None,
                    fulfillment: None,
                    disposition: Default::default(),
                    selectable: false,
                }
            }
        };
        if channel.kind != ChannelKind::LibraryAlbums
            || !matches!(
                item.plan_state,
                PackItemPlanState::AlreadyOwned | PackItemPlanState::AlreadyDownloading
            )
        {
            items.push(item);
        }
    }
    update_run_progress(
        &state,
        run_id,
        ChannelRunPhase::Planning,
        source_total,
        Some(source_total),
        Some("Applying download rules and pack constraints"),
    )
    .await?;
    coordinate_pack_plan(&state, &mut items, &preferences).await;
    update_run_progress(
        &state,
        run_id,
        ChannelRunPhase::Saving,
        source_total,
        Some(source_total),
        Some("Saving recommendation pack"),
    )
    .await?;
    state
        .db
        .publish_channel_run_pack(run_id, &title, partial, &fingerprint, &items)
        .await
}

async fn resolve_source_with_provider_recovery(
    state: &Arc<AppState>,
    run_id: uuid::Uuid,
    completed: u32,
    total: u32,
    source: RecommendationSource,
    preferences: &RuntimePreferences,
    download_index: &ReleaseDownloadIndex,
) -> Result<ChannelPackItem> {
    loop {
        match resolve_source(state, source.clone(), preferences, download_index).await {
            Ok(item) => return Ok(item),
            Err(error) => {
                let Some((provider, retry_at)) = provider_retry(&state.providers, &error).await
                else {
                    return Err(error);
                };
                let message = format!(
                    "{provider} is temporarily limited; retrying {} — {} after cooldown",
                    source.artist, source.title
                );
                state
                    .db
                    .wait_channel_run_for_provider(run_id, completed, total, &message, retry_at)
                    .await?;
                state
                    .publish(
                        ChangeSet::new("channel_waiting_provider", [ChangeScope::Channels])
                            .with_resources(["channels"]),
                    )
                    .await;
                let delay = (retry_at - Utc::now())
                    .to_std()
                    .unwrap_or_else(|_| std::time::Duration::from_millis(1));
                tokio::time::sleep(delay).await;
                update_run_progress(
                    state,
                    run_id,
                    ChannelRunPhase::Matching,
                    completed,
                    Some(total),
                    Some(&format!("Retrying {} — {}", source.artist, source.title)),
                )
                .await?;
            }
        }
    }
}

async fn provider_retry(
    providers: &crate::provider::ProviderGovernor,
    error: &anyhow::Error,
) -> Option<(String, DateTime<Utc>)> {
    let error = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<ProviderRequestError>())?;
    let provider_id = error.provider_id()?.to_owned();
    let status = providers.status(&provider_id).await;
    let retry_at = match error {
        ProviderRequestError::Unavailable {
            retry_at: Some(retry_at),
            ..
        }
        | ProviderRequestError::Deferred { retry_at, .. } => Some(*retry_at),
        ProviderRequestError::Busy { .. } => Some(Utc::now() + ChronoDuration::seconds(5)),
        ProviderRequestError::Upstream {
            kind: ProviderFailureKind::RateLimited,
            ..
        } => status.as_ref().and_then(|status| status.retry_at),
        _ => None,
    }?;
    Some((
        status.map_or(provider_id, |status| status.display_name),
        retry_at.max(Utc::now() + ChronoDuration::seconds(1)),
    ))
}

pub async fn replan_items(
    state: &Arc<AppState>,
    items: Vec<ChannelPackItem>,
) -> Result<Vec<ChannelPackItem>> {
    let preferences = state.db.get_runtime_preferences().await?;
    let download_index = ReleaseDownloadIndex::load(state).await?;
    let mut replanned = Vec::with_capacity(items.len());
    for item in items {
        let release_id = item.release.as_ref().and_then(|release| release.id);
        let source = item.source;
        replanned.push(if let Some(release_id) = release_id {
            resolve_release_with_index(state, source, release_id, &preferences, &download_index)
                .await?
        } else {
            resolve_source(state, source, &preferences, &download_index).await?
        });
    }
    coordinate_pack_plan(state, &mut replanned, &preferences).await;
    Ok(replanned)
}

pub async fn hydrate_pack_downloads(
    state: &Arc<AppState>,
    items: &mut [ChannelPackItem],
) -> Result<()> {
    let download_index = ReleaseDownloadIndex::load(state).await?;
    for item in items.iter_mut() {
        item.downloads = if item.source.trumped_downloads.is_empty() {
            item.release.as_ref().map_or_else(
                || download_index.matching_source(&item.source),
                |release| download_index.matching(&item.source, release),
            )
        } else {
            state
                .db
                .downloads_for_refs(&item.source.trumped_downloads)
                .await?
        };
        if let Some(replacement) = &mut item.replacement {
            replacement.downloads = state
                .db
                .torrent_downloads(&replacement.tracker, replacement.torrent_id)
                .await?;
        }
    }
    let hashes = items
        .iter()
        .flat_map(|item| {
            item.variants
                .iter()
                .filter_map(|variant| variant.info_hash.clone())
                .chain(
                    item.downloads
                        .iter()
                        .map(|download| download.live.info_hash.clone()),
                )
                .chain(item.replacement.iter().flat_map(|replacement| {
                    replacement
                        .downloads
                        .iter()
                        .map(|download| download.live.info_hash.clone())
                }))
        })
        .collect::<Vec<_>>();
    let live = crate::api::live_downloads_by_hash(state, &hashes).await;
    for item in items {
        for variant in &mut item.variants {
            variant.downloads = variant
                .info_hash
                .as_ref()
                .and_then(|hash| live.get(&hash.to_ascii_lowercase()).cloned())
                .unwrap_or_default();
        }
        for download in &mut item.downloads {
            if let Some(status) = live
                .get(&download.live.info_hash.to_ascii_lowercase())
                .and_then(|statuses| {
                    statuses
                        .iter()
                        .find(|status| status.client == download.live.client)
                })
            {
                download.live = status.clone();
            }
        }
        if let Some(replacement) = &mut item.replacement {
            for download in &mut replacement.downloads {
                if let Some(status) = live
                    .get(&download.live.info_hash.to_ascii_lowercase())
                    .and_then(|statuses| {
                        statuses
                            .iter()
                            .find(|status| status.client == download.live.client)
                    })
                {
                    download.live = status.clone();
                }
            }
        }
    }
    Ok(())
}

pub fn preference_fingerprint(
    state: &AppState,
    preferences: &RuntimePreferences,
) -> Result<String> {
    const PLAN_COST_MODEL: &str = "acquisition-projection-v4";
    let mut profiles = state.profiles.values().cloned().collect::<Vec<_>>();
    profiles.sort_by(|left, right| left.name.cmp(&right.name));
    let value = serde_json::to_vec(&(
        PLAN_COST_MODEL,
        crate::release_matcher::MATCHER_VERSION,
        preferences,
        profiles,
    ))?;
    Ok(hex::encode(Sha256::digest(value)))
}

fn weekly_library_album_sample(mut ids: Vec<uuid::Uuid>, week: IsoWeek) -> Vec<uuid::Uuid> {
    let mut seed = Sha256::new();
    seed.update(week.year().to_be_bytes());
    seed.update(week.week().to_be_bytes());
    // A per-release key keeps the relative order of albums stable as eligibility changes.
    ids.sort_by_cached_key(|id| {
        let mut rank = seed.clone();
        rank.update(id.as_bytes());
        (rank.finalize(), *id)
    });
    ids.truncate(LIBRARY_ALBUM_PACK_SIZE);
    ids
}

async fn library_album_sources(
    state: &AppState,
    channel: &ChannelConfig,
) -> Result<Vec<RecommendationSource>> {
    let timezone = channel.schedule.timezone.parse::<Tz>()?;
    let week = Utc::now().with_timezone(&timezone).iso_week();
    let trackers = state
        .trackers
        .keys()
        .map(|tracker| tracker.to_ascii_lowercase())
        .collect::<Vec<_>>();
    let candidates = state.db.missing_library_artist_album_ids(&trackers).await?;
    let sample = weekly_library_album_sample(candidates, week);
    state
        .db
        .get_release_summaries(&sample)
        .await?
        .into_iter()
        .enumerate()
        .map(|(index, release)| {
            let id = release
                .id
                .context("indexed library album has no release id")?;
            Ok(RecommendationSource {
                id: format!("{LIBRARY_ALBUM_SOURCE_PREFIX}{id}"),
                rank: (index + 1) as u32,
                artist: release.artist.unwrap_or_default(),
                title: release.title,
                year: release.year,
                artwork: release.artwork,
                url: None,
                mbid: None,
                score: None,
                catalog_country: None,
                substituted_from: None,
                trumped_downloads: Vec::new(),
                lookup_files: Vec::new(),
            })
        })
        .collect()
}

async fn fetch_apple_chart(
    state: &AppState,
    country: &str,
    album_count: u16,
) -> Result<Vec<RecommendationSource>> {
    let url = apple_chart_url(country, album_count);
    let body = provider_json(
        state,
        "apple",
        RequestClass::Scheduled,
        state.source_client.get(url),
    )
    .await?;
    parse_apple_chart(&body)
}

fn apple_chart_url(country: &str, album_count: u16) -> String {
    let country = country.trim().to_ascii_lowercase();
    format!("{APPLE_FEED_ROOT}/{country}/music/most-played/{album_count}/albums.json")
}

fn parse_apple_chart(body: &Value) -> Result<Vec<RecommendationSource>> {
    let results = body
        .pointer("/feed/results")
        .and_then(Value::as_array)
        .context("Apple chart omitted feed results")?;
    Ok(results
        .iter()
        .enumerate()
        .filter_map(|(index, item)| {
            Some(RecommendationSource {
                id: format!("apple:{}", item.get("id")?.as_str()?),
                rank: (index + 1) as u32,
                artist: item.get("artistName")?.as_str()?.to_owned(),
                title: item.get("name")?.as_str()?.to_owned(),
                year: item
                    .get("releaseDate")
                    .and_then(Value::as_str)
                    .and_then(|value| value.get(..4))
                    .and_then(|value| value.parse().ok()),
                artwork: item
                    .get("artworkUrl100")
                    .and_then(Value::as_str)
                    .map(|value| value.replace("100x100bb", "600x600bb")),
                url: item.get("url").and_then(Value::as_str).map(str::to_owned),
                mbid: None,
                score: None,
                catalog_country: None,
                substituted_from: None,
                trumped_downloads: Vec::new(),
                lookup_files: Vec::new(),
            })
        })
        .collect())
}

async fn fetch_lastfm_recommendations(
    state: &AppState,
    settings: &LastfmChannelSettings,
    run_id: uuid::Uuid,
) -> Result<(Vec<RecommendationSource>, bool)> {
    let api_key = state
        .lastfm_api_key
        .as_deref()
        .context("Last.fm API key is not configured")?;
    let top_artists = lastfm_call(
        state,
        api_key,
        "user.getTopArtists",
        &[
            ("user", settings.username.as_str()),
            ("period", settings.period.as_str()),
            ("limit", "20"),
        ],
    )
    .await?;
    let seeds = json_array(&top_artists, "/topartists/artist");
    if seeds.is_empty() {
        bail!("Last.fm returned no top artists for this user");
    }

    let mut partial = false;
    let known = match lastfm_call(
        state,
        api_key,
        "user.getTopAlbums",
        &[
            ("user", settings.username.as_str()),
            ("period", "overall"),
            ("limit", "500"),
        ],
    )
    .await
    {
        Ok(value) => json_array(&value, "/topalbums/album")
            .into_iter()
            .filter_map(|album| {
                Some(normalized_pair(
                    album.pointer("/artist/name")?.as_str()?,
                    album.get("name")?.as_str()?,
                ))
            })
            .collect::<HashSet<_>>(),
        Err(error) => {
            tracing::warn!(%error, "Last.fm listened-album exclusion unavailable");
            partial = true;
            HashSet::new()
        }
    };
    let recent = state
        .db
        .recent_channel_sources("lastfm", settings.suppression_packs as u64)
        .await?
        .into_iter()
        .map(|source| normalized_pair(&source.artist, &source.title))
        .collect::<HashSet<_>>();
    let seed_names = seeds
        .iter()
        .filter_map(|seed| seed.get("name").and_then(Value::as_str))
        .map(normalized)
        .collect::<HashSet<_>>();

    let mut artists: HashMap<String, (String, f64)> = HashMap::new();
    for (index, seed) in seeds.iter().enumerate() {
        let Some(seed_name) = seed.get("name").and_then(Value::as_str) else {
            continue;
        };
        let response = match lastfm_call(
            state,
            api_key,
            "artist.getSimilar",
            &[("artist", seed_name), ("limit", "10"), ("autocorrect", "1")],
        )
        .await
        {
            Ok(value) => value,
            Err(error) => {
                if is_provider_unavailable(&error) {
                    return Err(error);
                }
                tracing::warn!(artist = seed_name, %error, "Last.fm similar artists unavailable");
                partial = true;
                continue;
            }
        };
        let weight = 1.0 / ((index + 1) as f64).sqrt();
        for artist in json_array(&response, "/similarartists/artist") {
            let Some(name) = artist.get("name").and_then(Value::as_str) else {
                continue;
            };
            let key = normalized(name);
            if seed_names.contains(&key) {
                continue;
            }
            let similarity = artist
                .get("match")
                .and_then(Value::as_str)
                .and_then(|value| value.parse::<f64>().ok())
                .or_else(|| artist.get("match").and_then(Value::as_f64))
                .unwrap_or_default();
            let entry = artists.entry(key).or_insert_with(|| (name.to_owned(), 0.0));
            entry.1 += similarity * weight;
        }
    }
    let mut artists = artists.into_values().collect::<Vec<_>>();
    artists.sort_by(|left, right| right.1.partial_cmp(&left.1).unwrap_or(Ordering::Equal));

    let mut recommendations = Vec::new();
    let mut seen = HashSet::new();
    for (artist, artist_score) in artists.into_iter().take(100) {
        if recommendations.len() >= settings.pack_size as usize {
            break;
        }
        update_run_progress(
            state,
            run_id,
            ChannelRunPhase::Discovering,
            recommendations.len() as u32,
            Some(settings.pack_size as u32),
            Some(&format!("Checking recommendations from {artist}")),
        )
        .await?;
        let response = match lastfm_call(
            state,
            api_key,
            "artist.getTopAlbums",
            &[("artist", &artist), ("limit", "5"), ("autocorrect", "1")],
        )
        .await
        {
            Ok(value) => value,
            Err(error) => {
                if is_provider_unavailable(&error) {
                    return Err(error);
                }
                tracing::warn!(%artist, %error, "Last.fm artist albums unavailable");
                partial = true;
                continue;
            }
        };
        let album = json_array(&response, "/topalbums/album")
            .into_iter()
            .find(|album| {
                let Some(title) = album.get("name").and_then(Value::as_str) else {
                    return false;
                };
                let pair = normalized_pair(&artist, title);
                !known.contains(&pair) && !recent.contains(&pair) && seen.insert(pair)
            });
        let Some(album) = album else {
            continue;
        };
        let title = album
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let mbid = nonempty_string(album.get("mbid"));
        let id = mbid
            .as_ref()
            .map(|value| format!("lastfm:{value}"))
            .unwrap_or_else(|| {
                let digest = Sha256::digest(format!("{artist}\0{title}").as_bytes());
                format!("lastfm:{}", &hex::encode(digest)[..20])
            });
        recommendations.push(RecommendationSource {
            id,
            rank: (recommendations.len() + 1) as u32,
            artist,
            title,
            year: None,
            artwork: largest_image(album),
            url: album.get("url").and_then(Value::as_str).map(str::to_owned),
            mbid,
            score: Some(artist_score),
            catalog_country: Some(settings.catalog_country.to_ascii_uppercase()),
            substituted_from: None,
            trumped_downloads: Vec::new(),
            lookup_files: Vec::new(),
        });
    }
    if recommendations.len() < settings.pack_size as usize {
        partial = true;
    }
    Ok((recommendations, partial))
}

async fn lastfm_call(
    state: &AppState,
    api_key: &str,
    method: &str,
    params: &[(&str, &str)],
) -> Result<Value> {
    let mut query = vec![("method", method), ("api_key", api_key), ("format", "json")];
    query.extend_from_slice(params);
    state
        .providers
        .execute("lastfm", RequestClass::Scheduled, || async {
            let response = state
                .source_client
                .get(LASTFM_ROOT)
                .query(&query)
                .send()
                .await
                .map_err(|error| ProviderFailure::new(ProviderFailureKind::Transient, error))?;
            let status = response.status();
            let retry = retry_after(&response);
            let bytes = response
                .bytes()
                .await
                .map_err(|error| ProviderFailure::new(ProviderFailureKind::Transient, error))?;
            if let Ok(value) = serde_json::from_slice::<Value>(&bytes) {
                if let Some(failure) = lastfm_failure(method, params, status, retry, &value) {
                    return Err(failure);
                }
                return Ok(value);
            }
            let kind = if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                ProviderFailureKind::RateLimited
            } else if matches!(
                status,
                reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
            ) {
                ProviderFailureKind::Authentication
            } else {
                ProviderFailureKind::Transient
            };
            Err(ProviderFailure::new(
                kind,
                format!("Last.fm returned HTTP {status} with a non-JSON response"),
            )
            .retry_after(retry))
        })
        .await
        .map_err(Into::into)
}

fn lastfm_failure(
    method: &str,
    params: &[(&str, &str)],
    status: reqwest::StatusCode,
    retry: Option<std::time::Duration>,
    value: &Value,
) -> Option<ProviderFailure> {
    if let Some(error) = value.get("error") {
        let code = error.as_i64().unwrap_or_default();
        let api_message = value
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("request failed");
        let kind = match code {
            33 => ProviderFailureKind::Entitlement,
            29 => ProviderFailureKind::RateLimited,
            10 | 26 => ProviderFailureKind::Authentication,
            11 | 16 => ProviderFailureKind::Transient,
            _ => ProviderFailureKind::Permanent,
        };
        let message = if code == 6 && method.starts_with("user.") {
            params
                .iter()
                .find_map(|(name, value)| (*name == "user").then_some(value.trim()))
                .filter(|username| !username.is_empty())
                .map(|username| {
                    format!(
                        "Last.fm user \u{201c}{username}\u{201d} was not found. Check the username in Preferences."
                    )
                })
                .unwrap_or_else(|| format!("Last.fm error {code}: {api_message}"))
        } else {
            format!("Last.fm error {code}: {api_message}")
        };
        let failure = ProviderFailure::new(kind, message);
        return Some(if kind == ProviderFailureKind::RateLimited {
            failure.retry_after(retry)
        } else {
            failure
        });
    }
    if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
        return Some(
            ProviderFailure::new(
                ProviderFailureKind::RateLimited,
                "Last.fm rate limit exceeded",
            )
            .retry_after(retry),
        );
    }
    if status.is_success() {
        return None;
    }
    let kind = if status.is_server_error() {
        ProviderFailureKind::Transient
    } else if matches!(
        status,
        reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
    ) {
        ProviderFailureKind::Authentication
    } else {
        ProviderFailureKind::Permanent
    };
    Some(ProviderFailure::new(
        kind,
        format!("Last.fm returned HTTP {status}"),
    ))
}

#[cfg(test)]
async fn get_json_with_retry(request: reqwest::RequestBuilder) -> Result<Value> {
    let mut last_error = None;
    for attempt in 0..3 {
        let Some(next) = request.try_clone() else {
            bail!("recommendation request could not be retried");
        };
        match next.send().await {
            Ok(response) if response.status().is_success() => {
                return response
                    .json()
                    .await
                    .context("decode recommendation response");
            }
            Ok(response)
                if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS
                    || response.status().is_server_error() =>
            {
                last_error = Some(anyhow::anyhow!(
                    "recommendation source returned HTTP {}",
                    response.status()
                ));
            }
            Ok(response) => bail!("recommendation source returned HTTP {}", response.status()),
            Err(error) => last_error = Some(error.into()),
        }
        if attempt < 2 {
            tokio::time::sleep(std::time::Duration::from_millis(250 * (1 << attempt))).await;
        }
    }
    Err(last_error.unwrap_or_else(|| anyhow::anyhow!("recommendation request failed")))
}

async fn trumped_download_sources(state: &AppState) -> Result<Vec<RecommendationSource>> {
    let mut groups: Vec<TrumpedSourceGroup> = Vec::new();
    let mut group_indexes: HashMap<String, usize> = HashMap::new();
    let handled_sources = state
        .db
        .handled_channel_sources("trumped_downloads")
        .await?;
    let handled = handled_sources
        .iter()
        .map(|source| source.id.clone())
        .collect::<HashSet<_>>();
    let handled_downloads = handled_sources
        .iter()
        .flat_map(|source| &source.trumped_downloads)
        .map(|source| (source.client.clone(), source.info_hash.to_ascii_lowercase()))
        .collect::<HashSet<_>>();
    for link in state.db.unregistered_downloads().await? {
        if handled_downloads.contains(&(link.client.clone(), link.info_hash.to_ascii_lowercase())) {
            continue;
        }
        let Some(tracker) = link.tracker.as_deref() else {
            continue;
        };
        let Some(name) = link.torrent_name.as_deref() else {
            continue;
        };
        let parsed = parse_download_release_name(name);
        let (artist, title, year) = (parsed.artist, parsed.title, parsed.year);
        let identity = trumped_source_identity(tracker, &artist, &title, year);
        if title.is_empty() {
            continue;
        }
        if let Some(index) = group_indexes.get(&identity).copied() {
            groups[index].links.push(link);
        } else {
            group_indexes.insert(identity, groups.len());
            groups.push(TrumpedSourceGroup {
                tracker: tracker.to_owned(),
                artist,
                title,
                year,
                links: vec![link],
            });
        }
    }

    let mut sources = Vec::with_capacity(groups.len());
    for group in groups {
        let TrumpedSourceGroup {
            tracker,
            artist,
            title,
            year,
            mut links,
        } = group;
        links.sort_by(|left, right| {
            left.client
                .cmp(&right.client)
                .then_with(|| left.info_hash.cmp(&right.info_hash))
        });
        let fingerprint = links
            .iter()
            .map(|link| format!("{}\0{}", link.client, link.info_hash.to_ascii_lowercase()))
            .collect::<Vec<_>>()
            .join("\0");
        let digest = Sha256::digest(fingerprint.as_bytes());
        let id = format!(
            "trumped:{}:{}",
            tracker.to_ascii_lowercase(),
            &hex::encode(digest)[..20]
        );
        if handled.contains(&id) {
            continue;
        }
        let mut lookup_files = Vec::new();
        let mut trumped_downloads = Vec::with_capacity(links.len());
        for link in links {
            let name = link
                .torrent_name
                .clone()
                .unwrap_or_else(|| link.info_hash.clone());
            trumped_downloads.push(TrumpedDownloadRef {
                client: link.client.clone(),
                info_hash: link.info_hash.to_ascii_lowercase(),
                name,
                tracker: tracker.to_ascii_lowercase(),
            });
            let Some(client) = state.download_clients.get(&link.client) else {
                tracing::warn!(
                    client = link.client,
                    "trumped download client is not configured"
                );
                continue;
            };
            match client.files(&link.info_hash).await {
                Ok(files) => files,
                Err(error) => {
                    tracing::warn!(
                        client = link.client,
                        %error,
                        "trumped download file list unavailable"
                    );
                    Vec::new()
                }
            }
            .into_iter()
            .for_each(|file| lookup_files.push(file));
        }
        sources.push(RecommendationSource {
            id,
            rank: sources.len() as u32 + 1,
            artist,
            title,
            year,
            artwork: None,
            url: None,
            mbid: None,
            score: None,
            catalog_country: None,
            substituted_from: None,
            trumped_downloads,
            lookup_files,
        });
    }
    Ok(sources)
}

fn trumped_source_identity(tracker: &str, artist: &str, title: &str, year: Option<i64>) -> String {
    format!(
        "{}\0{}\0{}\0{}",
        tracker.to_ascii_lowercase(),
        trumped_identity_component(artist),
        trumped_identity_component(title),
        year.map(|value| value.to_string()).unwrap_or_default()
    )
}

fn trumped_identity_component(value: &str) -> String {
    normalized(value)
        .split_whitespace()
        .filter(|token| !matches!(*token, "v0" | "v2" | "320" | "flac" | "mp3" | "web" | "cdm"))
        .collect::<Vec<_>>()
        .join(" ")
}

async fn resolve_source(
    state: &Arc<AppState>,
    source: RecommendationSource,
    preferences: &RuntimePreferences,
    download_index: &ReleaseDownloadIndex,
) -> Result<ChannelPackItem> {
    if let Some(id) = source.id.strip_prefix(LIBRARY_ALBUM_SOURCE_PREFIX) {
        let release_id = id.parse().context("invalid indexed library album id")?;
        return resolve_release_with_index(state, source, release_id, preferences, download_index)
            .await;
    }
    if let Some((provider, source_key, fingerprint)) = external_source_identity(&source)
        && let Some(release_id) = state
            .db
            .external_release_link(provider, source_key, &fingerprint)
            .await?
        && let Ok(item) = resolve_release_with_index(
            state,
            source.clone(),
            release_id,
            preferences,
            download_index,
        )
        .await
    {
        return Ok(item);
    }
    if let Some(item) =
        resolve_tracker_source(state, source.clone(), preferences, download_index).await?
    {
        return Ok(item);
    }
    if source.id.starts_with("lastfm:")
        && source.substituted_from.is_none()
        && let Some(candidates) = apple_containing_releases(state, &source).await?
    {
        for candidate in candidates {
            if let Some(item) =
                resolve_tracker_source(state, candidate, preferences, download_index).await?
            {
                return Ok(item);
            }
        }
    }
    let reason = if source.id.starts_with("trumped:") {
        "No matching release is currently available on a configured tracker"
    } else {
        "No matching long-form release is currently available on a configured tracker"
    };
    Ok(unresolved_item(
        source,
        RecommendationMatchState::Unmatched,
        PackItemPlanState::Unmatched,
        reason,
    ))
}

async fn resolve_tracker_source(
    state: &Arc<AppState>,
    source: RecommendationSource,
    preferences: &RuntimePreferences,
    download_index: &ReleaseDownloadIndex,
) -> Result<Option<ChannelPackItem>> {
    if source.id.starts_with("trumped:") {
        return resolve_trumped_tracker_source(state, source, preferences, download_index).await;
    }
    let alias_titles = title_aliases(&source.title)
        .into_iter()
        .map(|alias| normalized(&alias.title))
        .collect::<Vec<_>>();
    let mut cached_matches = state
        .db
        .external_release_candidates(&alias_titles)
        .await?
        .into_iter()
        .filter(|release| is_long_form_release(release.release_type.as_deref()))
        .filter_map(|release| {
            let score = external_match_score(
                &source.title,
                &source.artist,
                source.year,
                &release.title,
                release.artist.as_deref(),
                release.year,
                release.release_type.as_deref(),
            )
            .score;
            (score >= REVIEW_THRESHOLD).then_some((score, release))
        })
        .collect::<Vec<_>>();
    cached_matches.sort_by(|left, right| right.0.partial_cmp(&left.0).unwrap_or(Ordering::Equal));
    if let Some((best_score, best)) = cached_matches.first()
        && let Some(release_id) = best.id
    {
        let close_runner_up = cached_matches.get(1).is_some_and(|(score, release)| {
            release.id != best.id && best_score - score < AUTO_MERGE_MARGIN
        });
        if *best_score >= AUTO_MERGE_THRESHOLD && !close_runner_up {
            let item = resolve_release_with_index(
                state,
                source.clone(),
                release_id,
                preferences,
                download_index,
            )
            .await?;
            persist_external_source_link(state, &source, release_id, "auto", Some(*best_score))
                .await?;
            return Ok(Some(item));
        }
        return Ok(Some(ambiguous_item(
            source,
            "A cached canonical release match needs confirmation",
            cached_matches
                .into_iter()
                .take(6)
                .map(|(_, release)| release)
                .collect(),
        )));
    }
    let mut groups = Vec::new();
    let queries = title_aliases(&source.title);
    let mut tracker_errors = Vec::new();
    let mut unavailable_error = None;
    let mut successful_lookups = 0usize;
    for (name, tracker) in &state.trackers {
        for query in &queries {
            let request = SearchRequest {
                query: tracker_query_title(&query.title),
                artist: Some(source.artist.clone()),
                release_type: None,
                year: if query.kind == crate::release_matcher::TitleAliasKind::Edition {
                    None
                } else {
                    source.year
                },
                format: None,
                encoding: None,
                media: None,
                page: Some(1),
            };
            match tracker
                .search_with_class(&request, RequestClass::Scheduled)
                .await
            {
                Ok((mut page, _)) => {
                    successful_lookups += 1;
                    cache_search_canonical(&state.db, name, &page).await?;
                    assign_search_ids(&state.db, &mut page).await?;
                    groups.extend(
                        page.groups
                            .into_iter()
                            .filter(|group| is_long_form_release(group.release_type.as_deref())),
                    );
                }
                Err(error) => {
                    tracing::warn!(tracker = name, %error, "channel tracker lookup failed");
                    let message = format!("{name}: {error}");
                    if unavailable_error.is_none() && is_provider_unavailable(&error) {
                        unavailable_error = Some(error);
                    }
                    tracker_errors.push(message);
                }
            }
        }
    }
    groups.sort_by_key(|group| group.id);
    groups.dedup_by_key(|group| group.id);
    let mut matches = groups
        .into_iter()
        .filter_map(|group| {
            let score = external_match_score(
                &source.title,
                &source.artist,
                source.year,
                &group.name,
                group.artist.as_deref(),
                group.year,
                group.release_type.as_deref(),
            )
            .score;
            (score >= REVIEW_THRESHOLD).then_some((score, group))
        })
        .collect::<Vec<_>>();
    matches.sort_by(|left, right| right.0.partial_cmp(&left.0).unwrap_or(Ordering::Equal));
    let Some((best_score, best)) = matches.first().cloned() else {
        if successful_lookups == 0 && !tracker_errors.is_empty() {
            if let Some(error) = unavailable_error {
                return Err(error);
            }
            bail!("tracker lookup incomplete: {}", tracker_errors.join("; "));
        }
        return Ok(None);
    };
    if let Some((second_score, second)) = matches.get(1)
        && best.id != second.id
        && best_score - second_score < AUTO_MERGE_MARGIN
    {
        return Ok(Some(ambiguous_item(
            source,
            "Multiple tracker releases matched with similar confidence",
            nearby_candidates(&matches, best_score),
        )));
    }
    if best_score < AUTO_MERGE_THRESHOLD {
        return Ok(Some(ambiguous_item(
            source,
            "A possible tracker release needs confirmation",
            nearby_candidates(&matches, best_score),
        )));
    }
    let release_id = best
        .id
        .context("matched tracker release has no canonical id")?;
    let item = resolve_release_with_index(
        state,
        source.clone(),
        release_id,
        preferences,
        download_index,
    )
    .await?;
    persist_external_source_link(state, &source, release_id, "auto", Some(best_score)).await?;
    Ok(Some(item))
}

pub(crate) fn external_source_identity(
    source: &RecommendationSource,
) -> Option<(&str, &str, String)> {
    let (provider, source_key) = source.id.split_once(':')?;
    if !matches!(provider, "apple" | "lastfm") || source_key.is_empty() {
        return None;
    }
    let value = serde_json::to_vec(&(
        crate::release_matcher::MATCHER_VERSION,
        normalized(&source.artist),
        normalized(&source.title),
        source.year,
        source
            .substituted_from
            .as_ref()
            .map(|value| (normalized(&value.title), normalized(&value.release_type))),
    ))
    .ok()?;
    Some((provider, source_key, hex::encode(Sha256::digest(value))))
}

pub async fn persist_external_source_link(
    state: &AppState,
    source: &RecommendationSource,
    release_id: uuid::Uuid,
    decision: &str,
    score: Option<f64>,
) -> Result<()> {
    let Some((provider, source_key, fingerprint)) = external_source_identity(source) else {
        return Ok(());
    };
    state
        .db
        .put_external_release_link(
            provider,
            source_key,
            release_id,
            decision,
            &fingerprint,
            score,
            serde_json::json!({
                "artist": source.artist,
                "title": source.title,
                "year": source.year,
            }),
        )
        .await
}

async fn resolve_trumped_tracker_source(
    state: &Arc<AppState>,
    source: RecommendationSource,
    preferences: &RuntimePreferences,
    download_index: &ReleaseDownloadIndex,
) -> Result<Option<ChannelPackItem>> {
    let origin = trumped_source_tracker(&source.id).with_context(
        || "trumped download source has no origin tracker; refresh the channel before replanning",
    )?;
    let (tracker_name, tracker) = state
        .trackers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(origin))
        .with_context(|| format!("origin tracker {origin} is not configured"))?;
    let identities = trumped_source_identities(&source);
    let mut last_error = None;
    for request in trumped_search_requests(&source, &identities) {
        match tracker
            .search_with_class(&request, RequestClass::Scheduled)
            .await
        {
            Ok((mut page, _)) => {
                cache_search_canonical(&state.db, tracker_name, &page).await?;
                assign_search_ids(&state.db, &mut page).await?;
                let mut scored = page
                    .groups
                    .into_iter()
                    .map(|group| {
                        let score = trumped_group_score(
                            &source,
                            &identities,
                            request.artist.as_deref(),
                            &group,
                        );
                        (score, group)
                    })
                    .collect::<Vec<_>>();
                scored
                    .sort_by(|left, right| right.0.partial_cmp(&left.0).unwrap_or(Ordering::Equal));
                let matches = scored
                    .iter()
                    .filter(|(score, _)| *score >= AUTO_MERGE_THRESHOLD)
                    .cloned()
                    .collect::<Vec<_>>();
                let Some((best_score, best)) = matches.first().cloned() else {
                    let weak = scored
                        .into_iter()
                        .filter(|(score, _)| *score >= 0.60)
                        .collect::<Vec<_>>();
                    if let Some(best) =
                        trumped_file_match_choice(tracker.as_ref(), &source.lookup_files, &weak)
                            .await
                    {
                        let release_id = best
                            .id
                            .context("file-matched tracker release has no canonical id")?;
                        return resolve_release_with_index(
                            state,
                            source,
                            release_id,
                            preferences,
                            download_index,
                        )
                        .await
                        .map(Some);
                    }
                    continue;
                };
                if let Some((second_score, second)) = matches.get(1)
                    && best.id != second.id
                    && best_score - second_score < 0.03
                {
                    if let Some(best) =
                        trumped_file_match_choice(tracker.as_ref(), &source.lookup_files, &matches)
                            .await
                    {
                        let release_id = best
                            .id
                            .context("file-matched tracker release has no canonical id")?;
                        return resolve_release_with_index(
                            state,
                            source,
                            release_id,
                            preferences,
                            download_index,
                        )
                        .await
                        .map(Some);
                    }
                    return Ok(Some(ambiguous_item(
                        source,
                        "Multiple same-tracker releases matched with similar confidence",
                        nearby_candidates(&matches, best_score),
                    )));
                }
                let release_id = best
                    .id
                    .context("matched tracker release has no canonical id")?;
                return resolve_release_with_index(
                    state,
                    source,
                    release_id,
                    preferences,
                    download_index,
                )
                .await
                .map(Some);
            }
            Err(error) => {
                tracing::warn!(tracker = tracker_name, %error, "trumped replacement lookup failed");
                if is_provider_unavailable(&error) {
                    return Err(error);
                }
                last_error = Some(error);
            }
        }
    }
    if let Some(error) = last_error {
        bail!("origin tracker lookup incomplete: {tracker_name}: {error}");
    }
    Ok(None)
}

fn trumped_source_tracker(source_id: &str) -> Option<&str> {
    let remainder = source_id.strip_prefix("trumped:")?;
    let (tracker, fingerprint) = remainder.split_once(':')?;
    (!tracker.is_empty() && !fingerprint.is_empty()).then_some(tracker)
}

fn trumped_search_requests(
    source: &RecommendationSource,
    identities: &[(String, String)],
) -> Vec<SearchRequest> {
    let mut requests = Vec::new();
    let mut seen = HashSet::new();
    let mut push = |title: &str, artist: Option<&str>, year: Option<i64>| {
        let title = title.trim();
        let artist = artist.map(str::trim).filter(|value| !value.is_empty());
        if title.is_empty() {
            return;
        }
        let key = format!(
            "{}\0{}\0{}",
            normalized(title),
            artist.map(normalized).unwrap_or_default(),
            year.map(|value| value.to_string()).unwrap_or_default()
        );
        if seen.insert(key) {
            requests.push(SearchRequest {
                query: Some(title.to_owned()),
                artist: artist.map(str::to_owned),
                year,
                page: Some(1),
                ..Default::default()
            });
        }
    };

    for (artist, title) in identities {
        push(title, Some(artist), source.year);
    }
    for (artist, title) in identities {
        push(title, Some(artist), None);
    }
    for (_, title) in identities {
        push(title, None, source.year);
    }
    for (_, title) in identities {
        push(title, None, None);
    }
    requests
}

fn trumped_source_identities(source: &RecommendationSource) -> Vec<(String, String)> {
    let titles = trumped_title_variants(&source.title);
    let mut identities = Vec::new();
    let mut seen = HashSet::new();
    let mut push = |artist: String, title: String| {
        let key = format!("{}\0{}", normalized(&artist), normalized(&title));
        if !title.trim().is_empty() && seen.insert(key) {
            identities.push((artist, title));
        }
    };

    if !source.artist.trim().is_empty() {
        let artists = trumped_artist_variants(&source.artist);
        for title in &titles {
            for artist in &artists {
                push(artist.clone(), title.clone());
            }
        }
    } else {
        for title in &titles {
            push(String::new(), title.clone());
        }
        let words = source
            .title
            .split_whitespace()
            .filter(|word| !is_download_metadata_token(word))
            .filter(|word| {
                !word
                    .trim_matches(|character: char| !character.is_ascii_digit())
                    .parse::<i64>()
                    .is_ok_and(|year| (1900..=2100).contains(&year))
            })
            .collect::<Vec<_>>();
        for split in [2usize, 1, 3, 4] {
            if words.len() <= split + 1 {
                continue;
            }
            let artist = words[..split].join(" ");
            for title in trumped_title_variants(&words[split..].join(" ")) {
                push(artist.clone(), title);
            }
        }
    }
    for (artist, title) in trumped_file_identities(source) {
        for artist in trumped_artist_variants(&artist) {
            push(artist, title.clone());
        }
    }
    identities
}

fn trumped_file_identities(source: &RecommendationSource) -> Vec<(String, String)> {
    let source_title = normalized(&source.title);
    source
        .lookup_files
        .iter()
        .filter_map(|file| {
            let path = std::path::Path::new(&file.name);
            let extension = path.extension()?.to_str()?.to_ascii_lowercase();
            if !matches!(
                extension.as_str(),
                "flac" | "mp3" | "m4a" | "aac" | "ogg" | "opus" | "wav" | "ape" | "wv"
            ) {
                return None;
            }
            let stem = path.file_stem()?.to_str()?;
            let stem = strip_track_number(stem);
            let (artist, title) = match stem.split_once(" - ") {
                Some((artist, title))
                    if !artist.chars().all(|character| character.is_ascii_digit()) =>
                {
                    (artist.trim(), title.trim())
                }
                _ => (source.artist.trim(), stem.trim()),
            };
            let title_normalized = normalized(title);
            if source_title.is_empty()
                || (!title_normalized.contains(&source_title)
                    && !source_title.contains(&title_normalized))
            {
                return None;
            }
            let artist = artist.replace(", ", " & ");
            (!artist.is_empty() && !title.is_empty()).then(|| (artist, title.to_owned()))
        })
        .collect()
}

fn strip_track_number(value: &str) -> &str {
    let trimmed = value.trim();
    let digits = trimmed
        .char_indices()
        .take_while(|(_, character)| character.is_ascii_digit())
        .last()
        .map(|(index, character)| index + character.len_utf8())
        .unwrap_or_default();
    if digits == 0 {
        return trimmed;
    }
    trimmed[digits..]
        .trim_start_matches(['.', '-', '_', ' '])
        .trim()
}

fn trumped_artist_variants(value: &str) -> Vec<String> {
    let value = strip_leading_catalog_code(value).trim();
    let mut values = vec![value.to_owned()];
    let lower = value.to_ascii_lowercase();
    let separators = [
        " feat. ",
        " feat ",
        " featuring ",
        " ft. ",
        " ft ",
        ",",
        " & ",
    ];
    if let Some(offset) = separators
        .iter()
        .filter_map(|separator| lower.find(separator))
        .min()
    {
        values.push(value[..offset].trim().to_owned());
    }
    values.retain(|value| !value.is_empty());
    values.dedup_by(|left, right| left.eq_ignore_ascii_case(right));
    values
}

fn trumped_title_variants(value: &str) -> Vec<String> {
    let mut values = vec![value.trim().to_owned()];
    let without_guest = strip_parenthetical_credit(value);
    if !without_guest.eq_ignore_ascii_case(value) {
        values.push(without_guest.clone());
    }
    for title in [value, without_guest.as_str()] {
        if let Some(base) = strip_trumped_title_suffix(title) {
            values.push(base);
        }
    }
    values.retain(|value| !value.trim().is_empty());
    values.dedup_by(|left, right| left.eq_ignore_ascii_case(right));
    values
}

fn strip_parenthetical_credit(value: &str) -> String {
    let mut output = value.to_owned();
    loop {
        let lower = output.to_ascii_lowercase();
        let Some(start) = ["(feat. ", "(feat ", "(featuring ", "(ft. ", "(ft "]
            .iter()
            .filter_map(|marker| lower.find(marker))
            .min()
        else {
            break;
        };
        let Some(end) = output[start..].find(')').map(|offset| start + offset) else {
            break;
        };
        output.replace_range(start..=end, "");
        output = output.split_whitespace().collect::<Vec<_>>().join(" ");
    }
    output
}

fn strip_trumped_title_suffix(value: &str) -> Option<String> {
    let value = value.trim();
    let lower = value.to_ascii_lowercase();
    for suffix in [
        " (promo cds)",
        " (remixes)",
        " (remix)",
        " (acoustic)",
        " (live)",
        " single",
    ] {
        if lower.ends_with(suffix) {
            return Some(value[..value.len() - suffix.len()].trim().to_owned());
        }
    }
    None
}

fn trumped_group_score(
    source: &RecommendationSource,
    identities: &[(String, String)],
    verified_artist: Option<&str>,
    group: &crate::model::SearchGroup,
) -> f64 {
    let mut score = 0.0_f64;
    for (artist, title) in identities {
        for year in [source.year, None] {
            score = score.max(external_score(
                title,
                artist,
                year,
                &group.name,
                group.artist.as_deref(),
                group.year,
                group.release_type.as_deref(),
            ));
            if verified_artist.is_some_and(|verified| normalized(verified) == normalized(artist)) {
                score = score.max(external_score(
                    title,
                    artist,
                    year,
                    &group.name,
                    Some(artist),
                    group.year,
                    group.release_type.as_deref(),
                ));
            }
        }
        if artist.is_empty()
            && normalized(title) == normalized(&group.name)
            && source
                .year
                .zip(group.year)
                .is_some_and(|(left, right)| (left - right).abs() <= 1)
        {
            score = score.max(0.90);
        }
    }

    if identities
        .iter()
        .any(|(_, title)| normalized(title) == normalized(&group.name))
    {
        score = (score + 0.03).min(1.0);
    }

    if let Some(intent) = trumped_release_intent(&source.title) {
        let matches_intent = normalized(&group.name).contains(intent)
            || group
                .release_type
                .as_deref()
                .is_some_and(|value| normalized(value).contains(intent))
            || group.torrents.iter().any(|torrent| {
                torrent
                    .remaster_title
                    .as_deref()
                    .is_some_and(|value| normalized(value).contains(intent))
            });
        if matches_intent {
            score = (score + 0.08).min(1.0);
        } else if identities
            .iter()
            .any(|(_, title)| normalized(title) == normalized(&group.name))
        {
            score = (score - 0.12).max(0.0);
        }
    } else if ["remix", "acoustic", "live"].iter().any(|intent| {
        normalized(&group.name).contains(intent)
            || group
                .release_type
                .as_deref()
                .is_some_and(|value| normalized(value).contains(intent))
            || group.torrents.iter().any(|torrent| {
                torrent
                    .remaster_title
                    .as_deref()
                    .is_some_and(|value| normalized(value).contains(intent))
            })
    }) {
        score = (score - 0.08).max(0.0);
    }
    score
}

async fn trumped_file_match_choice(
    tracker: &dyn TrackerClient,
    source_files: &[DownloadFile],
    matches: &[(f64, crate::model::SearchGroup)],
) -> Option<crate::model::SearchGroup> {
    if source_audio_manifest(source_files).is_empty() {
        return None;
    }
    let mut scored = Vec::new();
    for (_, group) in matches.iter().take(4) {
        let raw = match tracker
            .group_with_class(group.group_id, RequestClass::Scheduled)
            .await
        {
            Ok((_, raw)) => raw,
            Err(error) => {
                tracing::warn!(
                    tracker = tracker.name(),
                    group_id = group.group_id,
                    %error,
                    "trumped candidate manifest unavailable"
                );
                continue;
            }
        };
        scored.push((
            trumped_manifest_similarity(source_files, group, &raw),
            group.clone(),
        ));
    }
    scored.sort_by(|left, right| right.0.partial_cmp(&left.0).unwrap_or(Ordering::Equal));
    let (best_score, best) = scored.first()?;
    let second_score = scored
        .get(1)
        .map(|candidate| candidate.0)
        .unwrap_or_default();
    if *best_score >= 0.60 && best_score - second_score >= 0.15 {
        tracing::info!(
            tracker = tracker.name(),
            group_id = best.group_id,
            manifest_score = best_score,
            "resolved trumped release using downloaded file contents"
        );
        Some(best.clone())
    } else {
        None
    }
}

fn trumped_manifest_similarity(
    source_files: &[DownloadFile],
    group: &crate::model::SearchGroup,
    raw: &Value,
) -> f64 {
    let source = source_audio_manifest(source_files);
    if source.is_empty() {
        return 0.0;
    }
    let response = raw.get("response").unwrap_or(raw);
    let torrents = response
        .get("torrents")
        .and_then(Value::as_array)
        .into_iter()
        .flatten();
    let torrent_ids = group
        .torrents
        .iter()
        .map(|torrent| torrent.torrent_id)
        .collect::<HashSet<_>>();
    torrents
        .filter(|torrent| {
            value_i64(torrent, &["id", "torrentId"])
                .is_some_and(|torrent_id| torrent_ids.contains(&torrent_id))
        })
        .filter_map(|torrent| torrent.get("fileList").and_then(Value::as_str))
        .map(|file_list| {
            let target = file_list
                .split("|||")
                .filter_map(|entry| entry.rsplit_once("{{{").map(|(path, _)| path))
                .filter_map(audio_manifest_name)
                .collect::<HashSet<_>>();
            if target.is_empty() {
                return 0.0;
            }
            let intersection = source.intersection(&target).count() as f64;
            2.0 * intersection / (source.len() + target.len()) as f64
        })
        .fold(0.0, f64::max)
}

fn source_audio_manifest(files: &[DownloadFile]) -> HashSet<String> {
    files
        .iter()
        .filter_map(|file| audio_manifest_name(&file.name))
        .collect()
}

fn audio_manifest_name(path: &str) -> Option<String> {
    let path = std::path::Path::new(path);
    let extension = path.extension()?.to_str()?.to_ascii_lowercase();
    if !matches!(
        extension.as_str(),
        "flac" | "mp3" | "m4a" | "aac" | "ogg" | "opus" | "wav" | "ape" | "wv"
    ) {
        return None;
    }
    let stem = path.file_stem()?.to_str()?;
    Some(normalized(strip_track_number(stem)))
}

fn trumped_release_intent(value: &str) -> Option<&'static str> {
    let value = normalized(value);
    if value.contains("remix") {
        Some("remix")
    } else if value.contains("acoustic") {
        Some("acoustic")
    } else if value.contains("live") {
        Some("live")
    } else {
        None
    }
}

fn tracker_query_title(value: &str) -> Option<String> {
    let value = value.trim();
    value
        .chars()
        .any(char::is_alphanumeric)
        .then(|| value.to_owned())
}

#[cfg(test)]
fn base_edition_title(title: &str) -> Option<String> {
    title_aliases(title)
        .into_iter()
        .find(|alias| alias.kind == crate::release_matcher::TitleAliasKind::Edition)
        .map(|alias| alias.title)
}

#[derive(Debug, Clone)]
struct AppleCollection {
    id: i64,
    artist: String,
    title: String,
    year: Option<i64>,
    artwork: Option<String>,
    url: Option<String>,
    is_ep: bool,
}

async fn apple_containing_releases(
    state: &Arc<AppState>,
    source: &RecommendationSource,
) -> Result<Option<Vec<RecommendationSource>>> {
    let country = source.catalog_country.as_deref().unwrap_or("AU");
    let cache_key = hex::encode(Sha256::digest(
        format!(
            "{}\0{}\0{}",
            country.to_ascii_uppercase(),
            normalized(&source.artist),
            normalized(&source.title)
        )
        .as_bytes(),
    ));
    if let Some(cached) = state
        .db
        .get_snapshot::<Vec<Value>>("apple", "song-collections", &cache_key)
        .await?
        && cached.expires_at > Utc::now()
    {
        return apple_sources_from_cache(source, cached.value).map(Some);
    }

    let search = apple_json(
        state,
        state
            .source_client
            .get(format!("{APPLE_SEARCH_ROOT}/search"))
            .query(&[
                ("term", format!("{} {}", source.artist, source.title)),
                ("country", country.to_ascii_uppercase()),
                ("media", "music".to_owned()),
                ("entity", "song".to_owned()),
                ("attribute", "songTerm".to_owned()),
                ("limit", "50".to_owned()),
            ]),
    )
    .await?;
    let mut ids = search
        .get("results")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|item| {
            item.get("artistName")
                .and_then(Value::as_str)
                .is_some_and(|artist| normalized(artist) == normalized(&source.artist))
                && item
                    .get("trackName")
                    .and_then(Value::as_str)
                    .is_some_and(|title| normalized(title) == normalized(&source.title))
        })
        .filter_map(|item| item.get("collectionId").and_then(Value::as_i64))
        .collect::<Vec<_>>();
    ids.sort_unstable();
    ids.dedup();
    ids.truncate(20);

    let mut values = Vec::new();
    if !ids.is_empty() {
        let ids = ids.iter().map(i64::to_string).collect::<Vec<_>>().join(",");
        let lookup = apple_json(
            state,
            state
                .source_client
                .get(format!("{APPLE_SEARCH_ROOT}/lookup"))
                .query(&[("id", ids), ("country", country.to_ascii_uppercase())]),
        )
        .await?;
        values = lookup
            .get("results")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
    }
    let now = Utc::now();
    let ttl = if values.is_empty() {
        ChronoDuration::hours(24)
    } else {
        ChronoDuration::days(7)
    };
    state
        .db
        .put_snapshot(
            "apple",
            "song-collections",
            &cache_key,
            &values,
            &Value::Array(values.clone()),
            now,
            now + ttl,
        )
        .await?;
    apple_sources_from_cache(source, values).map(Some)
}

async fn apple_json(state: &AppState, request: reqwest::RequestBuilder) -> Result<Value> {
    provider_json(state, "apple", RequestClass::Scheduled, request).await
}

async fn provider_json(
    state: &AppState,
    provider: &str,
    class: RequestClass,
    request: reqwest::RequestBuilder,
) -> Result<Value> {
    state
        .providers
        .execute(provider, class, || async {
            let response = request
                .send()
                .await
                .map_err(|error| ProviderFailure::new(ProviderFailureKind::Transient, error))?;
            let status = response.status();
            let retry = retry_after(&response);
            if !status.is_success() {
                let kind = if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                    ProviderFailureKind::RateLimited
                } else if matches!(
                    status,
                    reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
                ) {
                    ProviderFailureKind::Authentication
                } else if status.is_server_error() {
                    ProviderFailureKind::Transient
                } else {
                    ProviderFailureKind::Permanent
                };
                return Err(ProviderFailure::new(
                    kind,
                    format!("recommendation source returned HTTP {status}"),
                )
                .retry_after(retry));
            }
            response
                .json()
                .await
                .map_err(|error| ProviderFailure::new(ProviderFailureKind::Transient, error))
        })
        .await
        .map_err(Into::into)
}

fn apple_sources_from_cache(
    source: &RecommendationSource,
    values: Vec<Value>,
) -> Result<Vec<RecommendationSource>> {
    let mut collections = values
        .into_iter()
        .filter_map(|item| {
            let artist = item.get("artistName")?.as_str()?.to_owned();
            if normalized(&artist) != normalized(&source.artist) {
                return None;
            }
            let title = item.get("collectionName")?.as_str()?.to_owned();
            let normalized_title = normalized(&title);
            let track_count = item.get("trackCount").and_then(Value::as_i64).unwrap_or(0);
            if track_count <= 1 || normalized_title.ends_with(" single") {
                return None;
            }
            let is_ep = normalized_title.ends_with(" ep") || (2..=8).contains(&track_count);
            Some(AppleCollection {
                id: item.get("collectionId")?.as_i64()?,
                artist,
                title,
                year: item
                    .get("releaseDate")
                    .and_then(Value::as_str)
                    .and_then(|date| date.get(..4))
                    .and_then(|year| year.parse().ok()),
                artwork: item
                    .get("artworkUrl100")
                    .and_then(Value::as_str)
                    .map(|url| url.replace("100x100bb", "600x600bb")),
                url: item
                    .get("collectionViewUrl")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                is_ep,
            })
        })
        .collect::<Vec<_>>();
    collections.sort_by(|left, right| {
        left.is_ep
            .cmp(&right.is_ep)
            .then_with(|| right.year.cmp(&left.year))
    });
    collections.dedup_by_key(|item| item.id);
    Ok(collections
        .into_iter()
        .map(|collection| RecommendationSource {
            id: source.id.clone(),
            rank: source.rank,
            artist: collection.artist,
            title: collection.title,
            year: collection.year,
            artwork: collection.artwork.or_else(|| source.artwork.clone()),
            url: collection.url,
            mbid: None,
            score: source.score,
            catalog_country: source.catalog_country.clone(),
            substituted_from: Some(RecommendationSubstitution {
                title: source.title.clone(),
                url: source.url.clone(),
                mbid: source.mbid.clone(),
                release_type: "single".into(),
            }),
            trumped_downloads: Vec::new(),
            lookup_files: Vec::new(),
        })
        .collect())
}

pub async fn resolve_release(
    state: &Arc<AppState>,
    source: RecommendationSource,
    release_id: uuid::Uuid,
    preferences: &RuntimePreferences,
) -> Result<ChannelPackItem> {
    if source.id.starts_with(LIBRARY_ALBUM_SOURCE_PREFIX) {
        bail!("Library album packs use the indexed album match");
    }
    let download_index = ReleaseDownloadIndex::load(state).await?;
    resolve_release_with_index(state, source, release_id, preferences, &download_index).await
}

async fn resolve_release_with_index(
    state: &Arc<AppState>,
    source: RecommendationSource,
    release_id: uuid::Uuid,
    preferences: &RuntimePreferences,
    download_index: &ReleaseDownloadIndex,
) -> Result<ChannelPackItem> {
    let trumped_tracker = if source.id.starts_with("trumped:") {
        Some(trumped_source_tracker(&source.id).with_context(|| {
            "trumped download source has no origin tracker; refresh the channel before attaching a release"
        })?)
    } else {
        None
    };
    let detail = state
        .db
        .get_release_detail(release_id)
        .await?
        .context("canonical release detail is unavailable")?;
    let library_album = source.id.starts_with(LIBRARY_ALBUM_SOURCE_PREFIX);
    if library_album
        && !detail
            .release
            .release_type
            .as_deref()
            .is_some_and(|kind| kind.eq_ignore_ascii_case("album"))
    {
        bail!("the indexed release is no longer classified as an album");
    }
    if !source.id.starts_with("trumped:")
        && !is_long_form_release(detail.release.release_type.as_deref())
    {
        bail!("only long-form releases can be attached to a channel pack");
    }
    let mut variants = detail.variants;
    if let Some(tracker) = trumped_tracker {
        variants.retain(|variant| variant.tracker.eq_ignore_ascii_case(tracker));
    } else if library_album {
        variants.retain(|variant| state.trackers.contains_key(&variant.tracker));
    }
    for variant in &mut variants {
        variant.eligibility = Some(preferences.release.eligibility(
            &variant.tracker,
            variant.format.as_deref(),
            variant.encoding.as_deref(),
            variant.media.as_deref(),
            variant.size,
            variant.leech_status,
            variant.can_use_token || !variant.token_eligibility_known,
        ));
    }
    let downloads = if trumped_tracker.is_some() {
        state
            .db
            .downloads_for_refs(&source.trumped_downloads)
            .await?
    } else {
        download_index.matching(&source, &detail.release)
    };
    let (mut owned, mut downloading) = if trumped_tracker.is_some() {
        (false, false)
    } else {
        state
            .db
            .release_download_flags(detail.release.id.unwrap_or(release_id))
            .await?
    };
    if trumped_tracker.is_none() {
        owned |= downloads.iter().any(|download| download.in_library);
        downloading |= downloads
            .iter()
            .any(|download| !download.in_library && download.live.progress < 1.0);
    }
    let (plan_state, plan, reason, replacement) = if let Some(tracker) = trumped_tracker {
        let preferred = preferred_eligible_variant(&variants, &preferences.release, &source.title);
        if let Some(preferred) = preferred {
            let target_downloads = state
                .db
                .torrent_downloads(tracker, preferred.torrent_id)
                .await?;
            let target_state = if target_downloads
                .iter()
                .any(|download| download.live.progress >= 1.0)
            {
                ReplacementTargetState::Complete
            } else if target_downloads.is_empty() {
                ReplacementTargetState::Missing
            } else {
                ReplacementTargetState::Downloading
            };
            let replacement = ReplacementTarget {
                tracker: preferred.tracker.clone(),
                torrent_id: preferred.torrent_id,
                state: target_state.clone(),
                format: preferred.format.clone(),
                encoding: preferred.encoding.clone(),
                media: preferred.media.clone(),
                size: preferred.size,
                downloads: target_downloads,
            };
            let (state_value, plan, reason) = match target_state {
                ReplacementTargetState::Complete => (
                    PackItemPlanState::CleanupReady,
                    None,
                    Some(format!(
                        "The preferred current {} torrent is complete; the trumped copy is ready for guarded cleanup",
                        tracker.to_ascii_uppercase()
                    )),
                ),
                ReplacementTargetState::Downloading => (
                    PackItemPlanState::AlreadyDownloading,
                    None,
                    Some(format!(
                        "The preferred current {} torrent is already downloading; cleanup will wait for completion",
                        tracker.to_ascii_uppercase()
                    )),
                ),
                ReplacementTargetState::Missing => {
                    plan_exact_variant(&state.profiles, preferred, &preferences.release)
                }
            };
            (state_value, plan, reason, Some(replacement))
        } else {
            (
                PackItemPlanState::PolicyBlocked,
                None,
                Some(format!(
                    "No current {} torrent satisfies the configured quality and media rules",
                    tracker.to_ascii_uppercase()
                )),
                None,
            )
        }
    } else if owned {
        (
            PackItemPlanState::AlreadyOwned,
            None,
            Some("Already present in the Library".into()),
            None,
        )
    } else if downloading {
        (
            PackItemPlanState::AlreadyDownloading,
            None,
            Some("A download for this release is already active".into()),
            None,
        )
    } else {
        let (state_value, plan, reason) = plan_variant(
            &state.profiles,
            &variants,
            &preferences.release,
            u32::MAX,
            &source.title,
        );
        (state_value, plan, reason, None)
    };
    Ok(ChannelPackItem {
        ordinal: source.rank,
        source,
        match_state: RecommendationMatchState::Matched,
        release: Some(detail.release),
        variants,
        candidates: Vec::new(),
        downloads,
        plan_state,
        plan,
        replacement,
        reason,
        job_id: None,
        job: None,
        acquisition: None,
        fulfillment: None,
        disposition: Default::default(),
        selectable: false,
    })
}

fn preferred_eligible_variant<'a>(
    variants: &'a [TorrentVariant],
    preferences: &ReleasePreferences,
    edition_intent: &str,
) -> Option<&'a TorrentVariant> {
    let mut eligible = variants
        .iter()
        .filter(|variant| {
            variant
                .eligibility
                .as_ref()
                .is_some_and(|eligibility| eligibility.eligible)
        })
        .collect::<Vec<_>>();
    eligible.sort_by(|left, right| compare_variants(left, right, preferences, edition_intent));
    eligible.into_iter().next()
}

fn plan_exact_variant(
    profiles: &HashMap<String, crate::model::DownloadProfile>,
    variant: &TorrentVariant,
    preferences: &ReleasePreferences,
) -> (PackItemPlanState, Option<PlannedDownload>, Option<String>) {
    let Some(eligibility) = variant.eligibility.as_ref() else {
        return (
            PackItemPlanState::PolicyBlocked,
            None,
            Some("The preferred replacement has no eligibility result".into()),
        );
    };
    let policy = preferences.tracker_policy(&variant.tracker);
    if eligibility.requires_token && !policy.auto_use_tokens {
        return (
            PackItemPlanState::PolicyBlocked,
            None,
            Some(format!(
                "The preferred replacement requires a {} token, but automatic token use is disabled",
                variant.tracker.to_ascii_uppercase()
            )),
        );
    }
    let Some(profile) = policy
        .download_profile
        .filter(|profile| profiles.contains_key(profile))
    else {
        return (
            PackItemPlanState::NoProfile,
            None,
            Some("No download profile is configured for the preferred replacement".into()),
        );
    };
    let token_cost = if eligibility.requires_token {
        eligibility.token_cost.unwrap_or_default()
    } else {
        0
    };
    (
        PackItemPlanState::Executable,
        Some(PlannedDownload {
            tracker: variant.tracker.clone(),
            torrent_id: variant.torrent_id,
            profile,
            use_token: eligibility.requires_token,
            token_cost,
            size: variant.size,
            format: variant.format.clone(),
            encoding: variant.encoding.clone(),
            media: variant.media.clone(),
        }),
        None,
    )
}

fn plan_variant(
    profiles: &HashMap<String, crate::model::DownloadProfile>,
    variants: &[TorrentVariant],
    preferences: &ReleasePreferences,
    token_budget: u32,
    edition_intent: &str,
) -> (PackItemPlanState, Option<PlannedDownload>, Option<String>) {
    let mut candidates = variants
        .iter()
        .filter_map(|variant| {
            let eligibility = variant.eligibility.as_ref()?;
            let policy = preferences.tracker_policy(&variant.tracker);
            let token_cost = eligibility.token_cost.unwrap_or_default();
            if !eligibility.eligible
                || (eligibility.requires_token
                    && (!policy.auto_use_tokens || token_cost > token_budget))
            {
                return None;
            }
            Some((variant, eligibility.requires_token, token_cost))
        })
        .collect::<Vec<_>>();
    candidates.sort_by(|(left, _, _), (right, _, _)| {
        compare_variants(left, right, preferences, edition_intent)
    });
    let Some((variant, use_token, token_cost)) = candidates.first() else {
        return (
            PackItemPlanState::PolicyBlocked,
            None,
            Some("No torrent variant satisfies the configured tracker and quality rules".into()),
        );
    };
    let profile = preferences
        .tracker_policy(&variant.tracker)
        .download_profile
        .filter(|profile| profiles.contains_key(profile));
    let Some(profile) = profile else {
        return (
            PackItemPlanState::NoProfile,
            None,
            Some("No download profile is configured".into()),
        );
    };
    (
        PackItemPlanState::Executable,
        Some(PlannedDownload {
            tracker: variant.tracker.clone(),
            torrent_id: variant.torrent_id,
            profile,
            use_token: *use_token,
            token_cost: if *use_token { *token_cost } else { 0 },
            size: variant.size,
            format: variant.format.clone(),
            encoding: variant.encoding.clone(),
            media: variant.media.clone(),
        }),
        None,
    )
}

pub async fn coordinate_pack_plan(
    state: &AppState,
    items: &mut [ChannelPackItem],
    preferences: &RuntimePreferences,
) {
    let mut remaining_by_client = HashMap::new();
    for (name, client) in &state.download_clients {
        let capacity = match client.free_space().await {
            Ok(value) if value >= 0 => Some(value),
            Ok(_) => None,
            Err(error) => {
                tracing::warn!(client = name, %error, "channel planner could not read free space");
                None
            }
        };
        remaining_by_client.insert(name.clone(), capacity);
    }

    apply_pack_constraints(
        &state.profiles,
        items,
        preferences,
        &mut remaining_by_client,
    );
}

fn apply_pack_constraints(
    profiles: &HashMap<String, crate::model::DownloadProfile>,
    items: &mut [ChannelPackItem],
    preferences: &RuntimePreferences,
    remaining_by_client: &mut HashMap<String, Option<i64>>,
) {
    let mut seen_releases = HashSet::new();
    let mut seen_torrents = HashSet::new();
    let mut token_uses: HashMap<String, u32> = HashMap::new();
    for item in items {
        if item.plan_state != PackItemPlanState::Executable {
            continue;
        }
        if let Some(release_id) = item.release.as_ref().and_then(|release| release.id)
            && !seen_releases.insert(release_id)
        {
            item.plan_state = PackItemPlanState::Duplicate;
            item.plan = None;
            item.reason =
                Some("Another recommendation in this pack resolves to the same release".into());
            continue;
        }

        let Some(mut plan) = item.plan.clone() else {
            continue;
        };
        let policy = preferences.release.tracker_policy(&plan.tracker);
        let used = token_uses.get(&plan.tracker).copied().unwrap_or_default();
        if plan.use_token && used.saturating_add(plan.token_cost) > policy.auto_token_limit {
            if item.replacement.is_some() {
                item.plan_state = PackItemPlanState::TokenBudgetExceeded;
                item.plan = None;
                item.reason = Some(format!(
                    "{} requires {} token{}; {} of {} already allocated for this pack",
                    plan.tracker.to_ascii_uppercase(),
                    plan.token_cost,
                    if plan.token_cost == 1 { "" } else { "s" },
                    used,
                    policy.auto_token_limit,
                ));
                continue;
            } else {
                let remaining = policy.auto_token_limit.saturating_sub(used);
                let (state_value, replacement, reason) = plan_variant(
                    profiles,
                    &item.variants,
                    &preferences.release,
                    remaining,
                    &item.source.title,
                );
                if let Some(replacement) = replacement {
                    plan = replacement;
                    item.plan_state = state_value;
                    item.reason = reason;
                } else {
                    item.plan_state = PackItemPlanState::TokenBudgetExceeded;
                    item.plan = None;
                    item.reason = Some(format!(
                        "{} requires {} token{}; {} of {} already allocated for this pack",
                        plan.tracker.to_ascii_uppercase(),
                        plan.token_cost,
                        if plan.token_cost == 1 { "" } else { "s" },
                        used,
                        policy.auto_token_limit,
                    ));
                    continue;
                }
            }
        }

        if !seen_torrents.insert((plan.tracker.clone(), plan.torrent_id, plan.profile.clone())) {
            item.plan_state = PackItemPlanState::Duplicate;
            item.plan = None;
            item.reason = Some("Another recommendation already selected this torrent".into());
            continue;
        }

        let Some(profile) = profiles.get(&plan.profile) else {
            item.plan_state = PackItemPlanState::NoProfile;
            item.plan = None;
            item.reason = Some("The selected download profile is no longer configured".into());
            continue;
        };
        if let (Some(size), Some(Some(remaining))) = (
            plan.size.filter(|size| *size > 0),
            remaining_by_client.get_mut(&profile.client),
        ) {
            if size > *remaining {
                item.plan_state = PackItemPlanState::CapacityBlocked;
                item.plan = None;
                item.reason = Some(format!(
                    "Not enough free space remains on download client {}",
                    profile.client
                ));
                continue;
            }
            *remaining -= size;
        }
        if plan.use_token {
            *token_uses.entry(plan.tracker.clone()).or_default() += plan.token_cost;
        }
        item.plan = Some(plan);
        item.reason = None;
    }
}

fn compare_variants(
    left: &TorrentVariant,
    right: &TorrentVariant,
    preferences: &ReleasePreferences,
    edition_intent: &str,
) -> Ordering {
    let mut ordering = Ordering::Equal;
    for criterion in &preferences.variant_sort_order {
        let next = match criterion {
            crate::model::VariantSortCriterion::Quality => {
                quality_rank(left, preferences).cmp(&quality_rank(right, preferences))
            }
            crate::model::VariantSortCriterion::Tracker => tracker_rank(&left.tracker, preferences)
                .cmp(&tracker_rank(&right.tracker, preferences)),
            crate::model::VariantSortCriterion::Media => {
                media_rank(left.media.as_deref(), preferences)
                    .cmp(&media_rank(right.media.as_deref(), preferences))
            }
            crate::model::VariantSortCriterion::Edition => {
                edition_rank(left.remaster_title.as_deref(), edition_intent).cmp(&edition_rank(
                    right.remaster_title.as_deref(),
                    edition_intent,
                ))
            }
        };
        ordering = ordering.then(next);
    }
    ordering
        .then_with(|| {
            right
                .seeders
                .unwrap_or_default()
                .cmp(&left.seeders.unwrap_or_default())
        })
        .then_with(|| left.torrent_id.cmp(&right.torrent_id))
}

fn tracker_rank(tracker: &str, preferences: &ReleasePreferences) -> usize {
    preferences
        .tracker_order
        .iter()
        .position(|value| value.eq_ignore_ascii_case(tracker))
        .unwrap_or(preferences.tracker_order.len())
}

fn quality_rank(variant: &TorrentVariant, preferences: &ReleasePreferences) -> usize {
    preferences.quality_rank(variant.format.as_deref(), variant.encoding.as_deref())
}

fn media_rank(media: Option<&str>, preferences: &ReleasePreferences) -> usize {
    preferences.media_rank(media)
}

fn edition_rank(remaster_title: Option<&str>, intent: &str) -> usize {
    let title = remaster_title.unwrap_or_default().to_ascii_lowercase();
    let intent = intent.to_ascii_lowercase();
    let enhanced = [
        "super deluxe",
        "deluxe",
        "expanded",
        "extended",
        "anniversary",
        "bonus track",
    ];
    let alternates = ["instrumental", "remix", "live", "karaoke"];
    let requested = enhanced
        .iter()
        .find(|label| intent.contains(**label))
        .copied();
    if requested.is_some_and(|label| title.contains(label)) {
        0
    } else if enhanced.iter().any(|label| title.contains(label)) {
        if requested.is_some() { 1 } else { 0 }
    } else if alternates.iter().any(|label| title.contains(label)) {
        3
    } else if requested.is_some() {
        2
    } else {
        1
    }
}

fn unresolved_item(
    source: RecommendationSource,
    match_state: RecommendationMatchState,
    plan_state: PackItemPlanState,
    reason: &str,
) -> ChannelPackItem {
    ChannelPackItem {
        ordinal: source.rank,
        source,
        match_state,
        release: None,
        variants: Vec::new(),
        candidates: Vec::new(),
        downloads: Vec::new(),
        plan_state,
        plan: None,
        replacement: None,
        reason: Some(reason.into()),
        job_id: None,
        job: None,
        acquisition: None,
        fulfillment: None,
        disposition: Default::default(),
        selectable: false,
    }
}

fn ambiguous_item(
    source: RecommendationSource,
    reason: &str,
    candidates: Vec<ReleaseSummary>,
) -> ChannelPackItem {
    ChannelPackItem {
        ordinal: source.rank,
        source,
        match_state: RecommendationMatchState::Ambiguous,
        release: None,
        variants: Vec::new(),
        candidates,
        downloads: Vec::new(),
        plan_state: PackItemPlanState::Ambiguous,
        plan: None,
        replacement: None,
        reason: Some(reason.into()),
        job_id: None,
        job: None,
        acquisition: None,
        fulfillment: None,
        disposition: Default::default(),
        selectable: false,
    }
}

fn nearby_candidates(matches: &[(f64, SearchGroup)], best_score: f64) -> Vec<ReleaseSummary> {
    matches
        .iter()
        .take_while(|(score, _)| best_score - score < 0.03)
        .take(6)
        .map(|(_, group)| ReleaseSummary {
            id: group.id,
            tracker: group.tracker.clone(),
            group_id: group.group_id,
            title: group.name.clone(),
            artist: group.artist.clone(),
            artists: Vec::new(),
            year: group.year,
            artwork: group.image.clone(),
            release_type: group.release_type.clone(),
            sources: group.sources.clone(),
            album_coverage: group.album_coverage.clone(),
        })
        .collect()
}

fn json_array<'a>(value: &'a Value, pointer: &str) -> Vec<&'a Value> {
    match value.pointer(pointer) {
        Some(Value::Array(items)) => items.iter().collect(),
        Some(Value::Object(_)) => value.pointer(pointer).into_iter().collect(),
        _ => Vec::new(),
    }
}

fn normalized_pair(artist: &str, title: &str) -> String {
    format!("{}\0{}", normalized(artist), normalized(title))
}

fn nonempty_string(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .map(str::to_owned)
}

fn largest_image(album: &Value) -> Option<String> {
    album
        .get("image")
        .and_then(Value::as_array)
        .and_then(|images| {
            images
                .iter()
                .rev()
                .find_map(|image| nonempty_string(image.get("#text")))
        })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use chrono::{Datelike, NaiveDate, TimeZone, Utc};
    use serde_json::json;
    use uuid::Uuid;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path},
    };

    use crate::model::{
        ChannelConfig, ChannelPackItem, CountryChartChannelSettings, DownloadEligibility,
        DownloadEligibilityReason, DownloadFile, DownloadProfile, LeechStatus, PackItemPlanState,
        PlannedDownload, RecommendationMatchState, RecommendationSource, ReleasePreferences,
        ReplacementTarget, ReplacementTargetState, RuntimePreferences, SearchGroup, SearchTorrent,
        TorrentVariant,
    };

    use super::{
        LIBRARY_ALBUM_PACK_SIZE, apple_chart_url, apple_sources_from_cache, apply_pack_constraints,
        base_edition_title, channel_is_due, compare_variants, get_json_with_retry, lastfm_failure,
        next_occurrence, next_refresh_at, parse_apple_chart, parse_download_release_name,
        tracker_query_title, trumped_group_score, trumped_identity_component,
        trumped_manifest_similarity, trumped_search_requests, trumped_source_identities,
        trumped_source_tracker, validate_channel, validate_channel_refresh,
        weekly_library_album_sample,
    };

    #[test]
    fn library_album_sample_is_stable_within_a_week_and_rotates_between_weeks() {
        let monday = NaiveDate::from_ymd_opt(2026, 11, 23).unwrap();
        let sunday = NaiveDate::from_ymd_opt(2026, 11, 29).unwrap();
        let next_monday = sunday.succ_opt().unwrap();
        let ids = (1..=200).map(Uuid::from_u128).collect::<Vec<_>>();
        let sample = weekly_library_album_sample(ids.clone(), monday.iso_week());
        assert_eq!(sample.len(), LIBRARY_ALBUM_PACK_SIZE);
        assert_eq!(
            weekly_library_album_sample(ids.iter().rev().copied().collect(), sunday.iso_week()),
            sample
        );

        let remaining = ids.iter().copied().filter(|id| *id != sample[0]).collect();
        let refilled = weekly_library_album_sample(remaining, monday.iso_week());
        assert_eq!(refilled.len(), sample.len());
        assert_eq!(refilled[..sample.len() - 1], sample[1..]);

        let next_sample = weekly_library_album_sample(ids, next_monday.iso_week());
        assert!(next_sample.iter().any(|id| !sample.contains(id)));
    }

    #[test]
    fn omits_symbol_only_titles_from_tracker_searches() {
        assert_eq!(tracker_query_title("÷"), None);
        assert_eq!(
            tracker_query_title(" 1989 (Taylor's Version) "),
            Some("1989 (Taylor's Version)".into())
        );
    }

    #[test]
    fn parses_common_private_tracker_download_names() {
        assert_eq!(
            parse_download_release_name("Galantis - Gold Dust (Remixes) - 2015 (WEB - V0)"),
            ("Galantis".into(), "Gold Dust (Remixes)".into(), Some(2015))
        );
        assert_eq!(
            parse_download_release_name("Coldplay - 2011 - Every Teardrop Is A Waterfall (V2)"),
            (
                "Coldplay".into(),
                "Every Teardrop Is A Waterfall".into(),
                Some(2011)
            )
        );
        assert_eq!(
            parse_download_release_name("Bruno Mars - Unorthodox Jukebox (2012) [FLAC]"),
            ("Bruno Mars".into(), "Unorthodox Jukebox".into(), Some(2012))
        );
        assert_eq!(
            parse_download_release_name("Rihanna - Te Amo [Single] 2010 V0"),
            ("Rihanna".into(), "Te Amo".into(), Some(2010))
        );
        assert_eq!(
            parse_download_release_name("[220729] All That Really Matters ~ ILLENIUM [WEB]"),
            ("ILLENIUM".into(), "All That Really Matters".into(), None)
        );
        assert_eq!(
            parse_download_release_name("Illenium · 2021 · First Time"),
            ("Illenium".into(), "First Time".into(), Some(2021))
        );
        assert_eq!(
            parse_download_release_name("Sleep Theory — Afterglow (2025) [WEB-FLAC 24-48]"),
            ("Sleep Theory".into(), "Afterglow".into(), Some(2025))
        );
        assert_eq!(
            trumped_identity_component("Hate That I Love You CDM V0 2007 WRE"),
            trumped_identity_component("Hate That I Love You CDM 320 2007 WRE")
        );
        assert_eq!(
            parse_download_release_name(
                "Himiko Kikuchi (菊池ひみこ) -1987.11.21- Flying Beagle {32DH 810} [CD-FLAC] (1987)"
            ),
            (
                "Himiko Kikuchi (菊池ひみこ)".into(),
                "Flying Beagle".into(),
                Some(1987)
            )
        );
        assert_eq!(
            parse_download_release_name("Steve Aoki. 2015 Darker Than Blood (Remixes) [V0]"),
            (
                "Steve Aoki".into(),
                "Darker Than Blood (Remixes)".into(),
                Some(2015)
            )
        );
        assert_eq!(
            parse_download_release_name(
                "Rihanna_feat._Ne-Yo-Hate_That_I_Love_You-(1753786)-CDM-V0-2007-WRE"
            ),
            (
                "Rihanna feat. Ne-Yo".into(),
                "Hate That I Love You".into(),
                Some(2007)
            )
        );
        assert_eq!(
            parse_download_release_name("[220729] All That Really Matters ~ ILLENIUM - [WEB] (V2)"),
            ("ILLENIUM".into(), "All That Really Matters".into(), None)
        );
        assert_eq!(
            parse_download_release_name(
                "2009 Magnificent (Remixes) [US, INTR-12601-2 , U2CDMREMIX] (V0)"
            ),
            (String::new(), "Magnificent (Remixes)".into(), Some(2009))
        );
        assert_eq!(
            parse_download_release_name("Masked.Wolf.Never.The.Same.2023.WEB.V0.Single"),
            (
                String::new(),
                "Masked Wolf Never The Same".into(),
                Some(2023)
            )
        );
    }

    fn trumped_source(artist: &str, title: &str, year: Option<i64>) -> RecommendationSource {
        RecommendationSource {
            id: "trumped:ops:0123456789abcdef0123".into(),
            rank: 1,
            artist: artist.into(),
            title: title.into(),
            year,
            artwork: None,
            url: None,
            mbid: None,
            score: None,
            catalog_country: None,
            substituted_from: None,
            trumped_downloads: Vec::new(),
            lookup_files: Vec::new(),
        }
    }

    fn search_group(name: &str, artist: &str, year: i64, release_type: &str) -> SearchGroup {
        SearchGroup {
            id: None,
            tracker: "ops".into(),
            group_id: 1,
            name: name.into(),
            artist: Some(artist.into()),
            year: Some(year),
            release_type: Some(release_type.into()),
            image: None,
            tags: Vec::new(),
            torrents: Vec::new(),
            sources: Vec::new(),
            album_coverage: None,
        }
    }

    #[test]
    fn trumped_sources_are_bound_to_their_origin_tracker() {
        assert_eq!(
            trumped_source_tracker("trumped:ops:0123456789abcdef0123"),
            Some("ops")
        );
        assert_eq!(trumped_source_tracker("trumped:0123456789abcdef0123"), None);
    }

    #[test]
    fn trumped_search_recovers_live_filename_shapes() {
        let source = trumped_source("", "Ed Sheeran The A Team", None);
        let identities = trumped_source_identities(&source);
        let requests = trumped_search_requests(&source, &identities);
        assert!(requests.iter().any(|request| {
            request.query.as_deref() == Some("The A Team")
                && request.artist.as_deref() == Some("Ed Sheeran")
        }));

        let shivering = trumped_source("ILLENIUM", "Shivering (feat. Spiritbox)", None);
        let identities = trumped_source_identities(&shivering);
        assert!(
            trumped_group_score(
                &shivering,
                &identities,
                Some("ILLENIUM"),
                &search_group("Shivering", "ILLENIUM", 2022, "Single")
            ) >= crate::release_matcher::AUTO_MERGE_THRESHOLD
        );
    }

    #[test]
    fn trumped_search_prefers_the_release_type_implied_by_the_old_name() {
        let source = trumped_source("", "Magnificent (Remixes)", Some(2009));
        let identities = trumped_source_identities(&source);
        let remix = trumped_group_score(
            &source,
            &identities,
            None,
            &search_group("Magnificent", "U2", 2009, "Remix"),
        );
        let single = trumped_group_score(
            &source,
            &identities,
            None,
            &search_group("Magnificent", "U2", 2009, "Single"),
        );
        assert!(remix >= crate::release_matcher::AUTO_MERGE_THRESHOLD);
        assert!(single < crate::release_matcher::AUTO_MERGE_THRESHOLD);
    }

    #[test]
    fn trumped_search_uses_downloaded_file_artist_credits() {
        let mut source = trumped_source("ILLENIUM", "All That Really Matters", None);
        source.lookup_files = vec![DownloadFile {
            name: "release/01. ILLENIUM, Teddy Swims - All That Really Matters.flac".into(),
            size: 1,
            progress: 1.0,
        }];
        let identities = trumped_source_identities(&source);
        assert!(identities.iter().any(|(artist, title)| {
            artist == "ILLENIUM & Teddy Swims" && title == "All That Really Matters"
        }));
        assert!(
            trumped_group_score(
                &source,
                &identities,
                Some("ILLENIUM"),
                &search_group(
                    "All That Really Matters",
                    "ILLENIUM and Teddy Swims",
                    2022,
                    "Single"
                )
            ) >= crate::release_matcher::AUTO_MERGE_THRESHOLD
        );
    }

    #[test]
    fn trumped_search_prefers_an_unqualified_release_over_a_remix_group() {
        let source = trumped_source("Coldplay", "Every Teardrop Is A Waterfall", Some(2011));
        let identities = trumped_source_identities(&source);
        let single = trumped_group_score(
            &source,
            &identities,
            Some("Coldplay"),
            &search_group("Every Teardrop Is A Waterfall", "Coldplay", 2011, "Single"),
        );
        let remix = trumped_group_score(
            &source,
            &identities,
            Some("Coldplay"),
            &search_group("Every Teardrop Is A Waterfall", "Coldplay", 2011, "Remix"),
        );
        assert!(single - remix >= 0.03);
    }

    #[test]
    fn trumped_manifest_matching_compares_downloaded_audio_contents() {
        let source_files = vec![
            DownloadFile {
                name: "release/01 - Every Teardrop Is A Waterfall.flac".into(),
                size: 1,
                progress: 1.0,
            },
            DownloadFile {
                name: "release/02 - Major Minus.flac".into(),
                size: 1,
                progress: 1.0,
            },
        ];
        let mut group = search_group("Every Teardrop Is A Waterfall", "Coldplay", 2011, "Single");
        group.torrents.push(SearchTorrent {
            tracker: "ops".into(),
            torrent_id: 10,
            edition_id: None,
            format: Some("FLAC".into()),
            encoding: Some("Lossless".into()),
            media: Some("CD".into()),
            size: None,
            seeders: None,
            leechers: None,
            snatched: None,
            freeleech: false,
            leech_status: LeechStatus::Regular,
            can_use_token: false,
            eligibility: None,
            remaster_title: None,
            info_hash: None,
            downloads: Vec::new(),
        });
        let raw = json!({
            "response": {
                "torrents": [{
                    "id": 10,
                    "fileList": "01 - Every Teardrop Is A Waterfall.flac{{{1}}}|||02 - Major Minus.flac{{{1}}}"
                }]
            }
        });
        assert_eq!(
            trumped_manifest_similarity(&source_files, &group, &raw),
            1.0
        );
    }

    #[test]
    fn weekly_schedule_is_dst_aware() {
        let channel = ChannelConfig::country_chart_default(Utc::now());
        let before = Utc.with_ymd_and_hms(2026, 10, 3, 20, 0, 0).unwrap();
        let next = next_occurrence(&channel, before).expect("next occurrence");
        assert_eq!(next, Utc.with_ymd_and_hms(2026, 10, 4, 19, 0, 0).unwrap());
    }

    #[test]
    fn failed_channels_retry_with_exponential_backoff() {
        let mut channel = ChannelConfig::country_chart_default(Utc::now());
        channel.enabled = true;
        let attempted = Utc.with_ymd_and_hms(2026, 7, 30, 0, 0, 0).unwrap();
        channel.last_attempt_at = Some(attempted);
        channel.last_error = Some("temporary source failure".into());
        channel.failure_count = 2;
        assert_eq!(
            next_refresh_at(&channel, attempted).expect("retry"),
            attempted + chrono::Duration::minutes(30)
        );
        assert!(
            !channel_is_due(&channel, attempted + chrono::Duration::minutes(29)).expect("not due")
        );
        assert!(channel_is_due(&channel, attempted + chrono::Duration::minutes(30)).expect("due"));
    }

    #[test]
    fn validates_lastfm_credentials_before_enabling() {
        let mut channel = ChannelConfig::lastfm_default(Utc::now());
        channel.enabled = true;
        channel.lastfm.as_mut().expect("settings").username = "listener".into();
        let error = validate_channel(&channel, false).expect_err("missing credential");
        assert!(error.to_string().contains("API key"));
        validate_channel(&channel, true).expect("valid channel");
    }

    #[test]
    fn validates_configurable_country_chart_size_and_migrates_legacy_settings() {
        let legacy: CountryChartChannelSettings =
            serde_json::from_value(json!({ "country": "GB" })).expect("legacy settings");
        assert_eq!(legacy.album_count, 100);

        let mut channel = ChannelConfig::country_chart_default(Utc::now());
        for album_count in [10, 25, 37, 50, 100] {
            channel
                .country_chart
                .as_mut()
                .expect("settings")
                .album_count = album_count;
            validate_channel(&channel, false).expect("valid chart size");
        }
        channel
            .country_chart
            .as_mut()
            .expect("settings")
            .album_count = 0;
        assert!(validate_channel(&channel, false).is_err());
        channel
            .country_chart
            .as_mut()
            .expect("settings")
            .album_count = 101;
        assert!(validate_channel(&channel, false).is_err());

        assert_eq!(
            apple_chart_url(" AU ", 37),
            "https://rss.applemarketingtools.com/api/v2/au/music/most-played/37/albums.json"
        );
    }

    #[test]
    fn requires_lastfm_username_for_manual_refresh() {
        let channel = ChannelConfig::lastfm_default(Utc::now());
        validate_channel(&channel, true).expect("disabled channel may be saved before setup");
        let error =
            validate_channel_refresh(&channel, true).expect_err("refresh requires username");
        assert!(error.to_string().contains("username"));
    }

    #[test]
    fn lastfm_pro_required_blocks_the_channel() {
        let failure = lastfm_failure(
            "user.getTopArtists",
            &[],
            reqwest::StatusCode::FORBIDDEN,
            None,
            &json!({"error": 33, "message": "Pro Required"}),
        )
        .unwrap();
        assert_eq!(
            failure.kind,
            crate::provider::ProviderFailureKind::Entitlement
        );
    }

    #[test]
    fn lastfm_user_not_found_is_actionable_even_on_http_404() {
        let failure = lastfm_failure(
            "user.getTopArtists",
            &[("user", "ccheers")],
            reqwest::StatusCode::NOT_FOUND,
            None,
            &json!({ "error": 6, "message": "User not found" }),
        )
        .expect("failure");

        assert_eq!(
            failure.kind,
            crate::provider::ProviderFailureKind::Permanent
        );
        assert_eq!(
            failure.message,
            "Last.fm user \u{201c}ccheers\u{201d} was not found. Check the username in Preferences."
        );
    }

    #[test]
    fn lastfm_http_errors_fall_back_when_the_body_has_no_api_error() {
        let failure = lastfm_failure(
            "artist.getTopAlbums",
            &[("artist", "Example")],
            reqwest::StatusCode::BAD_GATEWAY,
            None,
            &json!({}),
        )
        .expect("failure");

        assert_eq!(
            failure.kind,
            crate::provider::ProviderFailureKind::Transient
        );
        assert_eq!(failure.message, "Last.fm returned HTTP 502 Bad Gateway");
    }

    #[tokio::test]
    async fn recommendation_http_errors_do_not_expose_query_secrets() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/source"))
            .respond_with(ResponseTemplate::new(400))
            .mount(&server)
            .await;
        let client = reqwest::Client::new();
        let error = get_json_with_retry(
            client
                .get(format!("{}/source", server.uri()))
                .query(&[("api_key", "do-not-log-this")]),
        )
        .await
        .expect_err("source should fail");
        assert!(error.to_string().contains("HTTP 400"));
        assert!(!error.to_string().contains("do-not-log-this"));
    }

    #[test]
    fn parses_ranked_apple_album_feed() {
        let items = parse_apple_chart(&json!({
            "feed": {
                "results": [{
                    "artistName": "Artist",
                    "id": "42",
                    "name": "Album",
                    "releaseDate": "2026-07-01",
                    "artworkUrl100": "https://example/100x100bb.jpg",
                    "url": "https://music.apple.com/au/album/42"
                }]
            }
        }))
        .expect("parse chart");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].rank, 1);
        assert_eq!(items[0].year, Some(2026));
        assert_eq!(
            items[0].artwork.as_deref(),
            Some("https://example/600x600bb.jpg")
        );
    }

    #[test]
    fn strips_only_terminal_enhanced_edition_qualifiers() {
        assert_eq!(
            base_edition_title("Short n' Sweet (Deluxe)").as_deref(),
            Some("Short n' Sweet")
        );
        assert_eq!(
            base_edition_title("Album - Expanded Edition").as_deref(),
            Some("Album")
        );
        assert_eq!(base_edition_title("Deluxe Music"), None);
    }

    #[test]
    fn maps_exact_apple_song_collections_to_album_then_ep_candidates() {
        let source = RecommendationSource {
            id: "lastfm:static".into(),
            rank: 1,
            artist: "Sleep Theory".into(),
            title: "Static".into(),
            year: None,
            artwork: None,
            url: Some("https://last.fm/static".into()),
            mbid: Some("single-id".into()),
            score: Some(1.0),
            catalog_country: Some("AU".into()),
            substituted_from: None,
            trumped_downloads: Vec::new(),
            lookup_files: Vec::new(),
        };
        let candidates = apple_sources_from_cache(
            &source,
            vec![
                json!({
                    "wrapperType": "collection",
                    "collectionType": "Album",
                    "artistName": "Sleep Theory",
                    "collectionName": "Paper Hearts - EP",
                    "collectionId": 2,
                    "trackCount": 6,
                    "releaseDate": "2023-09-29T00:00:00Z"
                }),
                json!({
                    "wrapperType": "collection",
                    "collectionType": "Album",
                    "artistName": "Sleep Theory",
                    "collectionName": "Afterglow",
                    "collectionId": 1,
                    "trackCount": 12,
                    "releaseDate": "2025-05-16T00:00:00Z"
                }),
                json!({
                    "wrapperType": "collection",
                    "collectionType": "Album",
                    "artistName": "Sleep Theory",
                    "collectionName": "Static - Single",
                    "collectionId": 3,
                    "trackCount": 1,
                    "releaseDate": "2025-02-05T00:00:00Z"
                }),
            ],
        )
        .expect("Apple candidates");
        assert_eq!(candidates.len(), 2);
        assert_eq!(candidates[0].title, "Afterglow");
        assert_eq!(candidates[1].title, "Paper Hearts - EP");
        assert_eq!(
            candidates[0]
                .substituted_from
                .as_ref()
                .map(|value| value.title.as_str()),
            Some("Static")
        );
    }

    #[test]
    fn variant_order_matches_normal_tracker_quality_media_policy() {
        fn variant(tracker: &str, torrent_id: i64, encoding: &str, media: &str) -> TorrentVariant {
            TorrentVariant {
                tracker: tracker.into(),
                torrent_id,
                group_id: 1,
                info_hash: None,
                format: Some("FLAC".into()),
                encoding: Some(encoding.into()),
                media: Some(media.into()),
                size: Some(1),
                seeders: Some(10),
                leechers: None,
                snatched: None,
                freeleech: true,
                leech_status: LeechStatus::Freeleech,
                can_use_token: false,
                token_eligibility_known: true,
                eligibility: Some(DownloadEligibility {
                    eligible: true,
                    reason: DownloadEligibilityReason::Eligible,
                    requires_token: false,
                    token_available: false,
                    token_cost: Some(0),
                }),
                remaster_title: None,
                downloads: Vec::new(),
                library: None,
            }
        }
        let preferences = ReleasePreferences::default();
        let ops = variant("ops", 2, "Lossless", "CD");
        let red = variant("red", 1, "24bit Lossless", "WEB");
        assert!(compare_variants(&ops, &red, &preferences, "Album").is_gt());
    }

    #[test]
    fn pack_constraints_enforce_token_capacity_and_duplicate_limits() {
        fn item(rank: u32, torrent_id: i64, size: i64, token_cost: u32) -> ChannelPackItem {
            let use_token = token_cost > 0;
            let eligibility = DownloadEligibility {
                eligible: true,
                reason: DownloadEligibilityReason::Eligible,
                requires_token: use_token,
                token_available: use_token,
                token_cost: Some(token_cost),
            };
            let variant = TorrentVariant {
                tracker: "ops".into(),
                torrent_id,
                group_id: rank as i64,
                info_hash: None,
                format: Some("FLAC".into()),
                encoding: Some("Lossless".into()),
                media: Some("WEB".into()),
                size: Some(size),
                seeders: Some(10),
                leechers: None,
                snatched: None,
                freeleech: !use_token,
                leech_status: if use_token {
                    LeechStatus::Regular
                } else {
                    LeechStatus::Freeleech
                },
                can_use_token: use_token,
                token_eligibility_known: true,
                eligibility: Some(eligibility),
                remaster_title: None,
                downloads: Vec::new(),
                library: None,
            };
            ChannelPackItem {
                ordinal: rank,
                source: RecommendationSource {
                    id: format!("source:{rank}"),
                    rank,
                    artist: "Artist".into(),
                    title: format!("Album {rank}"),
                    year: None,
                    artwork: None,
                    url: None,
                    mbid: None,
                    score: None,
                    catalog_country: None,
                    substituted_from: None,
                    trumped_downloads: Vec::new(),
                    lookup_files: Vec::new(),
                },
                match_state: RecommendationMatchState::Matched,
                release: None,
                variants: vec![variant],
                candidates: Vec::new(),
                downloads: Vec::new(),
                plan_state: PackItemPlanState::Executable,
                plan: Some(PlannedDownload {
                    tracker: "ops".into(),
                    torrent_id,
                    profile: "ops".into(),
                    use_token,
                    token_cost,
                    size: Some(size),
                    format: Some("FLAC".into()),
                    encoding: Some("Lossless".into()),
                    media: Some("WEB".into()),
                }),
                replacement: None,
                reason: None,
                job_id: None,
                job: None,
                acquisition: None,
                fulfillment: None,
                disposition: Default::default(),
                selectable: false,
            }
        }

        let profiles = HashMap::from([(
            "ops".into(),
            DownloadProfile {
                name: "ops".into(),
                client: "music".into(),
                save_path: "/music".into(),
                tag: "ops".into(),
                start_paused: false,
            },
        )]);
        let mut preferences = RuntimePreferences::default();
        preferences
            .release
            .tracker_policies
            .iter_mut()
            .find(|policy| policy.tracker == "ops")
            .expect("OPS policy")
            .auto_token_limit = 3;
        let mut capacities = HashMap::from([("music".into(), Some(150))]);
        let mut fallback = item(2, 2, 10, 2);
        let mut cheaper = fallback.variants[0].clone();
        cheaper.torrent_id = 22;
        cheaper
            .eligibility
            .as_mut()
            .expect("eligibility")
            .token_cost = Some(1);
        fallback.variants.push(cheaper);
        let mut items = vec![
            item(1, 1, 60, 2),
            fallback,
            item(5, 5, 10, 1),
            item(3, 3, 100, 0),
            item(4, 1, 20, 0),
        ];

        apply_pack_constraints(&profiles, &mut items, &preferences, &mut capacities);

        assert_eq!(items[0].plan_state, PackItemPlanState::Executable);
        assert_eq!(
            items[1].plan.as_ref().expect("fallback plan").torrent_id,
            22
        );
        assert_eq!(items[1].plan.as_ref().expect("fallback plan").token_cost, 1);
        assert_eq!(items[2].plan_state, PackItemPlanState::TokenBudgetExceeded);
        assert_eq!(items[3].plan_state, PackItemPlanState::CapacityBlocked);
        assert_eq!(items[4].plan_state, PackItemPlanState::Duplicate);

        let mut fixed = item(6, 6, 10, 2);
        let mut lower_ranked = fixed.variants[0].clone();
        lower_ranked.torrent_id = 66;
        lower_ranked
            .eligibility
            .as_mut()
            .expect("eligibility")
            .token_cost = Some(1);
        fixed.variants.push(lower_ranked);
        fixed.replacement = Some(ReplacementTarget {
            tracker: "ops".into(),
            torrent_id: 6,
            state: ReplacementTargetState::Missing,
            format: Some("FLAC".into()),
            encoding: Some("Lossless".into()),
            media: Some("WEB".into()),
            size: Some(10),
            downloads: Vec::new(),
        });
        let mut fixed_items = vec![item(1, 10, 60, 2), fixed];
        let mut capacities = HashMap::from([("music".into(), Some(150))]);
        apply_pack_constraints(&profiles, &mut fixed_items, &preferences, &mut capacities);
        assert_eq!(
            fixed_items[1].plan_state,
            PackItemPlanState::TokenBudgetExceeded
        );
        assert!(fixed_items[1].plan.is_none());
    }
}
