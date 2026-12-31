mod dragon;
mod middleware;

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use abyss_core::{Platform, QUEUE_ARAM, now_ms};
use abyss_static::Names;
use abyss_store::{
    ChampionStatistic,
    CrawlStatistics,
    IdListCount,
    IdWinCount,
    MatchMeta,
    MatchParticipant,
    PairFilter,
    PlayerChampionStatistic,
    PlayerMatch,
    QueueCatalogEntry,
    RollupScope,
    RunePageCount,
    SegmentTotals,
    SkillOrderCount,
    SpellPairCount,
    Store,
    StoreError,
    StylePairCount,
};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use rift::RiotApi;
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;

pub use middleware::ApiConfig;

use crate::middleware::RateLimiter;

const BUILD_LIMIT: i64 = 15;
const TIER_GAMES_MIN: i64 = 20;
const MATCHUP_GAMES_MIN: i64 = 10;
const MATCHUP_LIMIT_DEFAULT: i64 = 200;
const MATCHUP_LIMIT_MAX: i64 = 500;
const PLAYER_LIMIT_DEFAULT: i64 = 20;
const PLAYER_LIMIT_MAX: i64 = 100;
const REFRESH_PRIORITY: i32 = -1;
const DEFAULT_REGION: &str = "NA1";
const BODY_BYTES_MAX: usize = 16 * 1024;
const FLOAT_INTEGER_MAX: u64 = 1 << f64::MANTISSA_DIGITS;
const FLOAT_WORD: f64 = 4_294_967_296.0;

const ABOUT_DISCLAIMER: &str = "abyss is not endorsed by Riot Games and does not reflect the \
    views or opinions of Riot Games or anyone officially involved in producing or managing Riot \
    Games properties. Riot Games and League of Legends are trademarks or registered trademarks \
    of Riot Games, Inc.";

#[derive(Clone)]
struct AppState {
    store: Store,
    names: Arc<Names>,
    riot: Option<Arc<RiotApi>>,
    config: Arc<ApiConfig>,
    rate_limiter: Arc<RateLimiter>,
    dragon_rate_limiter: Arc<RateLimiter>,
    riot_rate_limiter: Arc<RateLimiter>,
    requests: Arc<Semaphore>,
    dragon_fetches: Arc<Semaphore>,
    dragon_cache_bytes: Arc<AtomicU64>,
    http: reqwest::Client,
}

pub async fn serve(
    store: Store,
    names: Names,
    riot: Option<RiotApi>,
    addr: SocketAddr,
    config: ApiConfig,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), std::io::Error> {
    assert!(config.concurrent_requests_max >= 1, "at least one request must be admitted");

    let rate_limiter = Arc::new(RateLimiter::new(config.rate_limit_per_minute));
    let dragon_rate_limiter = Arc::new(RateLimiter::new(config.dragon_rate_limit_per_minute));
    let riot_rate_limiter = Arc::new(RateLimiter::new(config.riot_rate_limit_per_minute));
    let requests = Arc::new(Semaphore::new(config.concurrent_requests_max));
    let dragon_fetches = Arc::new(Semaphore::new(dragon::DRAGON_FETCHES_MAX));

    let cache_bytes = dragon::cache_bytes_scan(&config.dragon_dir);
    let dragon_cache_bytes = Arc::new(AtomicU64::new(cache_bytes));

    let http = reqwest::Client::builder()
        .user_agent(concat!(env!("CARGO_PKG_NAME"), "/", env!("CARGO_PKG_VERSION")))
        .timeout(std::time::Duration::from_secs(20))
        .build()
        .map_err(std::io::Error::other)?;

    let state = AppState {
        store,
        names: Arc::new(names),
        riot: riot.map(Arc::new),
        config: Arc::new(config),
        rate_limiter,
        dragon_rate_limiter,
        riot_rate_limiter,
        requests,
        dragon_fetches,
        dragon_cache_bytes,
        http,
    };

    let app = router(state);
    let listener = tokio::net::TcpListener::bind(addr).await?;

    tracing::info!(address = %addr, cache_bytes, "serving");

    axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
        .with_graceful_shutdown(shutdown)
        .await
}

fn router(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/about", get(about))
        .route("/patches", get(patches))
        .route("/queues", get(queues))
        .route("/statistics", get(service_statistics))
        .route("/champions", get(champions_list))
        .route("/tier", get(tier_list))
        .route("/champions/{champion_id}/build", get(champion_build))
        .route("/champions/{champion_id}/matchups", get(champion_matchups))
        .route("/champions/{champion_id}/synergies", get(champion_synergies))
        .route("/players/by-riot-id/{name}/{tag}", get(player_by_riot_id))
        .route("/players/by-riot-id/{name}/{tag}/refresh", post(player_refresh))
        .route("/players/{puuid}/champions", get(player_champions))
        .route("/players/{puuid}/matches", get(player_matches))
        .route("/matches/{match_id}", get(match_detail))
        .route("/dragon/ddragon/{*path}", get(dragon::ddragon))
        .route("/dragon/cdragon/{*path}", get(dragon::cdragon))
        .route("/dragon/csquare/{champion_id}", get(dragon::champion_square))
        .layer(axum::middleware::from_fn_with_state(state.clone(), middleware::guard))
        .layer(axum::extract::DefaultBodyLimit::max(BODY_BYTES_MAX))
        .with_state(state)
}

async fn health() -> &'static str {
    "ok"
}

#[derive(Debug, Serialize)]
struct About {
    name: &'static str,
    version: &'static str,
    disclaimer: &'static str,
}

async fn about() -> Json<About> {
    Json(About {
        name: env!("CARGO_PKG_NAME"),
        version: env!("CARGO_PKG_VERSION"),
        disclaimer: ABOUT_DISCLAIMER,
    })
}

async fn patches(state: State<AppState>) -> Result<Json<Vec<String>>, ApiError> {
    let patches = state.store.patches().await?;

    Ok(Json(patches))
}

async fn queues(state: State<AppState>) -> Result<Json<Vec<QueueCatalogEntry>>, ApiError> {
    let entries = state.store.queue_catalog().await?;

    Ok(Json(entries))
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct ChampionQuery {
    patch: String,
    queue: Option<i32>,
    role: String,
    tier: String,
    region: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct TierQuery {
    patch: String,
    queue: Option<i32>,
    role: String,
    tier: String,
    region: String,
    games_min: Option<i64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct BuildQuery {
    patch: String,
    queue: Option<i32>,
    role: String,
    tier: String,
}

const TEAM_POSITIONS: [&str; 5] = ["TOP", "JUNGLE", "MIDDLE", "BOTTOM", "UTILITY"];

// Riot solo-queue tiers, worst first; the "<tier>_plus" buckets take a
// suffix of this list.
const TIERS: [&str; 10] = [
    "IRON",
    "BRONZE",
    "SILVER",
    "GOLD",
    "PLATINUM",
    "EMERALD",
    "DIAMOND",
    "MASTER",
    "GRANDMASTER",
    "CHALLENGER",
];

fn parse_role(raw: &str) -> Result<String, ApiError> {
    let normalized = raw.trim().to_ascii_uppercase();

    if normalized.is_empty() {
        return Ok(normalized);
    }

    if !TEAM_POSITIONS.contains(&normalized.as_str()) {
        return Err(ApiError::BadRequest(format!(
            "invalid role {raw:?}; expected one of TOP, JUNGLE, MIDDLE, BOTTOM, UTILITY"
        )));
    }

    Ok(normalized)
}

// An empty result means no tier filter. Accepted values: a tier name, a
// cumulative bucket such as "emerald_plus", or "unranked" for rows whose
// player had no solo rank at crawl time.
fn parse_tier(raw: &str) -> Result<Vec<String>, ApiError> {
    let normalized = raw.trim().to_ascii_uppercase();
    let is_unfiltered = normalized.is_empty() || normalized == "ALL";

    if is_unfiltered {
        return Ok(Vec::new());
    }

    if normalized == "UNRANKED" {
        return Ok(vec![String::new()]);
    }

    if TIERS.contains(&normalized.as_str()) {
        return Ok(vec![normalized]);
    }

    let floor_index = normalized
        .strip_suffix("_PLUS")
        .and_then(|floor| TIERS.iter().position(|&tier| tier == floor));

    if let Some(index) = floor_index {
        let bucket = TIERS[index..].iter().map(|&tier| tier.to_string()).collect();

        return Ok(bucket);
    }

    Err(ApiError::BadRequest(format!(
        "invalid tier {raw:?}; expected a tier, a <tier>_plus bucket, unranked, or all"
    )))
}

// An empty result means every region.
fn parse_region(raw: &str) -> Result<String, ApiError> {
    let trimmed = raw.trim();
    let is_unfiltered = trimmed.is_empty() || trimmed.eq_ignore_ascii_case("all");

    if is_unfiltered {
        return Ok(String::new());
    }

    let platform =
        Platform::parse(trimmed).map_err(|error| ApiError::BadRequest(error.to_string()))?;

    Ok(platform.as_str().to_string())
}

#[derive(Debug, Deserialize)]
struct LimitQuery {
    limit: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct RiotIdQuery {
    region: Option<String>,
    limit: Option<i64>,
}

#[derive(Debug, Serialize)]
struct ChampionRow {
    champion_id: i32,
    champion_name: String,
    team_position: String,
    games: i64,
    wins: i64,
    win_rate: f64,
    kda: f64,
    pick_rate: f64,
    kills_average: f64,
    deaths_average: f64,
    assists_average: f64,
    damage_average: f64,
    gold_average: f64,
}

async fn champions_list(
    state: State<AppState>,
    query: Query<ChampionQuery>,
) -> Result<Json<Vec<ChampionRow>>, ApiError> {
    let queue = query.queue.unwrap_or(i32::from(QUEUE_ARAM));
    let role = parse_role(&query.role)?;
    let tiers = parse_tier(&query.tier)?;
    let region = parse_region(&query.region)?;
    let patch = resolve_patch(&state.store, &query.patch).await?;

    if patch.is_empty() {
        return Ok(Json(Vec::new()));
    }

    let scope = RollupScope { patch: &patch, queue_id: queue };

    let (champions, totals) = tokio::join!(
        state.store.champion_statistics(scope, &region, &tiers, &role),
        state.store.segment_totals(scope, &region, &tiers),
    );

    let champions = champions?;
    let matches_total = matches_equivalent(&totals?, !tiers.is_empty());

    let rows = champions.iter().map(|entry| to_row(entry, matches_total)).collect();

    Ok(Json(rows))
}

async fn tier_list(
    state: State<AppState>,
    query: Query<TierQuery>,
) -> Result<Json<Vec<ChampionRow>>, ApiError> {
    let queue = query.queue.unwrap_or(i32::from(QUEUE_ARAM));
    let role = parse_role(&query.role)?;
    let tiers = parse_tier(&query.tier)?;
    let region = parse_region(&query.region)?;
    let games_min = query.games_min.unwrap_or(TIER_GAMES_MIN).max(1);

    debug_assert!(games_min >= 1, "games_min clamped below one");

    let patch = resolve_patch(&state.store, &query.patch).await?;

    if patch.is_empty() {
        return Ok(Json(Vec::new()));
    }

    let scope = RollupScope { patch: &patch, queue_id: queue };

    let (champions, totals) = tokio::join!(
        state.store.champion_statistics_ranked(scope, &region, &tiers, &role, games_min),
        state.store.segment_totals(scope, &region, &tiers),
    );

    let champions = champions?;
    let matches_total = matches_equivalent(&totals?, !tiers.is_empty());

    let rows = champions.iter().map(|entry| to_row(entry, matches_total)).collect();

    Ok(Json(rows))
}

// The pick-rate denominator. Without a tier filter the match count is exact.
// A tier cut has no direct match count (one match seats many tiers), so the
// denominator derives from participant slots: segment participants divided by
// the queue's seats per match, which the unfiltered totals establish exactly.
fn matches_equivalent(totals: &SegmentTotals, tier_filtered: bool) -> f64 {
    debug_assert!(totals.matches >= 0, "match count must not be negative");
    debug_assert!(
        totals.participants_segment <= totals.participants,
        "segment cannot exceed the whole"
    );

    if !tier_filtered {
        return to_float(totals.matches);
    }

    let is_empty = totals.matches == 0 || totals.participants == 0;

    if is_empty {
        return 0.0;
    }

    let seats_per_match = to_float(totals.participants) / to_float(totals.matches);
    let matches_segment = to_float(totals.participants_segment) / seats_per_match;

    debug_assert!(matches_segment >= 0.0, "match equivalent must not be negative");

    matches_segment
}

#[derive(Debug, Serialize)]
struct BuildEntry {
    id: i32,
    name: Option<String>,
    games: i64,
    wins: i64,
    win_rate: f64,
}

#[derive(Debug, Serialize)]
struct BuildItem {
    id: i32,
    name: Option<String>,
}

#[derive(Debug, Serialize)]
struct ItemSetEntry {
    items: Vec<BuildItem>,
    games: i64,
    wins: i64,
    win_rate: f64,
}

#[derive(Debug, Serialize)]
struct SpellPairEntry {
    spell_a: i32,
    spell_a_name: Option<String>,
    spell_b: i32,
    spell_b_name: Option<String>,
    games: i64,
    wins: i64,
    win_rate: f64,
}

#[derive(Debug, Serialize)]
struct RuneStyleEntry {
    primary_style: i32,
    primary_name: Option<String>,
    sub_style: i32,
    sub_name: Option<String>,
    games: i64,
    wins: i64,
    win_rate: f64,
}

#[derive(Debug, Serialize)]
struct SkillOrderEntry {
    skill_max_order: String,
    games: i64,
    wins: i64,
    win_rate: f64,
}

#[derive(Debug, Serialize)]
struct SkillSequenceEntry {
    sequence: String,
    games: i64,
    wins: i64,
    win_rate: f64,
}

#[derive(Debug, Serialize)]
struct RunePageEntry {
    primary_style: i32,
    sub_style: i32,
    primary: Vec<BuildItem>,
    sub: Vec<BuildItem>,
    shards: Vec<BuildItem>,
    games: i64,
    wins: i64,
    win_rate: f64,
}

#[derive(Debug, Default, Serialize)]
struct ChampionBuild {
    champion_id: i32,
    champion_name: Option<String>,
    patch: String,
    queue_id: i32,
    starting_items: Vec<ItemSetEntry>,
    core_builds: Vec<ItemSetEntry>,
    boots: Vec<BuildEntry>,
    items: Vec<BuildEntry>,
    keystones: Vec<BuildEntry>,
    summoner_spells: Vec<SpellPairEntry>,
    rune_styles: Vec<RuneStyleEntry>,
    rune_pages: Vec<RunePageEntry>,
    skill_orders: Vec<SkillOrderEntry>,
    skill_sequences: Vec<SkillSequenceEntry>,
}

async fn champion_build(
    state: State<AppState>,
    champion_id: Path<i32>,
    query: Query<BuildQuery>,
) -> Result<Json<ChampionBuild>, ApiError> {
    let Path(champion_id) = champion_id;

    if champion_id <= 0 {
        return Err(ApiError::BadRequest("champion id must be positive".to_string()));
    }

    let queue = query.queue.unwrap_or(i32::from(QUEUE_ARAM));
    let role = parse_role(&query.role)?;
    let tiers = parse_tier(&query.tier)?;
    let names = &state.names;
    let champion_name = names.champions().get(&champion_id).cloned();
    let patch = resolve_patch(&state.store, &query.patch).await?;

    if patch.is_empty() {
        let build = ChampionBuild {
            champion_id,
            champion_name,
            queue_id: queue,
            ..ChampionBuild::default()
        };

        return Ok(Json(build));
    }

    let scope = RollupScope { patch: &patch, queue_id: queue };

    // Sequential on purpose: a 10-way join per request starves the 16-connection
    // pool under concurrent load; each read is an indexed rollup lookup.
    let db = &state.store;

    let items = db.champion_items(scope, champion_id, &tiers, &role, BUILD_LIMIT).await?;
    let keystones = db.champion_keystones(scope, champion_id, &tiers, &role, BUILD_LIMIT).await?;
    let spells = db.champion_spell_pairs(scope, champion_id, &tiers, &role, BUILD_LIMIT).await?;
    let runes = db.champion_rune_styles(scope, champion_id, &tiers, &role, BUILD_LIMIT).await?;
    let pages = db.champion_rune_pages(scope, champion_id, &tiers, &role, BUILD_LIMIT).await?;
    let skills = db.champion_skill_orders(scope, champion_id, &tiers, &role, BUILD_LIMIT).await?;
    let sequences =
        db.champion_skill_sequences(scope, champion_id, &tiers, &role, BUILD_LIMIT).await?;
    let starts = db.champion_item_starts(scope, champion_id, &tiers, &role, BUILD_LIMIT).await?;
    let cores = db.champion_item_cores(scope, champion_id, &tiers, &role, BUILD_LIMIT).await?;
    let boots = db.champion_boots(scope, champion_id, &tiers, &role, BUILD_LIMIT).await?;

    let build = ChampionBuild {
        champion_id,
        champion_name,
        patch,
        queue_id: queue,
        starting_items: map_item_sets(&starts, names.items()),
        core_builds: map_item_sets(&cores, names.items()),
        boots: map_builds(&boots, names.items()),
        items: map_builds(&items, names.items()),
        keystones: map_builds(&keystones, names.runes()),
        summoner_spells: map_spells(&spells, names.spells()),
        rune_styles: map_runes(&runes, names.runes()),
        rune_pages: map_rune_pages(&pages, names.runes()),
        skill_orders: map_skills(&skills),
        skill_sequences: map_skill_sequences(&sequences),
    };

    Ok(Json(build))
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct PairQuery {
    patch: String,
    queue: Option<i32>,
    role: String,
    tier: String,
    games_min: Option<i64>,
    limit: Option<i64>,
}

#[derive(Debug, Serialize)]
struct PairRow {
    champion_id: i32,
    champion_name: Option<String>,
    games: i64,
    wins: i64,
    win_rate: f64,
}

async fn champion_matchups(
    state: State<AppState>,
    champion_id: Path<i32>,
    query: Query<PairQuery>,
) -> Result<Json<Vec<PairRow>>, ApiError> {
    let Path(champion_id) = champion_id;

    if champion_id <= 0 {
        return Err(ApiError::BadRequest("champion id must be positive".to_string()));
    }

    let queue = query.queue.unwrap_or(i32::from(QUEUE_ARAM));
    let role = parse_role(&query.role)?;
    let tiers = parse_tier(&query.tier)?;
    let games_min = query.games_min.unwrap_or(MATCHUP_GAMES_MIN).max(1);
    let limit = query.limit.unwrap_or(MATCHUP_LIMIT_DEFAULT).clamp(1, MATCHUP_LIMIT_MAX);
    let patch = resolve_patch(&state.store, &query.patch).await?;

    if patch.is_empty() {
        return Ok(Json(Vec::new()));
    }

    let scope = RollupScope { patch: &patch, queue_id: queue };
    let filter = PairFilter { tiers: &tiers, team_position: &role, games_min, limit };

    let rows = state.store.champion_matchups(scope, champion_id, filter).await?;

    Ok(Json(map_pairs(&rows, state.names.champions())))
}

async fn champion_synergies(
    state: State<AppState>,
    champion_id: Path<i32>,
    query: Query<PairQuery>,
) -> Result<Json<Vec<PairRow>>, ApiError> {
    let Path(champion_id) = champion_id;

    if champion_id <= 0 {
        return Err(ApiError::BadRequest("champion id must be positive".to_string()));
    }

    let queue = query.queue.unwrap_or(i32::from(QUEUE_ARAM));
    let role = parse_role(&query.role)?;
    let tiers = parse_tier(&query.tier)?;
    let games_min = query.games_min.unwrap_or(MATCHUP_GAMES_MIN).max(1);
    let limit = query.limit.unwrap_or(MATCHUP_LIMIT_DEFAULT).clamp(1, MATCHUP_LIMIT_MAX);
    let patch = resolve_patch(&state.store, &query.patch).await?;

    if patch.is_empty() {
        return Ok(Json(Vec::new()));
    }

    let scope = RollupScope { patch: &patch, queue_id: queue };
    let filter = PairFilter { tiers: &tiers, team_position: &role, games_min, limit };

    let rows = state.store.champion_synergies(scope, champion_id, filter).await?;

    Ok(Json(map_pairs(&rows, state.names.champions())))
}

fn map_pairs(rows: &[IdWinCount], names: &HashMap<i32, String>) -> Vec<PairRow> {
    rows.iter()
        .map(|row| PairRow {
            champion_id: row.id,
            champion_name: names.get(&row.id).cloned(),
            games: row.games,
            wins: row.wins,
            win_rate: win_rate(row.wins, row.games),
        })
        .collect()
}

#[derive(Debug, Serialize)]
struct RefreshResponse {
    puuid: String,
    queued: bool,
}

async fn player_refresh(
    state: State<AppState>,
    identity: Path<(String, String)>,
    query: Query<RiotIdQuery>,
) -> Result<Json<RefreshResponse>, ApiError> {
    let Path((name, tag)) = identity;

    if name.is_empty() {
        return Err(ApiError::BadRequest("riot id name must not be empty".to_string()));
    }

    if tag.is_empty() {
        return Err(ApiError::BadRequest("riot id tag must not be empty".to_string()));
    }

    let Some(riot) = state.riot.as_deref() else {
        return Err(ApiError::BadRequest(
            "player refresh unavailable; serve started without an api key".to_string(),
        ));
    };

    let region = query.region.as_deref().unwrap_or(DEFAULT_REGION);
    let platform =
        Platform::parse(region).map_err(|error| ApiError::BadRequest(error.to_string()))?;

    let route = platform.regional_group().regional_route();
    let account = riot.account_v1_get_by_riot_id(route, &name, &tag).await?;

    let Some(account) = account else {
        return Err(ApiError::BadRequest("riot id not found".to_string()));
    };

    let queued = state
        .store
        .requeue_account(&account.puuid, platform.as_str(), REFRESH_PRIORITY, now_ms())
        .await?;

    let response = RefreshResponse { puuid: account.puuid, queued };

    Ok(Json(response))
}

#[derive(Debug, Serialize)]
struct ServiceStatistics {
    counts: CrawlStatistics,
    patches: Vec<String>,
}

async fn service_statistics(state: State<AppState>) -> Result<Json<ServiceStatistics>, ApiError> {
    let (counts, patches) = tokio::join!(state.store.counts_estimated(), state.store.patches());

    let body = ServiceStatistics { counts: counts?, patches: patches? };

    Ok(Json(body))
}

#[derive(Debug, Serialize)]
struct PlayerChampionRow {
    champion_id: i32,
    champion_name: String,
    games: i64,
    wins: i64,
    win_rate: f64,
    kda: f64,
}

#[derive(Debug, Serialize)]
struct PlayerProfile {
    puuid: String,
    champions: Vec<PlayerChampionRow>,
    matches: Vec<PlayerMatch>,
}

async fn player_champions(
    state: State<AppState>,
    puuid: Path<String>,
    query: Query<LimitQuery>,
) -> Result<Json<Vec<PlayerChampionRow>>, ApiError> {
    let limit = query.limit.unwrap_or(PLAYER_LIMIT_DEFAULT).clamp(1, PLAYER_LIMIT_MAX);
    let champions = state.store.player_champion_statistics(&puuid, limit).await?;

    let rows = champions.iter().map(player_row).collect();

    Ok(Json(rows))
}

async fn player_matches(
    state: State<AppState>,
    puuid: Path<String>,
    query: Query<LimitQuery>,
) -> Result<Json<Vec<PlayerMatch>>, ApiError> {
    let limit = query.limit.unwrap_or(PLAYER_LIMIT_DEFAULT).clamp(1, PLAYER_LIMIT_MAX);
    let matches = state.store.player_matches(&puuid, limit).await?;

    Ok(Json(matches))
}

#[derive(Debug, Serialize)]
struct MatchDetail {
    #[serde(flatten)]
    meta: MatchMeta,
    participants: Vec<MatchParticipant>,
}

async fn match_detail(
    state: State<AppState>,
    match_id: Path<String>,
) -> Result<Json<MatchDetail>, ApiError> {
    if match_id.is_empty() {
        return Err(ApiError::BadRequest("match id must not be empty".to_string()));
    }

    let meta = state.store.match_meta(&match_id).await?;
    let participants = state.store.match_participants(&match_id).await?;

    Ok(Json(MatchDetail { meta, participants }))
}

async fn player_by_riot_id(
    state: State<AppState>,
    identity: Path<(String, String)>,
    query: Query<RiotIdQuery>,
) -> Result<Json<PlayerProfile>, ApiError> {
    let Path((name, tag)) = identity;

    if name.is_empty() {
        return Err(ApiError::BadRequest("riot id name must not be empty".to_string()));
    }

    if tag.is_empty() {
        return Err(ApiError::BadRequest("riot id tag must not be empty".to_string()));
    }

    let Some(riot) = state.riot.as_deref() else {
        return Err(ApiError::BadRequest(
            "riot id lookup unavailable; serve started without an api key".to_string(),
        ));
    };

    let region = query.region.as_deref().unwrap_or(DEFAULT_REGION);
    let platform =
        Platform::parse(region).map_err(|error| ApiError::BadRequest(error.to_string()))?;

    let route = platform.regional_group().regional_route();
    let account = riot.account_v1_get_by_riot_id(route, &name, &tag).await?;

    let Some(account) = account else {
        return Err(ApiError::BadRequest("riot id not found".to_string()));
    };

    let limit = query.limit.unwrap_or(PLAYER_LIMIT_DEFAULT).clamp(1, PLAYER_LIMIT_MAX);
    let champions = state.store.player_champion_statistics(&account.puuid, limit).await?;
    let matches = state.store.player_matches(&account.puuid, limit).await?;

    let profile = PlayerProfile {
        puuid: account.puuid,
        champions: champions.iter().map(player_row).collect(),
        matches,
    };

    Ok(Json(profile))
}

fn map_builds(rows: &[IdWinCount], names: &HashMap<i32, String>) -> Vec<BuildEntry> {
    rows.iter()
        .map(|row| BuildEntry {
            id: row.id,
            name: names.get(&row.id).cloned(),
            games: row.games,
            wins: row.wins,
            win_rate: win_rate(row.wins, row.games),
        })
        .collect()
}

fn map_item_sets(rows: &[IdListCount], names: &HashMap<i32, String>) -> Vec<ItemSetEntry> {
    rows.iter()
        .map(|row| ItemSetEntry {
            items: build_items(&row.ids, names),
            games: row.games,
            wins: row.wins,
            win_rate: win_rate(row.wins, row.games),
        })
        .collect()
}

fn build_items(ids: &[i32], names: &HashMap<i32, String>) -> Vec<BuildItem> {
    ids.iter().map(|&id| BuildItem { id, name: names.get(&id).cloned() }).collect()
}

fn map_rune_pages(rows: &[RunePageCount], names: &HashMap<i32, String>) -> Vec<RunePageEntry> {
    rows.iter()
        .map(|row| RunePageEntry {
            primary_style: row.perk_primary_style,
            sub_style: row.perk_sub_style,
            primary: build_items(&row.perk_primary_ids, names),
            sub: build_items(&row.perk_sub_ids, names),
            shards: build_items(&row.perk_shard_ids, names),
            games: row.games,
            wins: row.wins,
            win_rate: win_rate(row.wins, row.games),
        })
        .collect()
}

fn map_skills(rows: &[SkillOrderCount]) -> Vec<SkillOrderEntry> {
    rows.iter()
        .map(|row| SkillOrderEntry {
            skill_max_order: row.skill_max_order.clone(),
            games: row.games,
            wins: row.wins,
            win_rate: win_rate(row.wins, row.games),
        })
        .collect()
}

fn map_skill_sequences(rows: &[IdListCount]) -> Vec<SkillSequenceEntry> {
    rows.iter()
        .map(|row| SkillSequenceEntry {
            sequence: slots_to_letters(&row.ids),
            games: row.games,
            wins: row.wins,
            win_rate: win_rate(row.wins, row.games),
        })
        .collect()
}

fn slots_to_letters(slots: &[i32]) -> String {
    slots
        .iter()
        .map(|slot| match slot {
            1 => "Q",
            2 => "W",
            3 => "E",
            4 => "R",
            _ => "?",
        })
        .collect::<Vec<_>>()
        .join(",")
}

fn map_spells(rows: &[SpellPairCount], names: &HashMap<i32, String>) -> Vec<SpellPairEntry> {
    rows.iter()
        .map(|row| SpellPairEntry {
            spell_a: row.spell_a,
            spell_a_name: names.get(&row.spell_a).cloned(),
            spell_b: row.spell_b,
            spell_b_name: names.get(&row.spell_b).cloned(),
            games: row.games,
            wins: row.wins,
            win_rate: win_rate(row.wins, row.games),
        })
        .collect()
}

fn map_runes(rows: &[StylePairCount], names: &HashMap<i32, String>) -> Vec<RuneStyleEntry> {
    rows.iter()
        .map(|row| RuneStyleEntry {
            primary_style: row.primary_style,
            primary_name: names.get(&row.primary_style).cloned(),
            sub_style: row.sub_style,
            sub_name: names.get(&row.sub_style).cloned(),
            games: row.games,
            wins: row.wins,
            win_rate: win_rate(row.wins, row.games),
        })
        .collect()
}

fn player_row(stat: &PlayerChampionStatistic) -> PlayerChampionRow {
    debug_assert!(stat.games >= 0, "game count must not be negative");
    debug_assert!(stat.wins <= stat.games, "wins cannot exceed games");

    let deaths = to_float(stat.deaths_sum.max(1));

    PlayerChampionRow {
        champion_id: stat.champion_id,
        champion_name: stat.champion_name.clone(),
        games: stat.games,
        wins: stat.wins,
        win_rate: win_rate(stat.wins, stat.games),
        kda: to_float(stat.kills_sum + stat.assists_sum) / deaths,
    }
}

fn win_rate(wins: i64, games: i64) -> f64 {
    debug_assert!(wins >= 0, "win count must not be negative");
    debug_assert!(games >= 0, "game count must not be negative");
    debug_assert!(wins <= games, "wins cannot exceed games");

    to_float(wins) / to_float(games.max(1))
}

async fn resolve_patch(store: &Store, requested: &str) -> Result<String, StoreError> {
    if !requested.trim().is_empty() {
        return Ok(requested.to_string());
    }

    let patches = store.patches().await?;

    Ok(patches.into_iter().next().unwrap_or_default())
}

fn to_float(value: i64) -> f64 {
    debug_assert!(value.unsigned_abs() <= FLOAT_INTEGER_MAX, "value must be exact as a float");

    let bytes = value.to_be_bytes();
    let high = i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    let low = u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
    let converted = f64::from(high) * FLOAT_WORD + f64::from(low);

    debug_assert!((converted < 0.0) == (value < 0), "conversion must keep the sign");

    converted
}

fn to_row(stat: &ChampionStatistic, matches_total: f64) -> ChampionRow {
    debug_assert!(stat.games >= 0, "game count must not be negative");
    debug_assert!(stat.wins <= stat.games, "wins cannot exceed games");
    debug_assert!(matches_total >= 0.0, "match total must not be negative");

    let games = to_float(stat.games.max(1));
    let deaths = to_float(stat.deaths_sum.max(1));

    let pick_rate = if matches_total > 0.0 { to_float(stat.games) / matches_total } else { 0.0 };

    ChampionRow {
        champion_id: stat.champion_id,
        champion_name: stat.champion_name.clone(),
        team_position: stat.team_position.clone(),
        games: stat.games,
        wins: stat.wins,
        win_rate: to_float(stat.wins) / games,
        kda: to_float(stat.kills_sum + stat.assists_sum) / deaths,
        pick_rate,
        kills_average: to_float(stat.kills_sum) / games,
        deaths_average: to_float(stat.deaths_sum) / games,
        assists_average: to_float(stat.assists_sum) / games,
        damage_average: to_float(stat.damage_sum) / games,
        gold_average: to_float(stat.gold_sum) / games,
    }
}

enum ApiError {
    Store(StoreError),
    Riot(rift::Error),
    BadRequest(String),
    NotFound(String),
}

impl From<StoreError> for ApiError {
    fn from(error: StoreError) -> ApiError {
        match error {
            StoreError::MatchNotFound(_) => ApiError::NotFound("match not stored".to_string()),
            error => ApiError::Store(error),
        }
    }
}

impl From<rift::Error> for ApiError {
    fn from(error: rift::Error) -> ApiError {
        ApiError::Riot(error)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        // Internal error detail stays in the server log; clients get a generic
        // message so database and upstream internals never leak.
        let (status, message) = match self {
            ApiError::Store(error) => {
                tracing::error!(error = %error, "store request failed");

                (StatusCode::INTERNAL_SERVER_ERROR, "internal error".to_string())
            }
            ApiError::Riot(error) => {
                tracing::error!(error = %error, "riot request failed");

                (StatusCode::BAD_GATEWAY, "upstream unavailable".to_string())
            }
            ApiError::BadRequest(message) => (StatusCode::BAD_REQUEST, message),
            ApiError::NotFound(message) => (StatusCode::NOT_FOUND, message),
        };

        (status, message).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::{FLOAT_INTEGER_MAX, to_float};

    #[test]
    fn to_float_equals_the_parsed_decimal() {
        let limit = i64::try_from(FLOAT_INTEGER_MAX).expect("limit fits i64");
        let word = 1_i64 << u32::BITS;

        let values = [
            0,
            1,
            -1,
            420,
            word - 1,
            word,
            word + 1,
            -word - 1,
            1 - word,
            limit - 1,
            limit,
            -limit,
        ];

        for value in values {
            let parsed: f64 = value.to_string().parse().expect("decimal parses");

            assert_eq!(to_float(value).to_bits(), parsed.to_bits(), "value {value}");
        }
    }
}
