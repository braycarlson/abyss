use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use sqlx::query_builder::Separated;

use crate::error::StoreError;
use crate::models::{
    AccountClaim,
    ChampionStatistic,
    CrawlStatistics,
    IdListCount,
    IdWinCount,
    MatchMeta,
    MatchParticipant,
    MatchPending,
    MatchRecord,
    ParticipantRecord,
    ParticipantTimelineRecord,
    PlayerChampionStatistic,
    PlayerMatch,
    QueueCatalogEntry,
    RunePageCount,
    SegmentTotals,
    SkillOrderCount,
    SpellPairCount,
    StylePairCount,
};
use crate::rollup::{self, RollupPass};

pub use crate::rollup::AGGREGATE_LAG_MS;

const CONNECTIONS_MAX: u32 = 16;
pub const PARTICIPANTS_PER_MATCH_MAX: usize = 16;

const BATCH_CHUNK_MAX: usize = 500;

pub const BATCH_TOTAL_MAX: usize = 100_000;

const PATCH_COMPONENT_DIGITS_MAX: usize = 4;

const PARTITIONED_TABLES: [&str; 3] = ["match_record", "participant", "participant_timeline"];

pub(crate) type Transaction = sqlx::Transaction<'static, sqlx::Postgres>;

// Matchup and synergy reads take four mixable filter values; the struct keeps
// the call sites honest about which is which.
#[derive(Clone, Copy, Debug)]
pub struct PairFilter<'a> {
    pub tiers: &'a [String],
    pub team_position: &'a str,
    pub games_min: i64,
    pub limit: i64,
}

#[derive(Clone, Copy, Debug)]
pub struct RollupScope<'a> {
    pub patch: &'a str,
    pub queue_id: i32,
}

#[derive(Clone)]
pub struct Store {
    pool: PgPool,
    partitions: Arc<Mutex<HashSet<String>>>,
}

impl Store {
    pub async fn connect(url: &str) -> Result<Store, StoreError> {
        assert!(!url.is_empty(), "database url must not be empty");

        let pool = PgPoolOptions::new().max_connections(CONNECTIONS_MAX).connect(url).await?;

        Ok(Store { pool, partitions: Arc::new(Mutex::new(HashSet::new())) })
    }

    pub async fn connect_and_migrate(url: &str) -> Result<Store, StoreError> {
        let store = Store::connect(url).await?;

        sqlx::migrate!("../../migrations").run(&store.pool).await?;

        Ok(store)
    }

    pub async fn reset_claimed(&self) -> Result<u64, StoreError> {
        let result = sqlx::query("UPDATE account SET status = 'pending' WHERE status = 'claimed'")
            .execute(&self.pool)
            .await?;

        Ok(result.rows_affected())
    }

    pub async fn reset_claimed_stale(&self, cutoff: i64) -> Result<u64, StoreError> {
        assert!(cutoff > 0, "cutoff must be positive");

        // crawled_at is stamped at claim time, so a claimed row older than the
        // cutoff belongs to a dead worker and goes back to the frontier.
        let result = sqlx::query(
            "UPDATE account SET status = 'pending' \
             WHERE status = 'claimed' AND crawled_at < $1",
        )
        .bind(cutoff)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected())
    }

    pub async fn enqueue_account(
        &self,
        puuid: &str,
        platform: &str,
        priority: i32,
        now: i64,
    ) -> Result<bool, StoreError> {
        assert!(!puuid.is_empty(), "puuid must not be empty");
        assert!(!platform.is_empty(), "platform must not be empty");
        assert!(priority >= 0, "priority must not be negative");
        assert!(now > 0, "now must be positive");

        let result = sqlx::query(
            "INSERT INTO account (puuid, platform, priority, status, discovered_at) \
             VALUES ($1, $2, $3, 'pending', $4) \
             ON CONFLICT DO NOTHING",
        )
        .bind(puuid)
        .bind(platform)
        .bind(priority)
        .bind(now)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected() == 1)
    }

    pub async fn enqueue_puuids(
        &self,
        puuids: &[String],
        platform: &str,
        priority: i32,
        tier: &str,
        now: i64,
    ) -> Result<u64, StoreError> {
        assert!(puuids.len() <= BATCH_TOTAL_MAX, "too many puuids in one enqueue");
        assert!(!platform.is_empty(), "platform must not be empty");
        assert!(priority >= 0, "priority must not be negative");
        assert!(now > 0, "now must be positive");

        let mut inserted: u64 = 0;

        for chunk in puuids.chunks(BATCH_CHUNK_MAX) {
            let result = sqlx::query(
                "INSERT INTO account (puuid, platform, priority, status, discovered_at, tier) \
                 SELECT puuid, $2, $3, 'pending', $4, $5 FROM unnest($1::text[]) AS t(puuid) \
                 ON CONFLICT DO NOTHING",
            )
            .bind(chunk)
            .bind(platform)
            .bind(priority)
            .bind(now)
            .bind(tier)
            .execute(&self.pool)
            .await?;

            inserted += result.rows_affected();
        }

        assert!(inserted <= puuids.len() as u64, "inserted accounts exceed the puuids");

        Ok(inserted)
    }

    pub async fn claim_accounts(
        &self,
        platforms: &[String],
        limit: i64,
        now: i64,
    ) -> Result<Vec<AccountClaim>, StoreError> {
        assert!(!platforms.is_empty(), "platforms must not be empty");
        assert!(limit > 0, "limit must be positive");
        assert!(now > 0, "now must be positive");

        let claims = sqlx::query_as::<_, AccountClaim>(
            "WITH claimed AS ( \
                 SELECT puuid FROM account \
                 WHERE status = 'pending' AND platform = ANY($1) \
                 ORDER BY priority ASC, discovered_at ASC \
                 LIMIT $2 \
                 FOR UPDATE SKIP LOCKED \
             ) \
             UPDATE account \
             SET status = 'claimed', crawled_at = $3 \
             FROM claimed \
             WHERE account.puuid = claimed.puuid \
             RETURNING account.puuid, account.platform, account.tier, account.tier_fetched_at",
        )
        .bind(platforms)
        .bind(limit)
        .bind(now)
        .fetch_all(&self.pool)
        .await?;

        Ok(claims)
    }

    pub async fn set_account_tier(
        &self,
        puuid: &str,
        tier: &str,
        now: i64,
    ) -> Result<(), StoreError> {
        assert!(!puuid.is_empty(), "puuid must not be empty");
        assert!(now > 0, "now must be positive");

        sqlx::query("UPDATE account SET tier = $2, tier_fetched_at = $3 WHERE puuid = $1")
            .bind(puuid)
            .bind(tier)
            .bind(now)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    pub async fn mark_account_done(&self, puuid: &str, now: i64) -> Result<(), StoreError> {
        assert!(!puuid.is_empty(), "puuid must not be empty");
        assert!(now > 0, "now must be positive");

        sqlx::query("UPDATE account SET status = 'done', crawled_at = $1 WHERE puuid = $2")
            .bind(now)
            .bind(puuid)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    pub async fn mark_matches_seen(
        &self,
        match_ids: &[String],
        platform: &str,
        now: i64,
    ) -> Result<Vec<String>, StoreError> {
        assert!(match_ids.len() <= BATCH_TOTAL_MAX, "too many match ids in one batch");
        assert!(!platform.is_empty(), "platform must not be empty");
        assert!(now > 0, "now must be positive");

        let mut ids_new: Vec<String> = Vec::with_capacity(match_ids.len());

        for chunk in match_ids.chunks(BATCH_CHUNK_MAX) {
            let inserted = sqlx::query_scalar::<_, String>(
                "INSERT INTO match_seen (match_id, platform, status, discovered_at) \
                 SELECT match_id, $2, 'pending', $3 FROM unnest($1::text[]) AS t(match_id) \
                 ON CONFLICT DO NOTHING \
                 RETURNING match_id",
            )
            .bind(chunk)
            .bind(platform)
            .bind(now)
            .fetch_all(&self.pool)
            .await?;

            ids_new.extend(inserted);
        }

        Ok(ids_new)
    }

    pub async fn mark_match_skipped(&self, match_id: &str) -> Result<(), StoreError> {
        assert!(!match_id.is_empty(), "match id must not be empty");

        sqlx::query("UPDATE match_seen SET status = 'skipped' WHERE match_id = $1")
            .bind(match_id)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    pub async fn mark_match_retry(
        &self,
        match_id: &str,
        attempts_max: i32,
    ) -> Result<bool, StoreError> {
        assert!(!match_id.is_empty(), "match id must not be empty");
        assert!(attempts_max > 0, "attempts max must be positive");

        // The row stays 'pending' so the recovery sweep retries it; the CASE
        // flips it to 'skipped' once the attempt bound trips.
        let skipped = sqlx::query_scalar::<_, bool>(
            "UPDATE match_seen \
             SET attempts = attempts + 1, \
                 status = CASE WHEN attempts + 1 >= $2 THEN 'skipped' ELSE 'pending' END \
             WHERE match_id = $1 \
             RETURNING status = 'skipped'",
        )
        .bind(match_id)
        .bind(attempts_max)
        .fetch_optional(&self.pool)
        .await?;

        Ok(skipped.unwrap_or(false))
    }

    // A LIST partition must exist before the first row of a patch arrives;
    // there is no DEFAULT partition, so a missed call fails the insert loudly
    // instead of hiding rows where pruning cannot see them. The in-memory set
    // makes the steady-state cost a single hash probe.
    pub async fn ensure_patch_partitions(&self, patch: &str) -> Result<(), StoreError> {
        let suffix = patch_partition_suffix(patch);

        {
            let ensured = self.partitions.lock().expect("partition cache poisoned");

            if ensured.contains(patch) {
                return Ok(());
            }
        }

        let mut transaction = self.pool.begin().await?;

        // Concurrent workers meeting a brand-new patch serialize here;
        // CREATE TABLE IF NOT EXISTS alone can still race inside catalogs.
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
            .bind(patch)
            .execute(&mut *transaction)
            .await?;

        for table in PARTITIONED_TABLES {
            let sql = format!(
                "CREATE TABLE IF NOT EXISTS {table}_p{suffix} \
                 PARTITION OF {table} FOR VALUES IN ('{patch}')"
            );

            sqlx::query(sqlx::AssertSqlSafe(sql)).execute(&mut *transaction).await?;
        }

        transaction.commit().await?;

        let mut ensured = self.partitions.lock().expect("partition cache poisoned");
        ensured.insert(patch.to_string());

        Ok(())
    }

    // Stores the match, its participants, and the frontier entries for every
    // participant in one transaction. Folding the frontier upsert in is what
    // lets participant rows resolve their surrogate account id and the tier
    // known at crawl time with a single join.
    pub async fn store_match(
        &self,
        record: &MatchRecord,
        participants: &[ParticipantRecord],
        priority: i32,
    ) -> Result<(), StoreError> {
        assert!(!record.match_id.is_empty(), "match id must not be empty");
        assert!(
            participants.len() <= PARTICIPANTS_PER_MATCH_MAX,
            "too many participants for one match"
        );
        assert!(priority >= 0, "priority must not be negative");

        self.ensure_patch_partitions(&record.patch).await?;

        let mut transaction = self.pool.begin().await?;

        insert_match(&mut transaction, record).await?;

        if !participants.is_empty() {
            let puuids: Vec<String> =
                participants.iter().map(|participant| participant.puuid.clone()).collect();

            upsert_accounts(
                &mut transaction,
                &puuids,
                &record.platform,
                priority,
                record.fetched_at,
            )
            .await?;

            insert_participants(&mut transaction, record, participants).await?;
        }

        sqlx::query("UPDATE match_seen SET status = 'fetched' WHERE match_id = $1")
            .bind(&record.match_id)
            .execute(&mut *transaction)
            .await?;

        upsert_queue_catalog(&mut transaction, record).await?;

        transaction.commit().await?;

        Ok(())
    }

    pub async fn store_timeline(
        &self,
        records: &[ParticipantTimelineRecord],
        now: i64,
    ) -> Result<(), StoreError> {
        assert!(!records.is_empty(), "timeline records must not be empty");
        assert!(
            records.len() <= PARTICIPANTS_PER_MATCH_MAX,
            "too many timeline records for one match"
        );
        assert!(now > 0, "now must be positive");

        self.ensure_patch_partitions(&records[0].patch).await?;

        let mut transaction = self.pool.begin().await?;

        insert_timelines(&mut transaction, records, now).await?;

        transaction.commit().await?;

        Ok(())
    }

    // Full rebuild: the repair path. Clears the rollups and recomputes them
    // from raw rows up to now minus the aggregation lag, then pins each
    // patch's watermark to that upper bound so the incremental path resumes
    // seamlessly without double counting the tail.
    pub async fn rebuild_statistics(
        &self,
        now: i64,
        patch: Option<&str>,
    ) -> Result<(), StoreError> {
        assert!(now > AGGREGATE_LAG_MS, "rebuild horizon must be positive");

        if let Some(patch) = patch {
            assert!(!patch.is_empty(), "patch must not be empty");
        }

        let upper = now - AGGREGATE_LAG_MS;

        let mut transaction = self.pool.begin().await?;

        rollup::clear_rollups(&mut transaction, patch).await?;

        let patches: Vec<String> = match patch {
            Some(patch) => vec![patch.to_string()],
            None => {
                sqlx::query_scalar::<_, String>("SELECT DISTINCT patch FROM match_record")
                    .fetch_all(&mut *transaction)
                    .await?
            }
        };

        for patch in &patches {
            let pass = RollupPass { now, patch, window: Some((0, upper)) };

            rollup::upsert_all(&mut transaction, &pass).await?;
            rollup::set_watermark(&mut transaction, patch, upper).await?;
        }

        transaction.commit().await?;

        Ok(())
    }

    // Incremental aggregation: folds matches fetched inside
    // (watermark, now - lag] into the rollups, one transaction per patch so a
    // failure on one patch cannot poison the others. Returns the patches that
    // received new data.
    pub async fn aggregate_incremental(&self, now: i64) -> Result<Vec<String>, StoreError> {
        assert!(now > AGGREGATE_LAG_MS, "aggregation horizon must be positive");

        let upper = now - AGGREGATE_LAG_MS;
        let patches = self.patches_crawled().await?;
        let mut aggregated: Vec<String> = Vec::new();

        for patch in patches {
            let watermark = sqlx::query_scalar::<_, i64>(
                "SELECT watermark_ms FROM aggregate_state WHERE patch = $1",
            )
            .bind(&patch)
            .fetch_optional(&self.pool)
            .await?;

            let lower = watermark.unwrap_or(0);

            if lower >= upper {
                continue;
            }

            // Timelines land in a later transaction than their match, so both
            // fact tables are probed; a window with neither has nothing to add.
            let has_new = sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT 1 FROM match_record \
                               WHERE patch = $1 AND fetched_at > $2 AND fetched_at <= $3) \
                     OR EXISTS(SELECT 1 FROM participant_timeline \
                               WHERE patch = $1 AND fetched_at > $2 AND fetched_at <= $3)",
            )
            .bind(&patch)
            .bind(lower)
            .bind(upper)
            .fetch_one(&self.pool)
            .await?;

            if !has_new {
                continue;
            }

            let pass = RollupPass { now, patch: &patch, window: Some((lower, upper)) };

            let mut transaction = self.pool.begin().await?;

            rollup::upsert_all(&mut transaction, &pass).await?;
            rollup::set_watermark(&mut transaction, &patch, upper).await?;

            transaction.commit().await?;

            aggregated.push(patch);
        }

        Ok(aggregated)
    }

    // Segment filters follow one convention: an empty platform means every
    // region, an empty tier list means every tier.
    pub async fn champion_statistics(
        &self,
        scope: RollupScope<'_>,
        platform: &str,
        tiers: &[String],
        team_position: &str,
    ) -> Result<Vec<ChampionStatistic>, StoreError> {
        assert!(!scope.patch.is_empty(), "patch must not be empty");

        // Without a role the per-position rows collapse into one row per
        // champion, so roleless queues and "all roles" views read the same.
        let statistics = if team_position.is_empty() {
            sqlx::query_as::<_, ChampionStatistic>(
                "SELECT patch, queue_id, champion_id, ''::text AS team_position, \
                        MAX(champion_name) AS champion_name, SUM(games)::bigint AS games, \
                        SUM(wins)::bigint AS wins, SUM(kills_sum)::bigint AS kills_sum, \
                        SUM(deaths_sum)::bigint AS deaths_sum, \
                        SUM(assists_sum)::bigint AS assists_sum, \
                        SUM(damage_sum)::bigint AS damage_sum, \
                        SUM(gold_sum)::bigint AS gold_sum \
                 FROM champion_statistic \
                 WHERE patch = $1 AND queue_id = $2 \
                   AND ($3 = '' OR platform = $3) \
                   AND (cardinality($4::text[]) = 0 OR tier = ANY($4)) \
                 GROUP BY patch, queue_id, champion_id \
                 ORDER BY games DESC",
            )
            .bind(scope.patch)
            .bind(scope.queue_id)
            .bind(platform)
            .bind(tiers)
            .fetch_all(&self.pool)
            .await?
        } else {
            sqlx::query_as::<_, ChampionStatistic>(
                "SELECT patch, queue_id, champion_id, team_position, \
                        MAX(champion_name) AS champion_name, SUM(games)::bigint AS games, \
                        SUM(wins)::bigint AS wins, SUM(kills_sum)::bigint AS kills_sum, \
                        SUM(deaths_sum)::bigint AS deaths_sum, \
                        SUM(assists_sum)::bigint AS assists_sum, \
                        SUM(damage_sum)::bigint AS damage_sum, \
                        SUM(gold_sum)::bigint AS gold_sum \
                 FROM champion_statistic \
                 WHERE patch = $1 AND queue_id = $2 AND team_position = $3 \
                   AND ($4 = '' OR platform = $4) \
                   AND (cardinality($5::text[]) = 0 OR tier = ANY($5)) \
                 GROUP BY patch, queue_id, champion_id, team_position \
                 ORDER BY games DESC",
            )
            .bind(scope.patch)
            .bind(scope.queue_id)
            .bind(team_position)
            .bind(platform)
            .bind(tiers)
            .fetch_all(&self.pool)
            .await?
        };

        Ok(statistics)
    }

    pub async fn champion_statistics_ranked(
        &self,
        scope: RollupScope<'_>,
        platform: &str,
        tiers: &[String],
        team_position: &str,
        games_min: i64,
    ) -> Result<Vec<ChampionStatistic>, StoreError> {
        assert!(!scope.patch.is_empty(), "patch must not be empty");
        assert!(games_min >= 1, "games_min must be at least one");

        let statistics = if team_position.is_empty() {
            sqlx::query_as::<_, ChampionStatistic>(
                "SELECT patch, queue_id, champion_id, ''::text AS team_position, \
                        MAX(champion_name) AS champion_name, SUM(games)::bigint AS games, \
                        SUM(wins)::bigint AS wins, SUM(kills_sum)::bigint AS kills_sum, \
                        SUM(deaths_sum)::bigint AS deaths_sum, \
                        SUM(assists_sum)::bigint AS assists_sum, \
                        SUM(damage_sum)::bigint AS damage_sum, \
                        SUM(gold_sum)::bigint AS gold_sum \
                 FROM champion_statistic \
                 WHERE patch = $1 AND queue_id = $2 \
                   AND ($3 = '' OR platform = $3) \
                   AND (cardinality($4::text[]) = 0 OR tier = ANY($4)) \
                 GROUP BY patch, queue_id, champion_id \
                 HAVING SUM(games) >= $5 \
                 ORDER BY (SUM(wins)::float8 / SUM(games)) DESC, SUM(games) DESC",
            )
            .bind(scope.patch)
            .bind(scope.queue_id)
            .bind(platform)
            .bind(tiers)
            .bind(games_min)
            .fetch_all(&self.pool)
            .await?
        } else {
            sqlx::query_as::<_, ChampionStatistic>(
                "SELECT patch, queue_id, champion_id, team_position, \
                        MAX(champion_name) AS champion_name, SUM(games)::bigint AS games, \
                        SUM(wins)::bigint AS wins, SUM(kills_sum)::bigint AS kills_sum, \
                        SUM(deaths_sum)::bigint AS deaths_sum, \
                        SUM(assists_sum)::bigint AS assists_sum, \
                        SUM(damage_sum)::bigint AS damage_sum, \
                        SUM(gold_sum)::bigint AS gold_sum \
                 FROM champion_statistic \
                 WHERE patch = $1 AND queue_id = $2 AND team_position = $3 \
                   AND ($4 = '' OR platform = $4) \
                   AND (cardinality($5::text[]) = 0 OR tier = ANY($5)) \
                 GROUP BY patch, queue_id, champion_id, team_position \
                 HAVING SUM(games) >= $6 \
                 ORDER BY (SUM(wins)::float8 / SUM(games)) DESC, SUM(games) DESC",
            )
            .bind(scope.patch)
            .bind(scope.queue_id)
            .bind(team_position)
            .bind(platform)
            .bind(tiers)
            .bind(games_min)
            .fetch_all(&self.pool)
            .await?
        };

        Ok(statistics)
    }

    // Pick-rate denominators. `matches` is exact for the platform cut; the
    // participant counts let a tier cut derive its match-equivalent as
    // participants_segment * matches / participants, which is exact while
    // every match in a queue seats the same number of players.
    pub async fn segment_totals(
        &self,
        scope: RollupScope<'_>,
        platform: &str,
        tiers: &[String],
    ) -> Result<SegmentTotals, StoreError> {
        assert!(!scope.patch.is_empty(), "patch must not be empty");

        let totals = sqlx::query_as::<_, SegmentTotals>(
            "SELECT \
                 (SELECT COALESCE(SUM(games), 0) FROM queue_totals \
                  WHERE patch = $1 AND queue_id = $2 \
                    AND ($3 = '' OR platform = $3))::bigint AS matches, \
                 (SELECT COALESCE(SUM(participants), 0) FROM participant_totals \
                  WHERE patch = $1 AND queue_id = $2 \
                    AND ($3 = '' OR platform = $3))::bigint AS participants, \
                 (SELECT COALESCE(SUM(participants), 0) FROM participant_totals \
                  WHERE patch = $1 AND queue_id = $2 \
                    AND ($3 = '' OR platform = $3) \
                    AND (cardinality($4::text[]) = 0 OR tier = ANY($4)))::bigint \
                     AS participants_segment",
        )
        .bind(scope.patch)
        .bind(scope.queue_id)
        .bind(platform)
        .bind(tiers)
        .fetch_one(&self.pool)
        .await?;

        Ok(totals)
    }

    pub async fn queue_catalog(&self) -> Result<Vec<QueueCatalogEntry>, StoreError> {
        let entries = sqlx::query_as::<_, QueueCatalogEntry>(
            "SELECT queue_id, game_mode, mutators, games, first_seen, last_seen \
             FROM queue_catalog \
             ORDER BY games DESC",
        )
        .fetch_all(&self.pool)
        .await?;

        Ok(entries)
    }

    pub async fn patches(&self) -> Result<Vec<String>, StoreError> {
        let patches = sqlx::query_scalar::<_, String>(
            "SELECT patch FROM (SELECT DISTINCT patch FROM queue_totals) AS distinct_patch \
             ORDER BY string_to_array(patch, '.')::int[] DESC",
        )
        .fetch_all(&self.pool)
        .await?;

        Ok(patches)
    }

    pub async fn patches_crawled(&self) -> Result<Vec<String>, StoreError> {
        let patches = sqlx::query_scalar::<_, String>(
            "SELECT patch FROM (SELECT DISTINCT patch FROM match_record) AS distinct_patch \
             ORDER BY string_to_array(patch, '.')::int[] DESC",
        )
        .fetch_all(&self.pool)
        .await?;

        Ok(patches)
    }

    pub async fn counts(&self) -> Result<CrawlStatistics, StoreError> {
        let statistics = sqlx::query_as::<_, CrawlStatistics>(
            "SELECT \
                 (SELECT COUNT(*) FROM account WHERE status <> 'done') AS accounts_pending, \
                 (SELECT COUNT(*) FROM account WHERE status = 'done') AS accounts_done, \
                 (SELECT COUNT(*) FROM match_record) AS matches_stored, \
                 (SELECT COUNT(*) FROM participant) AS participants_stored",
        )
        .fetch_one(&self.pool)
        .await?;

        Ok(statistics)
    }

    pub async fn champion_items(
        &self,
        scope: RollupScope<'_>,
        champion_id: i32,
        tiers: &[String],
        team_position: &str,
        limit: i64,
    ) -> Result<Vec<IdWinCount>, StoreError> {
        assert!(!scope.patch.is_empty(), "patch must not be empty");
        assert!(champion_id > 0, "champion id must be positive");
        assert!(limit > 0, "limit must be positive");

        let rows = sqlx::query_as::<_, IdWinCount>(
            "SELECT item_id AS id, SUM(games)::bigint AS games, SUM(wins)::bigint AS wins \
             FROM item_statistic \
             WHERE patch = $1 AND queue_id = $2 AND champion_id = $3 \
               AND (cardinality($4::text[]) = 0 OR tier = ANY($4)) \
               AND ($5 = '' OR team_position = $5) \
             GROUP BY item_id \
             ORDER BY games DESC \
             LIMIT $6",
        )
        .bind(scope.patch)
        .bind(scope.queue_id)
        .bind(champion_id)
        .bind(tiers)
        .bind(team_position)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows)
    }

    pub async fn champion_keystones(
        &self,
        scope: RollupScope<'_>,
        champion_id: i32,
        tiers: &[String],
        team_position: &str,
        limit: i64,
    ) -> Result<Vec<IdWinCount>, StoreError> {
        assert!(!scope.patch.is_empty(), "patch must not be empty");
        assert!(champion_id > 0, "champion id must be positive");
        assert!(limit > 0, "limit must be positive");

        let rows = sqlx::query_as::<_, IdWinCount>(
            "SELECT perk_keystone AS id, SUM(games)::bigint AS games, SUM(wins)::bigint AS wins \
             FROM keystone_statistic \
             WHERE patch = $1 AND queue_id = $2 AND champion_id = $3 \
               AND (cardinality($4::text[]) = 0 OR tier = ANY($4)) \
               AND ($5 = '' OR team_position = $5) \
             GROUP BY perk_keystone \
             ORDER BY games DESC \
             LIMIT $6",
        )
        .bind(scope.patch)
        .bind(scope.queue_id)
        .bind(champion_id)
        .bind(tiers)
        .bind(team_position)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows)
    }

    pub async fn champion_spell_pairs(
        &self,
        scope: RollupScope<'_>,
        champion_id: i32,
        tiers: &[String],
        team_position: &str,
        limit: i64,
    ) -> Result<Vec<SpellPairCount>, StoreError> {
        assert!(!scope.patch.is_empty(), "patch must not be empty");
        assert!(champion_id > 0, "champion id must be positive");
        assert!(limit > 0, "limit must be positive");

        let rows = sqlx::query_as::<_, SpellPairCount>(
            "SELECT spell_a, spell_b, SUM(games)::bigint AS games, SUM(wins)::bigint AS wins \
             FROM spell_pair_statistic \
             WHERE patch = $1 AND queue_id = $2 AND champion_id = $3 \
               AND (cardinality($4::text[]) = 0 OR tier = ANY($4)) \
               AND ($5 = '' OR team_position = $5) \
             GROUP BY spell_a, spell_b \
             ORDER BY games DESC \
             LIMIT $6",
        )
        .bind(scope.patch)
        .bind(scope.queue_id)
        .bind(champion_id)
        .bind(tiers)
        .bind(team_position)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows)
    }

    pub async fn champion_rune_styles(
        &self,
        scope: RollupScope<'_>,
        champion_id: i32,
        tiers: &[String],
        team_position: &str,
        limit: i64,
    ) -> Result<Vec<StylePairCount>, StoreError> {
        assert!(!scope.patch.is_empty(), "patch must not be empty");
        assert!(champion_id > 0, "champion id must be positive");
        assert!(limit > 0, "limit must be positive");

        let rows = sqlx::query_as::<_, StylePairCount>(
            "SELECT primary_style, sub_style, SUM(games)::bigint AS games, \
                    SUM(wins)::bigint AS wins \
             FROM rune_style_statistic \
             WHERE patch = $1 AND queue_id = $2 AND champion_id = $3 \
               AND (cardinality($4::text[]) = 0 OR tier = ANY($4)) \
               AND ($5 = '' OR team_position = $5) \
             GROUP BY primary_style, sub_style \
             ORDER BY games DESC \
             LIMIT $6",
        )
        .bind(scope.patch)
        .bind(scope.queue_id)
        .bind(champion_id)
        .bind(tiers)
        .bind(team_position)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows)
    }

    pub async fn champion_skill_orders(
        &self,
        scope: RollupScope<'_>,
        champion_id: i32,
        tiers: &[String],
        team_position: &str,
        limit: i64,
    ) -> Result<Vec<SkillOrderCount>, StoreError> {
        assert!(!scope.patch.is_empty(), "patch must not be empty");
        assert!(champion_id > 0, "champion id must be positive");
        assert!(limit > 0, "limit must be positive");

        let rows = sqlx::query_as::<_, SkillOrderCount>(
            "SELECT skill_max_order, SUM(games)::bigint AS games, SUM(wins)::bigint AS wins \
             FROM skill_order_statistic \
             WHERE patch = $1 AND queue_id = $2 AND champion_id = $3 \
               AND (cardinality($4::text[]) = 0 OR tier = ANY($4)) \
               AND ($5 = '' OR team_position = $5) \
             GROUP BY skill_max_order \
             ORDER BY games DESC \
             LIMIT $6",
        )
        .bind(scope.patch)
        .bind(scope.queue_id)
        .bind(champion_id)
        .bind(tiers)
        .bind(team_position)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows)
    }

    pub async fn champion_item_starts(
        &self,
        scope: RollupScope<'_>,
        champion_id: i32,
        tiers: &[String],
        team_position: &str,
        limit: i64,
    ) -> Result<Vec<IdListCount>, StoreError> {
        assert!(!scope.patch.is_empty(), "patch must not be empty");
        assert!(champion_id > 0, "champion id must be positive");
        assert!(limit > 0, "limit must be positive");

        let rows = sqlx::query_as::<_, IdListCount>(
            "SELECT item_start AS ids, SUM(games)::bigint AS games, SUM(wins)::bigint AS wins \
             FROM item_start_statistic \
             WHERE patch = $1 AND queue_id = $2 AND champion_id = $3 \
               AND (cardinality($4::text[]) = 0 OR tier = ANY($4)) \
               AND ($5 = '' OR team_position = $5) \
             GROUP BY item_start \
             ORDER BY games DESC \
             LIMIT $6",
        )
        .bind(scope.patch)
        .bind(scope.queue_id)
        .bind(champion_id)
        .bind(tiers)
        .bind(team_position)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows)
    }

    pub async fn champion_item_cores(
        &self,
        scope: RollupScope<'_>,
        champion_id: i32,
        tiers: &[String],
        team_position: &str,
        limit: i64,
    ) -> Result<Vec<IdListCount>, StoreError> {
        assert!(!scope.patch.is_empty(), "patch must not be empty");
        assert!(champion_id > 0, "champion id must be positive");
        assert!(limit > 0, "limit must be positive");

        let rows = sqlx::query_as::<_, IdListCount>(
            "SELECT item_core AS ids, SUM(games)::bigint AS games, SUM(wins)::bigint AS wins \
             FROM item_core_statistic \
             WHERE patch = $1 AND queue_id = $2 AND champion_id = $3 \
               AND (cardinality($4::text[]) = 0 OR tier = ANY($4)) \
               AND ($5 = '' OR team_position = $5) \
             GROUP BY item_core \
             ORDER BY games DESC \
             LIMIT $6",
        )
        .bind(scope.patch)
        .bind(scope.queue_id)
        .bind(champion_id)
        .bind(tiers)
        .bind(team_position)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows)
    }

    pub async fn champion_boots(
        &self,
        scope: RollupScope<'_>,
        champion_id: i32,
        tiers: &[String],
        team_position: &str,
        limit: i64,
    ) -> Result<Vec<IdWinCount>, StoreError> {
        assert!(!scope.patch.is_empty(), "patch must not be empty");
        assert!(champion_id > 0, "champion id must be positive");
        assert!(limit > 0, "limit must be positive");

        let rows = sqlx::query_as::<_, IdWinCount>(
            "SELECT boots AS id, SUM(games)::bigint AS games, SUM(wins)::bigint AS wins \
             FROM boot_statistic \
             WHERE patch = $1 AND queue_id = $2 AND champion_id = $3 \
               AND (cardinality($4::text[]) = 0 OR tier = ANY($4)) \
               AND ($5 = '' OR team_position = $5) \
             GROUP BY boots \
             ORDER BY games DESC \
             LIMIT $6",
        )
        .bind(scope.patch)
        .bind(scope.queue_id)
        .bind(champion_id)
        .bind(tiers)
        .bind(team_position)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows)
    }

    pub async fn champion_skill_sequences(
        &self,
        scope: RollupScope<'_>,
        champion_id: i32,
        tiers: &[String],
        team_position: &str,
        limit: i64,
    ) -> Result<Vec<IdListCount>, StoreError> {
        assert!(!scope.patch.is_empty(), "patch must not be empty");
        assert!(champion_id > 0, "champion id must be positive");
        assert!(limit > 0, "limit must be positive");

        let rows = sqlx::query_as::<_, IdListCount>(
            "SELECT skill_sequence AS ids, SUM(games)::bigint AS games, SUM(wins)::bigint AS wins \
             FROM skill_sequence_statistic \
             WHERE patch = $1 AND queue_id = $2 AND champion_id = $3 \
               AND (cardinality($4::text[]) = 0 OR tier = ANY($4)) \
               AND ($5 = '' OR team_position = $5) \
             GROUP BY skill_sequence \
             ORDER BY games DESC \
             LIMIT $6",
        )
        .bind(scope.patch)
        .bind(scope.queue_id)
        .bind(champion_id)
        .bind(tiers)
        .bind(team_position)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows)
    }

    pub async fn champion_matchups(
        &self,
        scope: RollupScope<'_>,
        champion_id: i32,
        filter: PairFilter<'_>,
    ) -> Result<Vec<IdWinCount>, StoreError> {
        assert!(!scope.patch.is_empty(), "patch must not be empty");
        assert!(champion_id > 0, "champion id must be positive");
        assert!(filter.limit > 0, "limit must be positive");

        let rows = sqlx::query_as::<_, IdWinCount>(
            "SELECT opponent_id AS id, SUM(games)::bigint AS games, SUM(wins)::bigint AS wins \
             FROM matchup_statistic \
             WHERE patch = $1 AND queue_id = $2 AND champion_id = $3 \
               AND (cardinality($4::text[]) = 0 OR tier = ANY($4)) \
               AND ($5 = '' OR team_position = $5) \
             GROUP BY opponent_id \
             HAVING SUM(games) >= $6 \
             ORDER BY games DESC \
             LIMIT $7",
        )
        .bind(scope.patch)
        .bind(scope.queue_id)
        .bind(champion_id)
        .bind(filter.tiers)
        .bind(filter.team_position)
        .bind(filter.games_min)
        .bind(filter.limit)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows)
    }

    pub async fn champion_synergies(
        &self,
        scope: RollupScope<'_>,
        champion_id: i32,
        filter: PairFilter<'_>,
    ) -> Result<Vec<IdWinCount>, StoreError> {
        assert!(!scope.patch.is_empty(), "patch must not be empty");
        assert!(champion_id > 0, "champion id must be positive");
        assert!(filter.limit > 0, "limit must be positive");

        let rows = sqlx::query_as::<_, IdWinCount>(
            "SELECT ally_id AS id, SUM(games)::bigint AS games, SUM(wins)::bigint AS wins \
             FROM synergy_statistic \
             WHERE patch = $1 AND queue_id = $2 AND champion_id = $3 \
               AND (cardinality($4::text[]) = 0 OR tier = ANY($4)) \
               AND ($5 = '' OR team_position = $5) \
             GROUP BY ally_id \
             HAVING SUM(games) >= $6 \
             ORDER BY games DESC \
             LIMIT $7",
        )
        .bind(scope.patch)
        .bind(scope.queue_id)
        .bind(champion_id)
        .bind(filter.tiers)
        .bind(filter.team_position)
        .bind(filter.games_min)
        .bind(filter.limit)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows)
    }

    pub async fn champion_rune_pages(
        &self,
        scope: RollupScope<'_>,
        champion_id: i32,
        tiers: &[String],
        team_position: &str,
        limit: i64,
    ) -> Result<Vec<RunePageCount>, StoreError> {
        assert!(!scope.patch.is_empty(), "patch must not be empty");
        assert!(champion_id > 0, "champion id must be positive");
        assert!(limit > 0, "limit must be positive");

        let rows = sqlx::query_as::<_, RunePageCount>(
            "SELECT perk_primary_ids, perk_sub_ids, perk_shard_ids, \
                    MIN(perk_primary_style) AS perk_primary_style, \
                    MIN(perk_sub_style) AS perk_sub_style, \
                    SUM(games)::bigint AS games, SUM(wins)::bigint AS wins \
             FROM rune_page_statistic \
             WHERE patch = $1 AND queue_id = $2 AND champion_id = $3 \
               AND (cardinality($4::text[]) = 0 OR tier = ANY($4)) \
               AND ($5 = '' OR team_position = $5) \
             GROUP BY perk_primary_ids, perk_sub_ids, perk_shard_ids \
             ORDER BY games DESC \
             LIMIT $6",
        )
        .bind(scope.patch)
        .bind(scope.queue_id)
        .bind(champion_id)
        .bind(tiers)
        .bind(team_position)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows)
    }

    pub async fn requeue_account(
        &self,
        puuid: &str,
        platform: &str,
        priority: i32,
        now: i64,
    ) -> Result<bool, StoreError> {
        assert!(!puuid.is_empty(), "puuid must not be empty");
        assert!(!platform.is_empty(), "platform must not be empty");
        assert!(priority < 0, "a requeued account must precede the frontier");
        assert!(now > 0, "now must be positive");

        let result = sqlx::query(
            "INSERT INTO account (puuid, platform, priority, status, discovered_at) \
             VALUES ($1, $2, $3, 'pending', $4) \
             ON CONFLICT (puuid) DO UPDATE \
             SET status = 'pending', priority = LEAST(account.priority, EXCLUDED.priority) \
             WHERE account.status = 'done'",
        )
        .bind(puuid)
        .bind(platform)
        .bind(priority)
        .bind(now)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected() == 1)
    }

    pub async fn revisit_accounts(&self, cutoff: i64, limit: i64) -> Result<u64, StoreError> {
        assert!(cutoff > 0, "cutoff must be positive");
        assert!(limit > 0, "limit must be positive");

        let updated = sqlx::query(
            "UPDATE account SET status = 'pending' \
             WHERE puuid IN ( \
                 SELECT puuid FROM account \
                 WHERE status = 'done' AND crawled_at < $1 \
                 ORDER BY crawled_at ASC \
                 LIMIT $2 \
             )",
        )
        .bind(cutoff)
        .bind(limit)
        .execute(&self.pool)
        .await?;

        Ok(updated.rows_affected())
    }

    pub async fn stale_pending_matches(
        &self,
        cutoff: i64,
        limit: i64,
    ) -> Result<Vec<MatchPending>, StoreError> {
        assert!(cutoff > 0, "cutoff must be positive");
        assert!(limit > 0, "limit must be positive");

        let rows = sqlx::query_as::<_, MatchPending>(
            "SELECT match_id, platform FROM match_seen \
             WHERE status = 'pending' AND discovered_at < $1 \
             ORDER BY discovered_at ASC \
             LIMIT $2",
        )
        .bind(cutoff)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows)
    }

    pub async fn counts_estimated(&self) -> Result<CrawlStatistics, StoreError> {
        // Partitioned parents report zero reltuples; the estimate is the sum
        // over their leaf partitions.
        let statistics = sqlx::query_as::<_, CrawlStatistics>(
            "SELECT \
                 (SELECT COUNT(*) FROM account WHERE status = 'pending') AS accounts_pending, \
                 (SELECT COUNT(*) FROM account WHERE status = 'done') AS accounts_done, \
                 (SELECT COALESCE(SUM(GREATEST(child.reltuples::bigint, 0)), 0) \
                  FROM pg_class child \
                  JOIN pg_inherits i ON i.inhrelid = child.oid \
                  JOIN pg_class parent ON parent.oid = i.inhparent \
                  WHERE parent.relname = 'match_record') AS matches_stored, \
                 (SELECT COALESCE(SUM(GREATEST(child.reltuples::bigint, 0)), 0) \
                  FROM pg_class child \
                  JOIN pg_inherits i ON i.inhrelid = child.oid \
                  JOIN pg_class parent ON parent.oid = i.inhparent \
                  WHERE parent.relname = 'participant') AS participants_stored",
        )
        .fetch_one(&self.pool)
        .await?;

        Ok(statistics)
    }

    pub async fn player_champion_statistics(
        &self,
        puuid: &str,
        limit: i64,
    ) -> Result<Vec<PlayerChampionStatistic>, StoreError> {
        assert!(!puuid.is_empty(), "puuid must not be empty");
        assert!(limit > 0, "limit must be positive");

        let rows = sqlx::query_as::<_, PlayerChampionStatistic>(
            "SELECT p.champion_id, MAX(p.champion_name) AS champion_name, COUNT(*) AS games, \
                    COUNT(*) FILTER (WHERE p.win) AS wins, SUM(p.kills)::bigint AS kills_sum, \
                    SUM(p.deaths)::bigint AS deaths_sum, SUM(p.assists)::bigint AS assists_sum \
             FROM participant p \
             JOIN account a ON a.id = p.account_id \
             WHERE a.puuid = $1 \
             GROUP BY p.champion_id \
             ORDER BY games DESC \
             LIMIT $2",
        )
        .bind(puuid)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows)
    }

    pub async fn match_meta(&self, match_id: &str) -> Result<MatchMeta, StoreError> {
        assert!(!match_id.is_empty(), "match id must not be empty");

        let meta = sqlx::query_as::<_, MatchMeta>(
            "SELECT match_id, patch, queue_id, game_mode, game_creation, game_duration \
             FROM match_record \
             WHERE match_id = $1",
        )
        .bind(match_id)
        .fetch_optional(&self.pool)
        .await?;

        meta.ok_or_else(|| StoreError::MatchNotFound(match_id.to_string()))
    }

    pub async fn match_participants(
        &self,
        match_id: &str,
    ) -> Result<Vec<MatchParticipant>, StoreError> {
        assert!(!match_id.is_empty(), "match id must not be empty");

        let rows = sqlx::query_as::<_, MatchParticipant>(
            "SELECT a.puuid, p.champion_id, p.champion_name, p.team_id, p.tier, p.win, \
                    p.kills, p.deaths, p.assists, p.champion_level, p.gold_earned, \
                    p.damage_to_champions, p.item0, p.item1, p.item2, p.item3, p.item4, \
                    p.item5, p.item6, p.summoner1_id, p.summoner2_id, p.perk_keystone, \
                    p.perk_primary_style, p.perk_sub_style \
             FROM participant p \
             JOIN account a ON a.id = p.account_id \
             WHERE p.match_id = $1 \
             ORDER BY p.team_id, a.puuid",
        )
        .bind(match_id)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows)
    }

    pub async fn player_matches(
        &self,
        puuid: &str,
        limit: i64,
    ) -> Result<Vec<PlayerMatch>, StoreError> {
        assert!(!puuid.is_empty(), "puuid must not be empty");
        assert!(limit > 0, "limit must be positive");

        let rows = sqlx::query_as::<_, PlayerMatch>(
            "SELECT p.match_id, p.patch, p.queue_id, p.champion_id, p.champion_name, p.win, \
                    p.kills, p.deaths, p.assists, m.game_creation \
             FROM participant p \
             JOIN account a ON a.id = p.account_id \
             JOIN match_record m ON m.match_id = p.match_id AND m.patch = p.patch \
             WHERE a.puuid = $1 \
             ORDER BY m.game_creation DESC \
             LIMIT $2",
        )
        .bind(puuid)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows)
    }

    // The player-deletion recipe from the Riot data-handling policy: every
    // row keyed by the player's surrogate id, then the account row itself.
    // Match records are match-scoped, not player-scoped, and stay.
    pub async fn delete_player_data(&self, puuid: &str) -> Result<u64, StoreError> {
        assert!(!puuid.is_empty(), "puuid must not be empty");

        let mut transaction = self.pool.begin().await?;

        let account_id = sqlx::query_scalar::<_, i64>("SELECT id FROM account WHERE puuid = $1")
            .bind(puuid)
            .fetch_optional(&mut *transaction)
            .await?;

        let Some(account_id) = account_id else {
            return Ok(0);
        };

        let timelines = sqlx::query("DELETE FROM participant_timeline WHERE account_id = $1")
            .bind(account_id)
            .execute(&mut *transaction)
            .await?
            .rows_affected();

        let participants = sqlx::query("DELETE FROM participant WHERE account_id = $1")
            .bind(account_id)
            .execute(&mut *transaction)
            .await?
            .rows_affected();

        let accounts = sqlx::query("DELETE FROM account WHERE id = $1")
            .bind(account_id)
            .execute(&mut *transaction)
            .await?
            .rows_affected();

        transaction.commit().await?;

        assert!(accounts <= 1, "an account id must be unique");

        Ok(timelines + participants + accounts)
    }
}

// The partition suffix embeds the patch into an identifier, so the patch must
// be exactly digits-dot-digits; anything else is a programmer error upstream
// of the store (Patch::label produces the only accepted shape).
fn patch_partition_suffix(patch: &str) -> String {
    let Some((major, minor)) = patch.split_once('.') else {
        unreachable!("patch must be major.minor, got {patch:?}");
    };

    assert!(!major.is_empty(), "patch major must not be empty");
    assert!(!minor.is_empty(), "patch minor must not be empty");
    assert!(major.len() <= PATCH_COMPONENT_DIGITS_MAX, "patch major too long");
    assert!(minor.len() <= PATCH_COMPONENT_DIGITS_MAX, "patch minor too long");
    assert!(major.bytes().all(|byte| byte.is_ascii_digit()), "patch major must be digits");
    assert!(minor.bytes().all(|byte| byte.is_ascii_digit()), "patch minor must be digits");

    format!("{major}_{minor}")
}

async fn insert_match(
    transaction: &mut Transaction,
    record: &MatchRecord,
) -> Result<(), StoreError> {
    sqlx::query(
        "INSERT INTO match_record \
         (match_id, platform, patch, queue_id, game_mode, game_mutators, game_version, \
          game_creation, game_duration, fetched_at, raw_json) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) \
         ON CONFLICT DO NOTHING",
    )
    .bind(&record.match_id)
    .bind(&record.platform)
    .bind(&record.patch)
    .bind(record.queue_id)
    .bind(&record.game_mode)
    .bind(&record.game_mutators)
    .bind(&record.game_version)
    .bind(record.game_creation)
    .bind(record.game_duration)
    .bind(record.fetched_at)
    .bind(&record.raw_json)
    .execute(&mut **transaction)
    .await?;

    Ok(())
}

async fn upsert_accounts(
    transaction: &mut Transaction,
    puuids: &[String],
    platform: &str,
    priority: i32,
    now: i64,
) -> Result<(), StoreError> {
    assert!(!puuids.is_empty(), "puuids must not be empty");
    assert!(puuids.len() <= PARTICIPANTS_PER_MATCH_MAX, "too many puuids for one match");
    assert!(priority >= 0, "priority must not be negative");
    assert!(now > 0, "now must be positive");

    sqlx::query(
        "INSERT INTO account (puuid, platform, priority, status, discovered_at) \
         SELECT puuid, $2, $3, 'pending', $4 FROM unnest($1::text[]) AS t(puuid) \
         ON CONFLICT DO NOTHING",
    )
    .bind(puuids)
    .bind(platform)
    .bind(priority)
    .bind(now)
    .execute(&mut **transaction)
    .await?;

    Ok(())
}

fn participant_push(
    row: &mut Separated<'_, sqlx::Postgres, &'static str>,
    participant: &ParticipantRecord,
) {
    row.push_bind(&participant.puuid)
        .push_bind(&participant.champion_name)
        .push_bind(&participant.team_position)
        .push_bind(participant.queue_id)
        .push_bind(participant.champion_id)
        .push_bind(participant.team_id)
        .push_bind(participant.kills)
        .push_bind(participant.deaths)
        .push_bind(participant.assists)
        .push_bind(participant.champion_level)
        .push_bind(participant.gold_earned)
        .push_bind(participant.damage_to_champions)
        .push_bind(participant.item0)
        .push_bind(participant.item1)
        .push_bind(participant.item2)
        .push_bind(participant.item3)
        .push_bind(participant.item4)
        .push_bind(participant.item5)
        .push_bind(participant.item6)
        .push_bind(participant.summoner1_id)
        .push_bind(participant.summoner2_id)
        .push_bind(participant.perk_keystone)
        .push_bind(participant.perk_primary_style)
        .push_bind(participant.perk_sub_style)
        .push_bind(participant.win)
        .push_bind(&participant.perk_primary_ids)
        .push_bind(&participant.perk_sub_ids)
        .push_bind(&participant.perk_shard_ids);
}

// Participant rows resolve their surrogate account id and the crawl-time tier
// by joining the frontier rows upserted moments earlier in this transaction.
// The tier freezes at insert so later rank changes never rewrite history.
async fn insert_participants(
    transaction: &mut Transaction,
    record: &MatchRecord,
    participants: &[ParticipantRecord],
) -> Result<(), StoreError> {
    assert!(!participants.is_empty(), "participants must not be empty");
    assert!(
        participants.len() <= PARTICIPANTS_PER_MATCH_MAX,
        "too many participants for one insert"
    );

    let mut builder = sqlx::QueryBuilder::<sqlx::Postgres>::new(
        "WITH new_rows (puuid, champion_name, team_position, queue_id, champion_id, team_id, \
                        kills, deaths, assists, champion_level, gold_earned, \
                        damage_to_champions, item0, item1, item2, item3, item4, item5, item6, \
                        summoner1_id, summoner2_id, perk_keystone, perk_primary_style, \
                        perk_sub_style, win, perk_primary_ids, perk_sub_ids, perk_shard_ids) \
         AS (",
    );

    builder.push_values(participants, |mut row, participant| {
        participant_push(&mut row, participant);
    });

    builder.push(
        ") INSERT INTO participant \
           (match_id, patch, platform, tier, champion_name, team_position, account_id, \
            fetched_at, queue_id, champion_id, team_id, kills, deaths, assists, \
            champion_level, gold_earned, damage_to_champions, item0, item1, item2, item3, \
            item4, item5, item6, summoner1_id, summoner2_id, perk_keystone, \
            perk_primary_style, perk_sub_style, win, perk_primary_ids, perk_sub_ids, \
            perk_shard_ids) \
         SELECT ",
    );

    builder.push_bind(&record.match_id);
    builder.push(", ");
    builder.push_bind(&record.patch);
    builder.push(", ");
    builder.push_bind(&record.platform);
    builder.push(", a.tier, n.champion_name, n.team_position, a.id, ");
    builder.push_bind(record.fetched_at);
    builder.push(
        ", n.queue_id, n.champion_id, n.team_id, n.kills, n.deaths, n.assists, \
         n.champion_level, n.gold_earned, n.damage_to_champions, n.item0, n.item1, n.item2, \
         n.item3, n.item4, n.item5, n.item6, n.summoner1_id, n.summoner2_id, n.perk_keystone, \
         n.perk_primary_style, n.perk_sub_style, n.win, n.perk_primary_ids, n.perk_sub_ids, \
         n.perk_shard_ids \
         FROM new_rows n \
         JOIN account a ON a.puuid = n.puuid \
         ON CONFLICT DO NOTHING",
    );

    builder.build().execute(&mut **transaction).await?;

    Ok(())
}

async fn insert_timelines(
    transaction: &mut Transaction,
    records: &[ParticipantTimelineRecord],
    now: i64,
) -> Result<(), StoreError> {
    assert!(!records.is_empty(), "timeline records must not be empty");
    assert!(
        records.len() <= PARTICIPANTS_PER_MATCH_MAX,
        "too many timeline records for one insert"
    );
    assert!(now > 0, "now must be positive");

    let mut builder = sqlx::QueryBuilder::<sqlx::Postgres>::new(
        "WITH new_rows (match_id, puuid, patch, queue_id, champion_id, team_position, \
                        skill_max_order, boots, win, skill_order, skill_sequence, item_order, \
                        item_start, item_core) \
         AS (",
    );

    builder.push_values(records, |mut row, record| {
        row.push_bind(&record.match_id)
            .push_bind(&record.puuid)
            .push_bind(&record.patch)
            .push_bind(record.queue_id)
            .push_bind(record.champion_id)
            .push_bind(&record.team_position)
            .push_bind(&record.skill_max_order)
            .push_bind(record.boots)
            .push_bind(record.win)
            .push_bind(&record.skill_order)
            .push_bind(&record.skill_sequence)
            .push_bind(&record.item_order)
            .push_bind(&record.item_start)
            .push_bind(&record.item_core);
    });

    // The join resolves surrogate ids and crawl-time tiers; every timeline
    // puuid was upserted into account by store_match before the timeline
    // fetch, so the inner join drops nothing.
    builder.push(
        ") INSERT INTO participant_timeline \
           (match_id, patch, tier, team_position, skill_max_order, account_id, fetched_at, \
            queue_id, champion_id, boots, win, skill_order, skill_sequence, item_order, \
            item_start, item_core) \
         SELECT n.match_id, n.patch, a.tier, n.team_position, n.skill_max_order, a.id, ",
    );

    builder.push_bind(now);
    builder.push(
        ", n.queue_id, n.champion_id, n.boots, n.win, n.skill_order, n.skill_sequence, \
         n.item_order, n.item_start, n.item_core \
         FROM new_rows n \
         JOIN account a ON a.puuid = n.puuid \
         ON CONFLICT DO NOTHING",
    );

    builder.build().execute(&mut **transaction).await?;

    Ok(())
}

async fn upsert_queue_catalog(
    transaction: &mut Transaction,
    record: &MatchRecord,
) -> Result<(), StoreError> {
    sqlx::query(
        "INSERT INTO queue_catalog (queue_id, game_mode, mutators, games, first_seen, last_seen) \
         VALUES ($1, $2, $3, 1, $4, $5) \
         ON CONFLICT (queue_id, game_mode, mutators) \
         DO UPDATE SET games = queue_catalog.games + 1, last_seen = EXCLUDED.last_seen",
    )
    .bind(record.queue_id)
    .bind(&record.game_mode)
    .bind(&record.game_mutators)
    .bind(record.fetched_at)
    .bind(record.fetched_at)
    .execute(&mut **transaction)
    .await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::patch_partition_suffix;

    #[test]
    fn patch_suffix_maps_dot_to_underscore() {
        assert_eq!(patch_partition_suffix("15.14"), "15_14");
        assert_eq!(patch_partition_suffix("15.9"), "15_9");
        assert_eq!(patch_partition_suffix("2025.1"), "2025_1");
    }

    #[test]
    #[should_panic(expected = "patch major must be digits")]
    fn patch_suffix_rejects_non_digits() {
        let _ = patch_partition_suffix("15a.14");
    }

    #[test]
    #[should_panic(expected = "patch major too long")]
    fn patch_suffix_rejects_injection_shaped_input() {
        let _ = patch_partition_suffix("evil'); DROP TABLE match_record; --.1");
    }

    #[test]
    #[should_panic(expected = "patch must be major.minor")]
    fn patch_suffix_rejects_missing_dot() {
        let _ = patch_partition_suffix("1514");
    }
}
