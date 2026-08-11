use crate::error::StoreError;
use crate::store::Transaction;

// Matches committed within the lag of "now" may still have in-flight
// siblings (a store_match transaction runs for milliseconds, the lag is
// sixty seconds), so an incremental pass only folds in rows with
// fetched_at <= now - lag and leaves the tail for the next tick.
pub const AGGREGATE_LAG_MS: i64 = 60_000;

pub(crate) const ROLLUP_TABLES: [&str; 16] = [
    "champion_statistic",
    "queue_totals",
    "participant_totals",
    "item_statistic",
    "keystone_statistic",
    "spell_pair_statistic",
    "rune_style_statistic",
    "rune_page_statistic",
    "skill_order_statistic",
    "item_start_statistic",
    "item_core_statistic",
    "boot_statistic",
    "skill_sequence_statistic",
    "matchup_statistic",
    "synergy_statistic",
    "aggregate_state",
];

// Every rollup is a sum over per-match facts, so one INSERT .. SELECT ..
// ON CONFLICT DO UPDATE serves both paths: a full rebuild runs it over the
// whole patch after a clear (no conflicts fire), an incremental pass runs it
// over a fetched_at window and the conflicts add the new sums onto the old.
pub(crate) async fn upsert_all(
    transaction: &mut Transaction,
    now: i64,
    patch: &str,
    window: Option<(i64, i64)>,
) -> Result<(), StoreError> {
    assert!(!patch.is_empty(), "patch must not be empty");

    if let Some((lower, upper)) = window {
        assert!(lower < upper, "window must not be empty");
    }

    upsert_champion_statistic(transaction, now, patch, window).await?;
    upsert_queue_totals(transaction, now, patch, window).await?;
    upsert_participant_totals(transaction, now, patch, window).await?;
    upsert_item_statistic(transaction, now, patch, window).await?;
    upsert_keystone_statistic(transaction, now, patch, window).await?;
    upsert_spell_pair_statistic(transaction, now, patch, window).await?;
    upsert_rune_style_statistic(transaction, now, patch, window).await?;
    upsert_rune_page_statistic(transaction, now, patch, window).await?;
    upsert_skill_order_statistic(transaction, now, patch, window).await?;
    upsert_item_start_statistic(transaction, now, patch, window).await?;
    upsert_item_core_statistic(transaction, now, patch, window).await?;
    upsert_boot_statistic(transaction, now, patch, window).await?;
    upsert_skill_sequence_statistic(transaction, now, patch, window).await?;
    upsert_matchup_statistic(transaction, now, patch, window).await?;
    upsert_synergy_statistic(transaction, now, patch, window).await?;

    Ok(())
}

pub(crate) async fn set_watermark(
    transaction: &mut Transaction,
    patch: &str,
    watermark_ms: i64,
) -> Result<(), StoreError> {
    assert!(!patch.is_empty(), "patch must not be empty");
    assert!(watermark_ms >= 0, "watermark must not be negative");

    sqlx::query(
        "INSERT INTO aggregate_state (patch, watermark_ms) VALUES ($1, $2) \
         ON CONFLICT (patch) DO UPDATE SET watermark_ms = EXCLUDED.watermark_ms",
    )
    .bind(patch)
    .bind(watermark_ms)
    .execute(&mut **transaction)
    .await?;

    Ok(())
}

pub(crate) async fn clear_rollups(
    transaction: &mut Transaction,
    patch: Option<&str>,
) -> Result<(), StoreError> {
    for table in ROLLUP_TABLES {
        let sql = match patch {
            Some(_) => format!("DELETE FROM {table} WHERE patch = $1"),
            None => format!("DELETE FROM {table}"),
        };

        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));

        if let Some(patch) = patch {
            query = query.bind(patch);
        }

        query.execute(&mut **transaction).await?;
    }

    Ok(())
}

// Binds are fixed across every statement: $1 = computed_at, $2 = patch, and
// $3/$4 = the fetched_at window when one applies. `column` is the qualified
// fetched_at column of the fact table being scanned.
async fn execute_upsert(
    transaction: &mut Transaction,
    sql: String,
    now: i64,
    patch: &str,
    window: Option<(i64, i64)>,
) -> Result<(), StoreError> {
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(now).bind(patch);

    if let Some((lower, upper)) = window {
        query = query.bind(lower).bind(upper);
    }

    query.execute(&mut **transaction).await?;

    Ok(())
}

fn window_clause(window: Option<(i64, i64)>, column: &str) -> String {
    match window {
        Some(_) => format!(" AND {column} > $3 AND {column} <= $4"),
        None => String::new(),
    }
}

async fn upsert_champion_statistic(
    transaction: &mut Transaction,
    now: i64,
    patch: &str,
    window: Option<(i64, i64)>,
) -> Result<(), StoreError> {
    let filter = window_clause(window, "fetched_at");

    let sql = format!(
        "INSERT INTO champion_statistic \
         (patch, queue_id, platform, tier, team_position, champion_id, champion_name, \
          games, wins, kills_sum, deaths_sum, assists_sum, damage_sum, gold_sum, computed_at) \
         SELECT patch, queue_id, platform, tier, team_position, champion_id, \
                MAX(champion_name), COUNT(*), COUNT(*) FILTER (WHERE win), \
                SUM(kills)::bigint, SUM(deaths)::bigint, SUM(assists)::bigint, \
                SUM(damage_to_champions)::bigint, SUM(gold_earned)::bigint, $1 \
         FROM participant \
         WHERE patch = $2{filter} \
         GROUP BY patch, queue_id, platform, tier, team_position, champion_id \
         ON CONFLICT (patch, queue_id, platform, tier, team_position, champion_id) \
         DO UPDATE SET \
            champion_name = EXCLUDED.champion_name, \
            games = champion_statistic.games + EXCLUDED.games, \
            wins = champion_statistic.wins + EXCLUDED.wins, \
            kills_sum = champion_statistic.kills_sum + EXCLUDED.kills_sum, \
            deaths_sum = champion_statistic.deaths_sum + EXCLUDED.deaths_sum, \
            assists_sum = champion_statistic.assists_sum + EXCLUDED.assists_sum, \
            damage_sum = champion_statistic.damage_sum + EXCLUDED.damage_sum, \
            gold_sum = champion_statistic.gold_sum + EXCLUDED.gold_sum, \
            computed_at = EXCLUDED.computed_at"
    );

    execute_upsert(transaction, sql, now, patch, window).await
}

async fn upsert_queue_totals(
    transaction: &mut Transaction,
    now: i64,
    patch: &str,
    window: Option<(i64, i64)>,
) -> Result<(), StoreError> {
    let filter = window_clause(window, "fetched_at");

    let sql = format!(
        "INSERT INTO queue_totals (patch, queue_id, platform, games, computed_at) \
         SELECT patch, queue_id, platform, COUNT(*), $1 \
         FROM match_record \
         WHERE patch = $2{filter} \
         GROUP BY patch, queue_id, platform \
         ON CONFLICT (patch, queue_id, platform) DO UPDATE SET \
            games = queue_totals.games + EXCLUDED.games, \
            computed_at = EXCLUDED.computed_at"
    );

    execute_upsert(transaction, sql, now, patch, window).await
}

async fn upsert_participant_totals(
    transaction: &mut Transaction,
    now: i64,
    patch: &str,
    window: Option<(i64, i64)>,
) -> Result<(), StoreError> {
    let filter = window_clause(window, "fetched_at");

    let sql = format!(
        "INSERT INTO participant_totals \
         (patch, queue_id, platform, tier, participants, computed_at) \
         SELECT patch, queue_id, platform, tier, COUNT(*), $1 \
         FROM participant \
         WHERE patch = $2{filter} \
         GROUP BY patch, queue_id, platform, tier \
         ON CONFLICT (patch, queue_id, platform, tier) DO UPDATE SET \
            participants = participant_totals.participants + EXCLUDED.participants, \
            computed_at = EXCLUDED.computed_at"
    );

    execute_upsert(transaction, sql, now, patch, window).await
}

async fn upsert_item_statistic(
    transaction: &mut Transaction,
    now: i64,
    patch: &str,
    window: Option<(i64, i64)>,
) -> Result<(), StoreError> {
    let filter = window_clause(window, "p.fetched_at");

    let sql = format!(
        "INSERT INTO item_statistic \
         (patch, queue_id, champion_id, tier, team_position, item_id, games, wins, computed_at) \
         SELECT p.patch, p.queue_id, p.champion_id, p.tier, p.team_position, v.item, \
                COUNT(*), COUNT(*) FILTER (WHERE p.win), $1 \
         FROM participant p, \
              LATERAL (VALUES (p.item0), (p.item1), (p.item2), (p.item3), (p.item4), \
                              (p.item5), (p.item6)) AS v(item) \
         WHERE p.patch = $2 AND v.item <> 0{filter} \
         GROUP BY p.patch, p.queue_id, p.champion_id, p.tier, p.team_position, v.item \
         ON CONFLICT (patch, queue_id, champion_id, tier, team_position, item_id) \
         DO UPDATE SET \
            games = item_statistic.games + EXCLUDED.games, \
            wins = item_statistic.wins + EXCLUDED.wins, \
            computed_at = EXCLUDED.computed_at"
    );

    execute_upsert(transaction, sql, now, patch, window).await
}

async fn upsert_keystone_statistic(
    transaction: &mut Transaction,
    now: i64,
    patch: &str,
    window: Option<(i64, i64)>,
) -> Result<(), StoreError> {
    let filter = window_clause(window, "fetched_at");

    let sql = format!(
        "INSERT INTO keystone_statistic \
         (patch, queue_id, champion_id, tier, team_position, perk_keystone, \
          games, wins, computed_at) \
         SELECT patch, queue_id, champion_id, tier, team_position, perk_keystone, \
                COUNT(*), COUNT(*) FILTER (WHERE win), $1 \
         FROM participant \
         WHERE patch = $2 AND perk_keystone <> 0{filter} \
         GROUP BY patch, queue_id, champion_id, tier, team_position, perk_keystone \
         ON CONFLICT (patch, queue_id, champion_id, tier, team_position, perk_keystone) \
         DO UPDATE SET \
            games = keystone_statistic.games + EXCLUDED.games, \
            wins = keystone_statistic.wins + EXCLUDED.wins, \
            computed_at = EXCLUDED.computed_at"
    );

    execute_upsert(transaction, sql, now, patch, window).await
}

async fn upsert_spell_pair_statistic(
    transaction: &mut Transaction,
    now: i64,
    patch: &str,
    window: Option<(i64, i64)>,
) -> Result<(), StoreError> {
    let filter = window_clause(window, "fetched_at");

    let sql = format!(
        "INSERT INTO spell_pair_statistic \
         (patch, queue_id, champion_id, tier, team_position, spell_a, spell_b, \
          games, wins, computed_at) \
         SELECT patch, queue_id, champion_id, tier, team_position, \
                LEAST(summoner1_id, summoner2_id), GREATEST(summoner1_id, summoner2_id), \
                COUNT(*), COUNT(*) FILTER (WHERE win), $1 \
         FROM participant \
         WHERE patch = $2 AND summoner1_id <> 0 AND summoner2_id <> 0{filter} \
         GROUP BY patch, queue_id, champion_id, tier, team_position, \
                  LEAST(summoner1_id, summoner2_id), GREATEST(summoner1_id, summoner2_id) \
         ON CONFLICT (patch, queue_id, champion_id, tier, team_position, spell_a, spell_b) \
         DO UPDATE SET \
            games = spell_pair_statistic.games + EXCLUDED.games, \
            wins = spell_pair_statistic.wins + EXCLUDED.wins, \
            computed_at = EXCLUDED.computed_at"
    );

    execute_upsert(transaction, sql, now, patch, window).await
}

async fn upsert_rune_style_statistic(
    transaction: &mut Transaction,
    now: i64,
    patch: &str,
    window: Option<(i64, i64)>,
) -> Result<(), StoreError> {
    let filter = window_clause(window, "fetched_at");

    let sql = format!(
        "INSERT INTO rune_style_statistic \
         (patch, queue_id, champion_id, tier, team_position, primary_style, sub_style, \
          games, wins, computed_at) \
         SELECT patch, queue_id, champion_id, tier, team_position, \
                perk_primary_style, perk_sub_style, \
                COUNT(*), COUNT(*) FILTER (WHERE win), $1 \
         FROM participant \
         WHERE patch = $2 AND perk_primary_style <> 0{filter} \
         GROUP BY patch, queue_id, champion_id, tier, team_position, \
                  perk_primary_style, perk_sub_style \
         ON CONFLICT (patch, queue_id, champion_id, tier, team_position, \
                      primary_style, sub_style) \
         DO UPDATE SET \
            games = rune_style_statistic.games + EXCLUDED.games, \
            wins = rune_style_statistic.wins + EXCLUDED.wins, \
            computed_at = EXCLUDED.computed_at"
    );

    execute_upsert(transaction, sql, now, patch, window).await
}

async fn upsert_rune_page_statistic(
    transaction: &mut Transaction,
    now: i64,
    patch: &str,
    window: Option<(i64, i64)>,
) -> Result<(), StoreError> {
    let filter = window_clause(window, "fetched_at");

    let sql = format!(
        "INSERT INTO rune_page_statistic \
         (patch, queue_id, champion_id, tier, team_position, perk_primary_ids, \
          perk_sub_ids, perk_shard_ids, perk_primary_style, perk_sub_style, \
          games, wins, computed_at) \
         SELECT patch, queue_id, champion_id, tier, team_position, perk_primary_ids, \
                perk_sub_ids, perk_shard_ids, MIN(perk_primary_style), MIN(perk_sub_style), \
                COUNT(*), COUNT(*) FILTER (WHERE win), $1 \
         FROM participant \
         WHERE patch = $2 AND cardinality(perk_primary_ids) > 0{filter} \
         GROUP BY patch, queue_id, champion_id, tier, team_position, perk_primary_ids, \
                  perk_sub_ids, perk_shard_ids \
         ON CONFLICT (patch, queue_id, champion_id, tier, team_position, \
                      perk_primary_ids, perk_sub_ids, perk_shard_ids) \
         DO UPDATE SET \
            games = rune_page_statistic.games + EXCLUDED.games, \
            wins = rune_page_statistic.wins + EXCLUDED.wins, \
            computed_at = EXCLUDED.computed_at"
    );

    execute_upsert(transaction, sql, now, patch, window).await
}

async fn upsert_skill_order_statistic(
    transaction: &mut Transaction,
    now: i64,
    patch: &str,
    window: Option<(i64, i64)>,
) -> Result<(), StoreError> {
    let filter = window_clause(window, "fetched_at");

    let sql = format!(
        "INSERT INTO skill_order_statistic \
         (patch, queue_id, champion_id, tier, team_position, skill_max_order, \
          games, wins, computed_at) \
         SELECT patch, queue_id, champion_id, tier, team_position, skill_max_order, \
                COUNT(*), COUNT(*) FILTER (WHERE win), $1 \
         FROM participant_timeline \
         WHERE patch = $2 AND skill_max_order <> ''{filter} \
         GROUP BY patch, queue_id, champion_id, tier, team_position, skill_max_order \
         ON CONFLICT (patch, queue_id, champion_id, tier, team_position, skill_max_order) \
         DO UPDATE SET \
            games = skill_order_statistic.games + EXCLUDED.games, \
            wins = skill_order_statistic.wins + EXCLUDED.wins, \
            computed_at = EXCLUDED.computed_at"
    );

    execute_upsert(transaction, sql, now, patch, window).await
}

async fn upsert_item_start_statistic(
    transaction: &mut Transaction,
    now: i64,
    patch: &str,
    window: Option<(i64, i64)>,
) -> Result<(), StoreError> {
    let filter = window_clause(window, "fetched_at");

    let sql = format!(
        "INSERT INTO item_start_statistic \
         (patch, queue_id, champion_id, tier, team_position, item_start, \
          games, wins, computed_at) \
         SELECT patch, queue_id, champion_id, tier, team_position, item_start, \
                COUNT(*), COUNT(*) FILTER (WHERE win), $1 \
         FROM participant_timeline \
         WHERE patch = $2 AND cardinality(item_start) > 0{filter} \
         GROUP BY patch, queue_id, champion_id, tier, team_position, item_start \
         ON CONFLICT (patch, queue_id, champion_id, tier, team_position, item_start) \
         DO UPDATE SET \
            games = item_start_statistic.games + EXCLUDED.games, \
            wins = item_start_statistic.wins + EXCLUDED.wins, \
            computed_at = EXCLUDED.computed_at"
    );

    execute_upsert(transaction, sql, now, patch, window).await
}

async fn upsert_item_core_statistic(
    transaction: &mut Transaction,
    now: i64,
    patch: &str,
    window: Option<(i64, i64)>,
) -> Result<(), StoreError> {
    let filter = window_clause(window, "fetched_at");

    let sql = format!(
        "INSERT INTO item_core_statistic \
         (patch, queue_id, champion_id, tier, team_position, item_core, \
          games, wins, computed_at) \
         SELECT patch, queue_id, champion_id, tier, team_position, item_core, \
                COUNT(*), COUNT(*) FILTER (WHERE win), $1 \
         FROM participant_timeline \
         WHERE patch = $2 AND cardinality(item_core) > 0{filter} \
         GROUP BY patch, queue_id, champion_id, tier, team_position, item_core \
         ON CONFLICT (patch, queue_id, champion_id, tier, team_position, item_core) \
         DO UPDATE SET \
            games = item_core_statistic.games + EXCLUDED.games, \
            wins = item_core_statistic.wins + EXCLUDED.wins, \
            computed_at = EXCLUDED.computed_at"
    );

    execute_upsert(transaction, sql, now, patch, window).await
}

async fn upsert_boot_statistic(
    transaction: &mut Transaction,
    now: i64,
    patch: &str,
    window: Option<(i64, i64)>,
) -> Result<(), StoreError> {
    let filter = window_clause(window, "fetched_at");

    let sql = format!(
        "INSERT INTO boot_statistic \
         (patch, queue_id, champion_id, tier, team_position, boots, games, wins, computed_at) \
         SELECT patch, queue_id, champion_id, tier, team_position, boots, \
                COUNT(*), COUNT(*) FILTER (WHERE win), $1 \
         FROM participant_timeline \
         WHERE patch = $2 AND boots <> 0{filter} \
         GROUP BY patch, queue_id, champion_id, tier, team_position, boots \
         ON CONFLICT (patch, queue_id, champion_id, tier, team_position, boots) \
         DO UPDATE SET \
            games = boot_statistic.games + EXCLUDED.games, \
            wins = boot_statistic.wins + EXCLUDED.wins, \
            computed_at = EXCLUDED.computed_at"
    );

    execute_upsert(transaction, sql, now, patch, window).await
}

async fn upsert_skill_sequence_statistic(
    transaction: &mut Transaction,
    now: i64,
    patch: &str,
    window: Option<(i64, i64)>,
) -> Result<(), StoreError> {
    let filter = window_clause(window, "fetched_at");

    let sql = format!(
        "INSERT INTO skill_sequence_statistic \
         (patch, queue_id, champion_id, tier, team_position, skill_sequence, \
          games, wins, computed_at) \
         SELECT patch, queue_id, champion_id, tier, team_position, skill_sequence, \
                COUNT(*), COUNT(*) FILTER (WHERE win), $1 \
         FROM participant_timeline \
         WHERE patch = $2 AND cardinality(skill_sequence) > 0{filter} \
         GROUP BY patch, queue_id, champion_id, tier, team_position, skill_sequence \
         ON CONFLICT (patch, queue_id, champion_id, tier, team_position, skill_sequence) \
         DO UPDATE SET \
            games = skill_sequence_statistic.games + EXCLUDED.games, \
            wins = skill_sequence_statistic.wins + EXCLUDED.wins, \
            computed_at = EXCLUDED.computed_at"
    );

    execute_upsert(transaction, sql, now, patch, window).await
}

// Role-bearing rows pair lane opponents (the same team_position on the enemy
// team); roleless rows pair every enemy under the empty position.
async fn upsert_matchup_statistic(
    transaction: &mut Transaction,
    now: i64,
    patch: &str,
    window: Option<(i64, i64)>,
) -> Result<(), StoreError> {
    let filter = window_clause(window, "a.fetched_at");

    let sql = format!(
        "INSERT INTO matchup_statistic \
         (patch, queue_id, champion_id, tier, team_position, opponent_id, \
          games, wins, computed_at) \
         SELECT a.patch, a.queue_id, a.champion_id, a.tier, a.team_position, b.champion_id, \
                COUNT(*), COUNT(*) FILTER (WHERE a.win), $1 \
         FROM participant a \
         JOIN participant b ON b.match_id = a.match_id AND b.patch = a.patch \
                           AND b.team_id <> a.team_id \
                           AND (a.team_position = '' OR b.team_position = a.team_position) \
         WHERE a.patch = $2{filter} \
         GROUP BY a.patch, a.queue_id, a.champion_id, a.tier, a.team_position, b.champion_id \
         ON CONFLICT (patch, queue_id, champion_id, tier, team_position, opponent_id) \
         DO UPDATE SET \
            games = matchup_statistic.games + EXCLUDED.games, \
            wins = matchup_statistic.wins + EXCLUDED.wins, \
            computed_at = EXCLUDED.computed_at"
    );

    execute_upsert(transaction, sql, now, patch, window).await
}

async fn upsert_synergy_statistic(
    transaction: &mut Transaction,
    now: i64,
    patch: &str,
    window: Option<(i64, i64)>,
) -> Result<(), StoreError> {
    let filter = window_clause(window, "a.fetched_at");

    let sql = format!(
        "INSERT INTO synergy_statistic \
         (patch, queue_id, champion_id, tier, team_position, ally_id, \
          games, wins, computed_at) \
         SELECT a.patch, a.queue_id, a.champion_id, a.tier, a.team_position, b.champion_id, \
                COUNT(*), COUNT(*) FILTER (WHERE a.win), $1 \
         FROM participant a \
         JOIN participant b ON b.match_id = a.match_id AND b.patch = a.patch \
                           AND b.team_id = a.team_id AND b.account_id <> a.account_id \
         WHERE a.patch = $2{filter} \
         GROUP BY a.patch, a.queue_id, a.champion_id, a.tier, a.team_position, b.champion_id \
         ON CONFLICT (patch, queue_id, champion_id, tier, team_position, ally_id) \
         DO UPDATE SET \
            games = synergy_statistic.games + EXCLUDED.games, \
            wins = synergy_statistic.wins + EXCLUDED.wins, \
            computed_at = EXCLUDED.computed_at"
    );

    execute_upsert(transaction, sql, now, patch, window).await
}
