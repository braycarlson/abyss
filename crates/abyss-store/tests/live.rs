// End-to-end store verification against a real PostgreSQL instance. Runs only
// when ABYSS_TEST_DATABASE_URL is set; point it at a throwaway database, the
// test migrates and mutates it.

use abyss_store::{
    AGGREGATE_LAG_MS, MatchRecord, PairFilter, ParticipantRecord, ParticipantTimelineRecord, Store,
};

const PATCH: &str = "99.1";
const QUEUE_ID: i32 = 420;
const PLATFORM: &str = "NA1";
const PRIORITY: i32 = 0;

fn now_ms() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock before epoch")
            .as_millis(),
    )
    .expect("timestamp overflows i64")
}

fn match_record(match_id: &str, fetched_at: i64) -> MatchRecord {
    MatchRecord {
        match_id: match_id.to_string(),
        platform: PLATFORM.to_string(),
        patch: PATCH.to_string(),
        queue_id: QUEUE_ID,
        game_mode: "CLASSIC".to_string(),
        game_mutators: String::new(),
        game_version: "99.1.1.1".to_string(),
        game_creation: fetched_at - 1_800_000,
        game_duration: 1_800,
        fetched_at,
        raw_json: "{}".to_string(),
    }
}

fn participant(
    match_id: &str,
    puuid: &str,
    champion_id: i32,
    team_id: i32,
    team_position: &str,
    win: bool,
) -> ParticipantRecord {
    ParticipantRecord {
        match_id: match_id.to_string(),
        puuid: puuid.to_string(),
        patch: PATCH.to_string(),
        queue_id: QUEUE_ID,
        champion_id,
        champion_name: format!("champion-{champion_id}"),
        team_id,
        team_position: team_position.to_string(),
        win,
        kills: 5,
        deaths: 3,
        assists: 7,
        champion_level: 18,
        gold_earned: 12_000,
        damage_to_champions: 25_000,
        item0: 1001,
        item1: 3006,
        item2: 0,
        item3: 0,
        item4: 0,
        item5: 0,
        item6: 3340,
        summoner1_id: 4,
        summoner2_id: 12,
        perk_keystone: 8005,
        perk_primary_style: 8000,
        perk_sub_style: 8100,
        perk_primary_ids: vec![8005, 9111, 9104, 8014],
        perk_sub_ids: vec![8135, 8134],
        perk_shard_ids: vec![5005, 5008, 5001],
    }
}

fn timeline(match_id: &str, puuid: &str, champion_id: i32) -> ParticipantTimelineRecord {
    ParticipantTimelineRecord {
        match_id: match_id.to_string(),
        puuid: puuid.to_string(),
        patch: PATCH.to_string(),
        queue_id: QUEUE_ID,
        champion_id,
        team_position: "TOP".to_string(),
        win: true,
        skill_order: vec![1, 2, 3, 1, 1, 4],
        skill_max_order: "Q>W>E".to_string(),
        skill_sequence: vec![1, 2, 3, 1, 1, 4],
        item_order: vec![1001, 3006, 3340],
        item_start: vec![1001, 3340],
        item_core: vec![3006],
        boots: 3006,
    }
}

#[tokio::test]
async fn store_round_trip() {
    let Ok(url) = std::env::var("ABYSS_TEST_DATABASE_URL") else {
        eprintln!("ABYSS_TEST_DATABASE_URL unset; skipping live store test");

        return;
    };

    let store = Store::connect_and_migrate(&url)
        .await
        .expect("connect and migrate");

    seed_and_rebuild(&store).await;
    verify_rollup_reads(&store).await;
    verify_incremental(&store).await;
    verify_player_paths_and_deletion(&store).await;
}

async fn seed_and_rebuild(store: &Store) {
    let base = now_ms() - 10 * AGGREGATE_LAG_MS;

    // Match one lands before any rank is known: both participants must be
    // stored under the empty tier.
    let first = match_record("NA1_9000000001", base);

    let first_participants = vec![
        participant("NA1_9000000001", "puuid-live-a", 266, 100, "TOP", true),
        participant("NA1_9000000001", "NA1_9000000001-b", 103, 200, "TOP", false),
    ];

    store
        .store_match(&first, &first_participants, PRIORITY)
        .await
        .expect("store first match");

    store
        .store_timeline(&[timeline("NA1_9000000001", "puuid-live-a", 266)], base)
        .await
        .expect("store timeline");

    // The player ranks up; the next match must freeze GOLD onto its rows
    // while the first match keeps the empty tier.
    store
        .set_account_tier("puuid-live-a", "GOLD", base)
        .await
        .expect("set tier");

    let second = match_record("NA1_9000000002", base + 1_000);

    let second_participants = vec![
        participant("NA1_9000000002", "puuid-live-a", 266, 100, "TOP", false),
        participant("NA1_9000000002", "NA1_9000000001-b", 103, 200, "TOP", true),
    ];

    store
        .store_match(&second, &second_participants, PRIORITY)
        .await
        .expect("store second match");

    store
        .rebuild_statistics(now_ms(), Some(PATCH))
        .await
        .expect("full rebuild");
}

async fn verify_rollup_reads(store: &Store) {
    let all_tiers: Vec<String> = Vec::new();

    let statistics = store
        .champion_statistics(PATCH, QUEUE_ID, "", &all_tiers, None)
        .await
        .expect("champion statistics");

    let aatrox = statistics
        .iter()
        .find(|stat| stat.champion_id == 266)
        .expect("aatrox aggregated");

    assert_eq!(aatrox.games, 2);
    assert_eq!(aatrox.wins, 1);

    let gold = vec!["GOLD".to_string()];

    let gold_stats = store
        .champion_statistics(PATCH, QUEUE_ID, "", &gold, None)
        .await
        .expect("gold champion statistics");

    let gold_aatrox = gold_stats
        .iter()
        .find(|stat| stat.champion_id == 266)
        .expect("gold rows aggregated");

    assert_eq!(gold_aatrox.games, 1, "only the post-rank match is GOLD");

    let totals = store
        .segment_totals(PATCH, QUEUE_ID, "", &gold)
        .await
        .expect("segment totals");

    assert_eq!(totals.matches, 2);
    assert_eq!(totals.participants, 4);
    assert_eq!(totals.participants_segment, 1);

    let matchups = store
        .champion_matchups(
            PATCH,
            QUEUE_ID,
            266,
            PairFilter {
                tiers: &all_tiers,
                team_position: "TOP",
                games_min: 1,
                limit: 10,
            },
        )
        .await
        .expect("matchups");

    assert_eq!(matchups.len(), 1);
    assert_eq!(matchups[0].id, 103);
    assert_eq!(matchups[0].games, 2);
    assert_eq!(matchups[0].wins, 1);

    let builds = store
        .champion_item_starts(PATCH, QUEUE_ID, 266, &all_tiers, "", 10)
        .await
        .expect("item starts");

    assert_eq!(builds.len(), 1);
    assert_eq!(builds[0].ids, vec![1001, 3340]);
}

async fn verify_incremental(store: &Store) {
    let all_tiers: Vec<String> = Vec::new();

    // Incremental pass: a third match lands just past the watermark and must
    // fold into the existing sums without a rebuild.
    let third = match_record("NA1_9000000003", now_ms() - AGGREGATE_LAG_MS + 1);

    let third_participants = vec![
        participant("NA1_9000000003", "puuid-live-a", 266, 100, "TOP", true),
        participant("NA1_9000000003", "NA1_9000000001-b", 103, 200, "TOP", false),
    ];

    store
        .store_match(&third, &third_participants, PRIORITY)
        .await
        .expect("store third match");

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let aggregated = store
        .aggregate_incremental(now_ms())
        .await
        .expect("incremental aggregate");

    assert!(
        aggregated.contains(&PATCH.to_string()),
        "incremental pass must pick up the new match"
    );

    let statistics = store
        .champion_statistics(PATCH, QUEUE_ID, "", &all_tiers, None)
        .await
        .expect("champion statistics after incremental");

    let aatrox = statistics
        .iter()
        .find(|stat| stat.champion_id == 266)
        .expect("aatrox still aggregated");

    assert_eq!(aatrox.games, 3, "incremental adds instead of recomputing");
    assert_eq!(aatrox.wins, 2);

    // A second incremental pass with nothing new must not double count.
    let aggregated = store
        .aggregate_incremental(now_ms())
        .await
        .expect("idle incremental aggregate");

    assert!(aggregated.is_empty(), "no new matches, no work");
}

async fn verify_player_paths_and_deletion(store: &Store) {
    let profile = store
        .player_champion_statistics("puuid-live-a", 10)
        .await
        .expect("player champions");

    assert_eq!(profile.len(), 1);
    assert_eq!(profile[0].games, 3);

    let participants = store
        .match_participants("NA1_9000000002")
        .await
        .expect("match participants");

    assert_eq!(participants.len(), 2);
    assert!(
        participants
            .iter()
            .any(|row| row.puuid == "puuid-live-a" && row.tier == "GOLD")
    );

    // The data-deletion recipe removes every player-scoped row.
    let deleted = store
        .delete_player_data("puuid-live-a")
        .await
        .expect("delete player data");

    assert_eq!(deleted, 5, "3 participant + 1 timeline + 1 account row");

    let profile = store
        .player_champion_statistics("puuid-live-a", 10)
        .await
        .expect("player champions after deletion");

    assert!(profile.is_empty(), "deleted player must have no rows");
}
