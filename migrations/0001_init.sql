-- Consolidated schema, reset from the pre-release migration history on
-- 2026-07-14. Requires a fresh database: drop and recreate before migrating
-- if a database from the old history exists.

-- ---------------------------------------------------------------------------
-- account: the breadth-first frontier of puuids to crawl and the only table
-- holding a personal identifier. A puuid is inserted once (the primary key
-- doubles as the seen set) and moves pending -> claimed -> done. Lower
-- priority is crawled sooner. crawled_at is stamped at claim time, so stale
-- claims from dead workers can be reaped back to pending. The surrogate id
-- keeps participant rows from repeating the 78-byte puuid; tier is the
-- solo-queue rank fetched at claim time via league-v4.
-- ---------------------------------------------------------------------------

CREATE TABLE account (
    puuid           TEXT   NOT NULL PRIMARY KEY,
    platform        TEXT   NOT NULL,
    tier            TEXT   NOT NULL DEFAULT '',
    id              BIGINT NOT NULL GENERATED ALWAYS AS IDENTITY,
    priority        INT    NOT NULL,
    status          TEXT   NOT NULL DEFAULT 'pending',
    discovered_at   BIGINT NOT NULL,
    crawled_at      BIGINT,
    tier_fetched_at BIGINT,
    CONSTRAINT account_id_unique UNIQUE (id)
);

-- Partial index over the pending frontier only: claimed and done rows never
-- pollute it. Platform trails the sort keys so the ordered claim scan filters
-- platforms in-index instead of via heap visits.
CREATE INDEX account_claim_pending
    ON account (priority, discovered_at, platform)
    WHERE status = 'pending';

-- Revisit sweep: done accounts whose last crawl is older than the TTL flip
-- back to pending so new games by known players are picked up.
CREATE INDEX account_revisit_done
    ON account (crawled_at)
    WHERE status = 'done';

-- ---------------------------------------------------------------------------
-- match_seen: the match dedup ledger. Insert-or-ignore on the primary key
-- answers "is this match new" without a separate seen set. Retriable fetch
-- failures (429 storms, transient 5xx, transport faults) keep rows 'pending'
-- so the recovery sweep retries them; attempts bounds the retries before the
-- row is skipped.
-- ---------------------------------------------------------------------------

CREATE TABLE match_seen (
    match_id      TEXT   NOT NULL PRIMARY KEY,
    platform      TEXT   NOT NULL,
    status        TEXT   NOT NULL DEFAULT 'pending',
    discovered_at BIGINT NOT NULL,
    attempts      INT    NOT NULL DEFAULT 0
);

-- Orphan recovery: matches marked seen but never fetched (crash between the
-- dedup insert and the fetch) are retried at startup and periodically.
CREATE INDEX match_seen_pending
    ON match_seen (discovered_at)
    WHERE status = 'pending';

-- ---------------------------------------------------------------------------
-- match_record: stored matches, LIST-partitioned by patch. Old patches stop
-- costing vacuum and rebuild time, and per-patch aggregation prunes to one
-- partition. The store creates partitions on first sight of a patch; there is
-- no DEFAULT partition, so a missed ensure fails the insert loudly. The raw
-- json is retained so participants can be re-derived if the flattened columns
-- ever change. Patch is game_version major.minor. Named match_record because
-- match is a reserved keyword in Postgres. raw_json is TOASTed with lz4,
-- which compresses and decompresses far faster than pglz.
-- ---------------------------------------------------------------------------

CREATE TABLE match_record (
    match_id      TEXT   NOT NULL,
    platform      TEXT   NOT NULL,
    patch         TEXT   NOT NULL,
    queue_id      INT    NOT NULL,
    game_mode     TEXT   NOT NULL,
    game_mutators TEXT   NOT NULL DEFAULT '',
    game_version  TEXT   NOT NULL,
    game_creation BIGINT NOT NULL,
    game_duration BIGINT NOT NULL,
    fetched_at    BIGINT NOT NULL,
    raw_json      TEXT   COMPRESSION lz4 NOT NULL,
    PRIMARY KEY (match_id, patch)
) PARTITION BY LIST (patch);

CREATE INDEX match_record_patch_queue ON match_record (patch, queue_id);

-- Incremental aggregation scans matches by fetch window inside one patch
-- partition; the recency probe uses the same index.
CREATE INDEX match_record_fetched_at ON match_record (fetched_at);

-- ---------------------------------------------------------------------------
-- participant: flattened participant rows, ten per stored match, feeding
-- aggregation. Keyed by the surrogate account id and stamped with platform
-- and the player's tier as known at crawl time (tier drift does not rewrite
-- history). fetched_at is denormalized from the match so incremental
-- aggregation never joins match_record. The item, spell, and rune columns are
-- the final build; skill order needs the timeline and is not captured here.
-- The perk arrays are the full rune page: primary-tree and sub-tree rune ids
-- in selection order plus the three stat shards as offense, flex, defense.
-- ---------------------------------------------------------------------------

CREATE TABLE participant (
    match_id            TEXT    NOT NULL,
    patch               TEXT    NOT NULL,
    platform            TEXT    NOT NULL,
    tier                TEXT    NOT NULL DEFAULT '',
    champion_name       TEXT    NOT NULL,
    team_position       TEXT    NOT NULL DEFAULT '',
    account_id          BIGINT  NOT NULL,
    fetched_at          BIGINT  NOT NULL,
    queue_id            INT     NOT NULL,
    champion_id         INT     NOT NULL,
    team_id             INT     NOT NULL,
    kills               INT     NOT NULL,
    deaths              INT     NOT NULL,
    assists             INT     NOT NULL,
    champion_level      INT     NOT NULL DEFAULT 0,
    gold_earned         INT     NOT NULL DEFAULT 0,
    damage_to_champions INT     NOT NULL DEFAULT 0,
    item0               INT     NOT NULL DEFAULT 0,
    item1               INT     NOT NULL DEFAULT 0,
    item2               INT     NOT NULL DEFAULT 0,
    item3               INT     NOT NULL DEFAULT 0,
    item4               INT     NOT NULL DEFAULT 0,
    item5               INT     NOT NULL DEFAULT 0,
    item6               INT     NOT NULL DEFAULT 0,
    summoner1_id        INT     NOT NULL DEFAULT 0,
    summoner2_id        INT     NOT NULL DEFAULT 0,
    perk_keystone       INT     NOT NULL DEFAULT 0,
    perk_primary_style  INT     NOT NULL DEFAULT 0,
    perk_sub_style      INT     NOT NULL DEFAULT 0,
    win                 BOOLEAN NOT NULL,
    perk_primary_ids    INT[]   NOT NULL DEFAULT '{}',
    perk_sub_ids        INT[]   NOT NULL DEFAULT '{}',
    perk_shard_ids      INT[]   NOT NULL DEFAULT '{}',
    PRIMARY KEY (match_id, account_id, patch)
) PARTITION BY LIST (patch);

CREATE INDEX participant_rollup ON participant (patch, queue_id, champion_id);
CREATE INDEX participant_account ON participant (account_id);

-- fetched_at is monotone with insert order, so BRIN stays tiny and the
-- incremental window scan touches only the pages of the new tail.
CREATE INDEX participant_fetched_at ON participant USING brin (fetched_at);

-- ---------------------------------------------------------------------------
-- participant_timeline: per-participant derived timeline, extracted from the
-- match-v5 timeline; the raw timeline is not retained. skill_max_order is the
-- maxed priority such as "Q>E>W"; item_start is the sorted starting
-- purchases, item_core the ordered completed items, boots the boots item id,
-- and skill_sequence the first several skill slots leveled. team_position and
-- tier land here so build rollups carry both dimensions without joining
-- participant. Populated only when timeline fetching is enabled.
-- ---------------------------------------------------------------------------

CREATE TABLE participant_timeline (
    match_id        TEXT    NOT NULL,
    patch           TEXT    NOT NULL,
    tier            TEXT    NOT NULL DEFAULT '',
    team_position   TEXT    NOT NULL DEFAULT '',
    skill_max_order TEXT    NOT NULL DEFAULT '',
    account_id      BIGINT  NOT NULL,
    fetched_at      BIGINT  NOT NULL,
    queue_id        INT     NOT NULL,
    champion_id     INT     NOT NULL,
    boots           INT     NOT NULL DEFAULT 0,
    win             BOOLEAN NOT NULL,
    skill_order     INT[]   NOT NULL DEFAULT '{}',
    skill_sequence  INT[]   NOT NULL DEFAULT '{}',
    item_order      INT[]   NOT NULL DEFAULT '{}',
    item_start      INT[]   NOT NULL DEFAULT '{}',
    item_core       INT[]   NOT NULL DEFAULT '{}',
    PRIMARY KEY (match_id, account_id, patch)
) PARTITION BY LIST (patch);

CREATE INDEX participant_timeline_rollup
    ON participant_timeline (patch, queue_id, champion_id);

CREATE INDEX participant_timeline_account ON participant_timeline (account_id);

CREATE INDEX participant_timeline_fetched_at
    ON participant_timeline USING brin (fetched_at);

-- ---------------------------------------------------------------------------
-- queue_catalog: empirically discovered queue and mode combinations. This is
-- how ARAM Mayhem, which has no published queue id, is identified: an
-- unfamiliar (queue_id, game_mode, mutators) tuple accrues games here.
-- ---------------------------------------------------------------------------

CREATE TABLE queue_catalog (
    queue_id   INT    NOT NULL,
    game_mode  TEXT   NOT NULL,
    mutators   TEXT   NOT NULL DEFAULT '',
    games      BIGINT NOT NULL,
    first_seen BIGINT NOT NULL,
    last_seen  BIGINT NOT NULL,
    PRIMARY KEY (queue_id, game_mode, mutators)
);

-- ---------------------------------------------------------------------------
-- Rollups: rebuilt or incrementally upserted by the aggregate step from
-- participant and participant_timeline. Rates are derived by readers from
-- these raw sums. tier rides every rollup; platform only where region
-- segmentation is a product surface (champion lists and totals). Build shapes
-- are global across regions by design: itemization does not vary enough by
-- region to justify a 16x key space, and raw rows can recompute a regional
-- cut later if that changes.
-- ---------------------------------------------------------------------------

CREATE TABLE champion_statistic (
    patch         TEXT   NOT NULL,
    platform      TEXT   NOT NULL,
    tier          TEXT   NOT NULL DEFAULT '',
    team_position TEXT   NOT NULL DEFAULT '',
    champion_name TEXT   NOT NULL,
    queue_id      INT    NOT NULL,
    champion_id   INT    NOT NULL,
    games         BIGINT NOT NULL,
    wins          BIGINT NOT NULL,
    kills_sum     BIGINT NOT NULL,
    deaths_sum    BIGINT NOT NULL,
    assists_sum   BIGINT NOT NULL,
    damage_sum    BIGINT NOT NULL,
    gold_sum      BIGINT NOT NULL,
    computed_at   BIGINT NOT NULL,
    PRIMARY KEY (patch, queue_id, platform, tier, team_position, champion_id)
);

-- Match counts per region; the exact pick-rate denominator when no tier
-- filter applies. A match has one platform but ten tiers, so tier lives in
-- participant_totals instead.
CREATE TABLE queue_totals (
    patch       TEXT   NOT NULL,
    platform    TEXT   NOT NULL,
    queue_id    INT    NOT NULL,
    games       BIGINT NOT NULL,
    computed_at BIGINT NOT NULL,
    PRIMARY KEY (patch, queue_id, platform)
);

-- Participant-slot counts per segment. Tier-filtered pick rates derive their
-- match-count denominator as participants / slots-per-match, with the slot
-- ratio taken from the unfiltered totals of the same patch and queue.
CREATE TABLE participant_totals (
    patch        TEXT   NOT NULL,
    platform     TEXT   NOT NULL,
    tier         TEXT   NOT NULL DEFAULT '',
    queue_id     INT    NOT NULL,
    participants BIGINT NOT NULL,
    computed_at  BIGINT NOT NULL,
    PRIMARY KEY (patch, queue_id, platform, tier)
);

CREATE TABLE item_statistic (
    patch         TEXT   NOT NULL,
    tier          TEXT   NOT NULL DEFAULT '',
    team_position TEXT   NOT NULL DEFAULT '',
    queue_id      INT    NOT NULL,
    champion_id   INT    NOT NULL,
    item_id       INT    NOT NULL,
    games         BIGINT NOT NULL,
    wins          BIGINT NOT NULL,
    computed_at   BIGINT NOT NULL,
    PRIMARY KEY (patch, queue_id, champion_id, tier, team_position, item_id)
);

CREATE TABLE keystone_statistic (
    patch         TEXT   NOT NULL,
    tier          TEXT   NOT NULL DEFAULT '',
    team_position TEXT   NOT NULL DEFAULT '',
    queue_id      INT    NOT NULL,
    champion_id   INT    NOT NULL,
    perk_keystone INT    NOT NULL,
    games         BIGINT NOT NULL,
    wins          BIGINT NOT NULL,
    computed_at   BIGINT NOT NULL,
    PRIMARY KEY (patch, queue_id, champion_id, tier, team_position, perk_keystone)
);

CREATE TABLE spell_pair_statistic (
    patch         TEXT   NOT NULL,
    tier          TEXT   NOT NULL DEFAULT '',
    team_position TEXT   NOT NULL DEFAULT '',
    queue_id      INT    NOT NULL,
    champion_id   INT    NOT NULL,
    spell_a       INT    NOT NULL,
    spell_b       INT    NOT NULL,
    games         BIGINT NOT NULL,
    wins          BIGINT NOT NULL,
    computed_at   BIGINT NOT NULL,
    PRIMARY KEY (patch, queue_id, champion_id, tier, team_position, spell_a, spell_b)
);

CREATE TABLE rune_style_statistic (
    patch         TEXT   NOT NULL,
    tier          TEXT   NOT NULL DEFAULT '',
    team_position TEXT   NOT NULL DEFAULT '',
    queue_id      INT    NOT NULL,
    champion_id   INT    NOT NULL,
    primary_style INT    NOT NULL,
    sub_style     INT    NOT NULL,
    games         BIGINT NOT NULL,
    wins          BIGINT NOT NULL,
    computed_at   BIGINT NOT NULL,
    PRIMARY KEY (patch, queue_id, champion_id, tier, team_position, primary_style, sub_style)
);

-- Full rune page popularity keyed by the page arrays. The style ids are
-- functionally dependent on the page but stored because the LCU rune-page
-- API requires primaryStyleId and subStyleId when creating a page.
CREATE TABLE rune_page_statistic (
    patch              TEXT   NOT NULL,
    tier               TEXT   NOT NULL DEFAULT '',
    team_position      TEXT   NOT NULL DEFAULT '',
    queue_id           INT    NOT NULL,
    champion_id        INT    NOT NULL,
    perk_primary_ids   INT[]  NOT NULL,
    perk_sub_ids       INT[]  NOT NULL,
    perk_shard_ids     INT[]  NOT NULL,
    perk_primary_style INT    NOT NULL DEFAULT 0,
    perk_sub_style     INT    NOT NULL DEFAULT 0,
    games              BIGINT NOT NULL,
    wins               BIGINT NOT NULL,
    computed_at        BIGINT NOT NULL,
    PRIMARY KEY (patch, queue_id, champion_id, tier, team_position,
                 perk_primary_ids, perk_sub_ids, perk_shard_ids)
);

CREATE TABLE skill_order_statistic (
    patch           TEXT   NOT NULL,
    tier            TEXT   NOT NULL DEFAULT '',
    team_position   TEXT   NOT NULL DEFAULT '',
    skill_max_order TEXT   NOT NULL,
    queue_id        INT    NOT NULL,
    champion_id     INT    NOT NULL,
    games           BIGINT NOT NULL,
    wins            BIGINT NOT NULL,
    computed_at     BIGINT NOT NULL,
    PRIMARY KEY (patch, queue_id, champion_id, tier, team_position, skill_max_order)
);

CREATE TABLE item_start_statistic (
    patch         TEXT   NOT NULL,
    tier          TEXT   NOT NULL DEFAULT '',
    team_position TEXT   NOT NULL DEFAULT '',
    queue_id      INT    NOT NULL,
    champion_id   INT    NOT NULL,
    item_start    INT[]  NOT NULL,
    games         BIGINT NOT NULL,
    wins          BIGINT NOT NULL,
    computed_at   BIGINT NOT NULL,
    PRIMARY KEY (patch, queue_id, champion_id, tier, team_position, item_start)
);

CREATE TABLE item_core_statistic (
    patch         TEXT   NOT NULL,
    tier          TEXT   NOT NULL DEFAULT '',
    team_position TEXT   NOT NULL DEFAULT '',
    queue_id      INT    NOT NULL,
    champion_id   INT    NOT NULL,
    item_core     INT[]  NOT NULL,
    games         BIGINT NOT NULL,
    wins          BIGINT NOT NULL,
    computed_at   BIGINT NOT NULL,
    PRIMARY KEY (patch, queue_id, champion_id, tier, team_position, item_core)
);

CREATE TABLE boot_statistic (
    patch         TEXT   NOT NULL,
    tier          TEXT   NOT NULL DEFAULT '',
    team_position TEXT   NOT NULL DEFAULT '',
    queue_id      INT    NOT NULL,
    champion_id   INT    NOT NULL,
    boots         INT    NOT NULL,
    games         BIGINT NOT NULL,
    wins          BIGINT NOT NULL,
    computed_at   BIGINT NOT NULL,
    PRIMARY KEY (patch, queue_id, champion_id, tier, team_position, boots)
);

CREATE TABLE skill_sequence_statistic (
    patch          TEXT   NOT NULL,
    tier           TEXT   NOT NULL DEFAULT '',
    team_position  TEXT   NOT NULL DEFAULT '',
    queue_id       INT    NOT NULL,
    champion_id    INT    NOT NULL,
    skill_sequence INT[]  NOT NULL,
    games          BIGINT NOT NULL,
    wins           BIGINT NOT NULL,
    computed_at    BIGINT NOT NULL,
    PRIMARY KEY (patch, queue_id, champion_id, tier, team_position, skill_sequence)
);

-- Directed champion-versus-champion results. Role-bearing rows pair lane
-- opponents (same team_position on the enemy team); roleless rows pair every
-- enemy under the empty position.
CREATE TABLE matchup_statistic (
    patch         TEXT   NOT NULL,
    tier          TEXT   NOT NULL DEFAULT '',
    team_position TEXT   NOT NULL DEFAULT '',
    queue_id      INT    NOT NULL,
    champion_id   INT    NOT NULL,
    opponent_id   INT    NOT NULL,
    games         BIGINT NOT NULL,
    wins          BIGINT NOT NULL,
    computed_at   BIGINT NOT NULL,
    PRIMARY KEY (patch, queue_id, champion_id, tier, team_position, opponent_id)
);

-- Directed same-team pairings; team_position is the subject champion's.
CREATE TABLE synergy_statistic (
    patch         TEXT   NOT NULL,
    tier          TEXT   NOT NULL DEFAULT '',
    team_position TEXT   NOT NULL DEFAULT '',
    queue_id      INT    NOT NULL,
    champion_id   INT    NOT NULL,
    ally_id       INT    NOT NULL,
    games         BIGINT NOT NULL,
    wins          BIGINT NOT NULL,
    computed_at   BIGINT NOT NULL,
    PRIMARY KEY (patch, queue_id, champion_id, tier, team_position, ally_id)
);

-- ---------------------------------------------------------------------------
-- aggregate_state: one incremental watermark per patch. A rollup pass folds
-- in matches with fetched_at inside (watermark_ms, upper] and then advances
-- the watermark; a full rebuild resets it. Rollups start empty and watermarks
-- start absent, so the first incremental pass builds from all history.
-- ---------------------------------------------------------------------------

CREATE TABLE aggregate_state (
    patch        TEXT   NOT NULL PRIMARY KEY,
    watermark_ms BIGINT NOT NULL
);
