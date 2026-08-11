use abyss_core::now_ms;
use abyss_store::{Store, StoreError};

// Full recompute: the repair path. Clears rollups (for one patch or all) and
// rebuilds them from raw rows, resetting the incremental watermarks.
pub async fn rebuild(store: &Store, patch: Option<&str>) -> Result<(), StoreError> {
    if let Some(patch) = patch {
        assert!(!patch.trim().is_empty(), "patch filter must not be blank");
    }

    let now = now_ms();

    store.rebuild_statistics(now, patch).await
}

// The steady-state path: folds matches fetched since each patch's watermark
// into the rollups and returns the patches that received new data.
pub async fn incremental(store: &Store) -> Result<Vec<String>, StoreError> {
    let now = now_ms();

    store.aggregate_incremental(now).await
}
