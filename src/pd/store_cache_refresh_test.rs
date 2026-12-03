// Copyright 2026 AsterSQL.
// Copyright 2026 TiKV Authors. Licensed under Apache-2.0.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex as StdMutex;

use tokio::sync::Semaphore;

use super::*;

#[derive(Default)]
struct Replies {
    leader: Option<metapb::Peer>,
    scans: Vec<Vec<RegionWithLeader>>,
}

struct Backend {
    cache: RegionCache<()>,
    replies: StdMutex<Replies>,
    permit: Semaphore,
    probes: AtomicUsize,
    scans: AtomicUsize,
}

impl Backend {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            cache: RegionCache::new(Arc::new(())),
            replies: StdMutex::new(Replies::default()),
            permit: Semaphore::new(0),
            probes: AtomicUsize::new(0),
            scans: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl RefreshBackend for Backend {
    type Pd = ();

    fn cache(&self) -> &RegionCache<()> {
        &self.cache
    }

    async fn scan(&self, _: &Key, _: &Key) -> Result<Vec<RegionWithLeader>> {
        self.scans.fetch_add(1, Ordering::Relaxed);
        let mut replies = self.replies.lock().unwrap();
        if replies.scans.is_empty() {
            return Ok(Vec::new());
        }
        Ok(replies.scans.remove(0))
    }

    async fn probe(&self, _: &RegionWithLeader, _: StoreId, _: &Key, _: Keyspace) -> Result<Probe> {
        self.probes.fetch_add(1, Ordering::Relaxed);
        self.permit.acquire().await.unwrap().forget();
        Ok(self
            .replies
            .lock()
            .unwrap()
            .leader
            .clone()
            .map_or(Probe::Retry, Probe::Moved))
    }
}

fn peer(store: u64) -> metapb::Peer {
    metapb::Peer {
        id: store + 10,
        store_id: store,
        ..Default::default()
    }
}

fn region(id: u64, start: &[u8], end: &[u8], store: u64) -> RegionWithLeader {
    RegionWithLeader {
        region: metapb::Region {
            id,
            start_key: start.to_vec(),
            end_key: end.to_vec(),
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: id,
            }),
            peers: vec![peer(1), peer(2)],
            ..Default::default()
        },
        leader: Some(peer(store)),
    }
}

async fn wait_for_idle(refresh: &StoreCacheRefresh, backend: &Backend) -> StoreCacheStatus {
    timeout(Duration::from_secs(5), async {
        loop {
            let result = refresh.status(backend, Keyspace::Disable, 1).await;
            if !result.in_progress {
                return result;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("refresh must finish")
}

#[tokio::test]
async fn store_cache_refresh_reuses_job_and_moves_exact_leader() {
    let backend = Backend::new();
    backend
        .cache
        .add_refresh_regions(vec![region(1, b"a", b"z", 1)])
        .await;
    backend.replies.lock().unwrap().leader = Some(peer(2));
    let refresh = StoreCacheRefresh::default();
    assert_eq!(
        refresh
            .status(backend.as_ref(), Keyspace::Disable, 1)
            .await
            .matched,
        1
    );
    for _ in 0..2 {
        let snapshot = refresh.start(&backend, Keyspace::Disable, 1).await;
        assert!(snapshot.in_progress);
        assert!(!snapshot.ready);
        assert_eq!(snapshot.matched, 1);
    }
    assert!(refresh
        .reset(1)
        .await
        .unwrap_err()
        .to_string()
        .contains("in progress"));
    backend.permit.add_permits(1);
    assert!(wait_for_idle(&refresh, &backend).await.ready);
    assert_eq!(backend.probes.load(Ordering::Relaxed), 1);
    assert_eq!(
        refresh
            .status(backend.as_ref(), Keyspace::Disable, 2)
            .await
            .matched,
        1
    );
    assert_eq!(backend.scans.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn store_cache_refresh_recovers_full_split_coverage_and_preserves_failures() {
    let backend = Backend::new();
    let old = region(1, b"a", b"z", 1);
    backend.cache.add_refresh_regions(vec![old.clone()]).await;
    let refresh = StoreCacheRefresh::default();
    backend.permit.add_permits(3);
    refresh.start(&backend, Keyspace::Disable, 1).await;
    let failed = wait_for_idle(&refresh, &backend).await;
    assert_eq!((failed.matched, failed.failed), (1, 1));

    backend
        .cache
        .invalidate_refresh_region(&old.ver_id(), 1)
        .await;
    backend
        .cache
        .add_refresh_regions(vec![region(2, b"a", b"m", 2)])
        .await;
    let missing = refresh.status(backend.as_ref(), Keyspace::Disable, 1).await;
    assert_eq!(
        (missing.matched, missing.failed, missing.ready),
        (0, 1, false)
    );
    assert_eq!(backend.scans.load(Ordering::Relaxed), 0);

    backend
        .replies
        .lock()
        .unwrap()
        .scans
        .push(vec![region(3, b"m", b"z", 1)]);
    backend.replies.lock().unwrap().leader = Some(peer(2));
    backend.permit.add_permits(1);
    refresh.start(&backend, Keyspace::Disable, 1).await;
    assert!(wait_for_idle(&refresh, &backend).await.ready);
    assert_eq!(backend.scans.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn store_cache_refresh_stop_cancels_probes_and_rejects_new_jobs() {
    let backend = Backend::new();
    backend
        .cache
        .add_refresh_regions(vec![region(1, b"a", b"z", 1)])
        .await;
    let refresh = StoreCacheRefresh::default();
    assert!(
        refresh
            .start(&backend, Keyspace::Disable, 1)
            .await
            .in_progress
    );
    timeout(Duration::from_secs(1), refresh.stop())
        .await
        .unwrap();
    let start = refresh.start(&backend, Keyspace::Disable, 1).await;
    assert!(!start.in_progress && !start.ready);
}

#[tokio::test]
async fn store_cache_refresh_clips_named_keyspace_to_its_prefix() {
    let backend = Backend::new();
    let keyspace = Keyspace::Enable { keyspace_id: 17 };
    let bounds = Span::keyspace(keyspace);
    let boundary: Vec<u8> = bounds.start.clone().into();
    backend
        .cache
        .add_refresh_regions(vec![
            region(1, b"", &boundary, 1),
            region(2, &boundary, b"", 2),
        ])
        .await;
    assert!(
        StoreCacheRefresh::default()
            .status(backend.as_ref(), keyspace, 1)
            .await
            .ready
    );
    let span = bounds.intersect(&region(3, b"", b"", 1));
    let mut raw: Vec<u8> = span.start.into();
    codec::decode_bytes_in_place(&mut raw, false).unwrap();
    assert_eq!(raw, [b'x', 0, 0, 17]);
}

#[test]
fn store_cache_refresh_builds_one_shot_leader_only_get() {
    use crate::proto::errorpb;
    let cached = region(1, b"", b"", 1);
    let keyspace = Keyspace::Enable { keyspace_id: 4 };
    let key = Key::from(b"record".to_vec()).encode_keyspace(keyspace, KeyMode::Txn);
    let request = probe_request(&key.to_encoded(), true, keyspace, &cached).unwrap();
    assert_eq!(request.key, b"x\0\0\x04record");
    assert_eq!(request.version, u64::MAX);
    let context = request.context.unwrap();
    assert_eq!(context.region_id, 1);
    assert_eq!(context.peer, Some(peer(1)));
    assert_eq!(context.region_epoch, cached.region.region_epoch);
    assert_eq!(context.api_version, kvrpcpb::ApiVersion::V2 as i32);
    assert!(!context.replica_read && !context.stale_read);
    assert_eq!(context.request_source, "internal_store_cache_refresh");

    let not_leader = kvrpcpb::GetResponse {
        region_error: Some(errorpb::Error {
            not_leader: Some(errorpb::NotLeader {
                region_id: 1,
                leader: Some(peer(2)),
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(matches!(probe_response(not_leader), Probe::Moved(next) if next == peer(2)));
    assert!(matches!(
        probe_response(kvrpcpb::GetResponse::default()),
        Probe::Retry
    ));
}

#[tokio::test]
async fn store_cache_refresh_preserves_newer_routes_during_pd_load() {
    let backend = Backend::new();
    let newer = region(2, b"a", b"z", 2);
    backend.cache.add_refresh_regions(vec![newer.clone()]).await;
    backend
        .cache
        .add_refresh_regions(vec![region(1, b"a", b"z", 1)])
        .await;
    assert!(matches!(
        backend
            .cache
            .refresh_region_status(&newer.ver_id(), 1)
            .await,
        RegionStatus::Moved
    ));
    assert!(matches!(
        backend
            .cache
            .refresh_range_status(&Key::from(b"a".to_vec()), &Key::from(b"z".to_vec()), 1)
            .await,
        RangeStatus::Moved
    ));
}
