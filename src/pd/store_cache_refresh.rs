// Copyright 2026 AsterSQL.
// Copyright 2026 TiKV Authors. Licensed under Apache-2.0.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use futures::stream::{self, StreamExt};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout, timeout_at, Instant};

use super::PdRpcClient;
use crate::kv::codec;
use crate::pd::{Cluster, RetryClient};
use crate::proto::{kvrpcpb, metapb, pdpb};
use crate::region::{RegionVerId, RegionWithLeader, StoreId};
use crate::region_cache::{RangeStatus, RegionCache, RegionStatus};
use crate::request::{EncodeKeyspace, KeyMode, Keyspace};
use crate::store::{KvClient, KvConnect, Request};
use crate::{Error, Key, Result};

const JOB_TIMEOUT: Duration = Duration::from_secs(120);
const RPC_TIMEOUT: Duration = Duration::from_secs(3);
const RETRY_INTERVAL: Duration = Duration::from_millis(50);
const RECOVERY_INTERVAL: Duration = Duration::from_millis(100);
const RECOVERY_BATCH: i32 = 128;
const WORKERS: usize = 8;

/// Point-in-time state of the local region cache for one TiKV store.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StoreCacheStatus {
    /// Cached routes whose working leader is on the specified store.
    pub matched: usize,
    /// Failed regions whose original ranges still need to be resolved.
    pub failed: usize,
    /// All routes have moved and no refresh is running.
    pub ready: bool,
    /// A refresh job is running for this store.
    pub in_progress: bool,
    /// Observation time as Unix seconds.
    pub observed_at: i64,
}

#[derive(Clone)]
struct Span {
    start: Key,
    end: Key,
}

impl Span {
    fn keyspace(keyspace: Keyspace) -> Self {
        let mut start = Key::EMPTY;
        let mut end = Key::EMPTY;
        if let Keyspace::Enable { keyspace_id } = keyspace {
            start = start.encode_keyspace(keyspace, KeyMode::Txn).to_encoded();
            let end_key = if keyspace_id == 0x00ff_ffff {
                Key::from(vec![b'y', 0, 0, 0])
            } else {
                Key::EMPTY.encode_keyspace(
                    Keyspace::Enable {
                        keyspace_id: keyspace_id + 1,
                    },
                    KeyMode::Txn,
                )
            };
            end = end_key.to_encoded();
        }
        Self { start, end }
    }

    fn intersect(&self, region: &RegionWithLeader) -> Self {
        let (start, end) = region.range();
        let end = match (end.is_empty(), self.end.is_empty()) {
            (true, _) => self.end.clone(),
            (_, true) => end,
            _ => end.min(self.end.clone()),
        };
        Self {
            start: start.max(self.start.clone()),
            end,
        }
    }
}

#[derive(Default)]
struct RefreshTask {
    failures: HashMap<RegionVerId, Span>,
    job: Option<JoinHandle<()>>,
}

#[derive(Default)]
struct State {
    closed: bool,
    tasks: HashMap<StoreId, RefreshTask>,
}

#[derive(Default, Clone)]
pub(crate) struct StoreCacheRefresh {
    state: Arc<Mutex<State>>,
}

#[async_trait]
pub(crate) trait RefreshBackend: Send + Sync + 'static {
    type Pd: Send + Sync + 'static;
    fn cache(&self) -> &RegionCache<Self::Pd>;

    async fn scan(&self, start: &Key, end: &Key) -> Result<Vec<RegionWithLeader>>;

    async fn probe(
        &self,
        region: &RegionWithLeader,
        store: StoreId,
        start: &Key,
        keyspace: Keyspace,
    ) -> Result<Probe>;
}

pub(crate) enum Probe {
    Moved(metapb::Peer),
    Reload,
    Retry,
}

impl StoreCacheRefresh {
    pub(crate) async fn status<B: RefreshBackend>(
        &self,
        backend: &B,
        keyspace: Keyspace,
        store: StoreId,
    ) -> StoreCacheStatus {
        let bounds = Span::keyspace(keyspace);
        let mut state = self.state.lock().await;
        let matched = backend
            .cache()
            .refresh_matches(store, &bounds.start, &bounds.end)
            .await
            .len();
        if let Some(task) = state.tasks.get_mut(&store) {
            discard_moved(backend.cache(), store, &mut task.failures).await;
            let status = snapshot(matched, task.failures.len(), task.job.is_some());
            if status.ready {
                state.tasks.remove(&store);
            }
            status
        } else {
            snapshot(matched, 0, false)
        }
    }

    pub(crate) async fn start<B: RefreshBackend>(
        &self,
        backend: &Arc<B>,
        keyspace: Keyspace,
        store: StoreId,
    ) -> StoreCacheStatus {
        let mut state = self.state.lock().await;
        if store == 0 || state.closed {
            return StoreCacheStatus {
                ready: store == 0,
                ..snapshot(0, 0, false)
            };
        }
        let bounds = Span::keyspace(keyspace);
        let initial = backend
            .cache()
            .refresh_matches(store, &bounds.start, &bounds.end)
            .await;
        let task = state.tasks.entry(store).or_default();
        let status = snapshot(initial.len(), task.failures.len(), true);
        if task.job.is_none() {
            let refresh = self.clone();
            let backend = Arc::clone(backend);
            let failures = task.failures.clone();
            task.job = Some(tokio::spawn(async move {
                refresh
                    .run(backend.as_ref(), keyspace, store, bounds, initial, failures)
                    .await;
            }));
        }
        status
    }

    pub(crate) async fn reset(&self, store: StoreId) -> Result<()> {
        let mut state = self.state.lock().await;
        if state
            .tasks
            .get(&store)
            .is_some_and(|task| task.job.is_some())
        {
            return Err(Error::StringError(
                "store cache refresh is in progress".into(),
            ));
        }
        state.tasks.remove(&store);
        Ok(())
    }

    pub(crate) async fn stop(&self) {
        let mut state = self.state.lock().await;
        state.closed = true;
        let jobs: Vec<_> = state
            .tasks
            .drain()
            .filter_map(|(_, task)| task.job)
            .collect();
        for job in &jobs {
            job.abort();
        }
        drop(state);
        for job in jobs {
            let _ = job.await;
        }
    }

    async fn run<B: RefreshBackend>(
        &self,
        backend: &B,
        keyspace: Keyspace,
        store: StoreId,
        bounds: Span,
        initial: Vec<RegionWithLeader>,
        mut failures: HashMap<RegionVerId, Span>,
    ) {
        let cache = backend.cache();
        let deadline = Instant::now() + JOB_TIMEOUT;
        let mut seen: HashSet<_> = initial.iter().map(RegionWithLeader::ver_id).collect();
        let mut matches = initial;
        let _ = timeout_at(deadline, async {
            for span in failures.values() {
                recover_range(backend, store, span).await;
            }
        })
        .await;
        for region in cache
            .refresh_matches(store, &bounds.start, &bounds.end)
            .await
        {
            if seen.insert(region.ver_id()) {
                matches.push(region);
            }
        }
        for region in &matches {
            failures
                .entry(region.ver_id())
                .or_insert_with(|| bounds.intersect(region));
        }
        let _ = timeout_at(
            deadline,
            stream::iter(matches).for_each_concurrent(WORKERS, |region| {
                let span = bounds.intersect(&region);
                async move { probe_region(backend, store, keyspace, &region, &span).await }
            }),
        )
        .await;

        let mut state = self.state.lock().await;
        discard_moved(cache, store, &mut failures).await;
        if failures.is_empty() {
            state.tasks.remove(&store);
        } else if let Some(task) = state.tasks.get_mut(&store) {
            task.job = None;
            task.failures = failures;
        }
    }
}

async fn discard_moved<C>(
    cache: &RegionCache<C>,
    store: StoreId,
    failures: &mut HashMap<RegionVerId, Span>,
) {
    let mut resolved = Vec::new();
    for (id, span) in failures.iter() {
        let moved = match cache.refresh_region_status(id, store).await {
            RegionStatus::Moved => true,
            RegionStatus::OnStore => false,
            RegionStatus::Missing => matches!(
                cache
                    .refresh_range_status(&span.start, &span.end, store)
                    .await,
                RangeStatus::Moved
            ),
        };
        if moved {
            resolved.push(id.clone());
        }
    }
    for id in resolved {
        failures.remove(&id);
    }
}

async fn recover_range<B: RefreshBackend>(backend: &B, store: StoreId, span: &Span) {
    let cache = backend.cache();
    let RangeStatus::Gap(mut next) = cache
        .refresh_range_status(&span.start, &span.end, store)
        .await
    else {
        return;
    };
    loop {
        let Ok(regions) = backend.scan(&next, &span.end).await else {
            return;
        };
        cache.add_refresh_regions(regions).await;
        match cache.refresh_range_status(&next, &span.end, store).await {
            RangeStatus::Gap(hole) if hole > next => {
                next = hole;
                sleep(RECOVERY_INTERVAL).await;
            }
            _ => return,
        }
    }
}

async fn probe_region<B: RefreshBackend>(
    backend: &B,
    store: StoreId,
    keyspace: Keyspace,
    region: &RegionWithLeader,
    span: &Span,
) {
    let cache = backend.cache();
    let id = region.ver_id();
    for attempt in 0..3 {
        if !matches!(
            cache.refresh_region_status(&id, store).await,
            RegionStatus::OnStore
        ) {
            return;
        }
        match timeout(
            RPC_TIMEOUT,
            backend.probe(region, store, &span.start, keyspace),
        )
        .await
        {
            Ok(Ok(Probe::Moved(leader))) => {
                if cache.apply_refresh_leader(&id, store, &leader).await {
                    return;
                }
            }
            Ok(Ok(Probe::Reload)) => (),
            _ => {
                if attempt < 2 {
                    sleep(RETRY_INTERVAL).await;
                }
                continue;
            }
        }
        cache.invalidate_refresh_region(&id, store).await;
        recover_range(backend, store, span).await;
        return;
    }
}

fn snapshot(matched: usize, failed: usize, in_progress: bool) -> StoreCacheStatus {
    StoreCacheStatus {
        matched,
        failed,
        ready: matched == 0 && failed == 0 && !in_progress,
        in_progress,
        observed_at: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_secs() as i64),
    }
}

#[async_trait]
impl<KvC: KvConnect + Send + Sync + 'static> RefreshBackend for PdRpcClient<KvC> {
    type Pd = RetryClient<Cluster>;

    fn cache(&self) -> &RegionCache<Self::Pd> {
        &self.region_cache
    }

    async fn scan(&self, start: &Key, end: &Key) -> Result<Vec<RegionWithLeader>> {
        let range = pdpb::KeyRange {
            start_key: start.clone().into(),
            end_key: end.clone().into(),
        };
        self.pd.scan_refresh_range(range, RECOVERY_BATCH).await
    }

    async fn probe(
        &self,
        region: &RegionWithLeader,
        store: StoreId,
        start: &Key,
        keyspace: Keyspace,
    ) -> Result<Probe> {
        let old = self.region_cache.get_store_by_id(store).await?;
        if old.address.is_empty() {
            return Err(Error::StringError("missing TiKV store address".into()));
        }
        let client = self.kv_client(&old.address).await?;
        let request = probe_request(start, self.enable_codec, keyspace, region)?;
        let response = client
            .dispatch_with_timeout(&request, Some(RPC_TIMEOUT))
            .await?
            .downcast::<kvrpcpb::GetResponse>()
            .map_err(|_| Error::StringError("unexpected store cache refresh response".into()))?;

        Ok(probe_response(*response))
    }
}

fn probe_request(
    start: &Key,
    decode: bool,
    keyspace: Keyspace,
    region: &RegionWithLeader,
) -> Result<kvrpcpb::GetRequest> {
    let mut key = start.clone().into();
    if decode {
        codec::decode_bytes_in_place(&mut key, false)?;
    }
    let mut request = kvrpcpb::GetRequest {
        key,
        version: u64::MAX,
        context: Some(kvrpcpb::Context {
            request_source: "internal_store_cache_refresh".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    request.set_leader(region)?;
    request.set_api_version(keyspace.api_version());
    Ok(request)
}

fn probe_response(response: kvrpcpb::GetResponse) -> Probe {
    let Some(error) = response.region_error else {
        return Probe::Retry;
    };
    if let Some(leader) = error.not_leader.and_then(|error| error.leader) {
        return Probe::Moved(leader);
    }
    if error.epoch_not_match.is_some()
        || error.region_not_found.is_some()
        || error.key_not_in_region.is_some()
        || error.mismatch_peer_id.is_some()
        || error.is_witness.is_some()
    {
        return Probe::Reload;
    }
    Probe::Retry
}

#[cfg(test)]
#[path = "store_cache_refresh_test.rs"]
mod tests;
