// Copyright 2026 AsterSQL.
// Copyright 2026 TiKV Authors. Licensed under Apache-2.0.

use super::RegionCache;
use crate::proto::metapb::Peer;
use crate::region::{RegionVerId, RegionWithLeader, StoreId};
use crate::Key;

pub(crate) enum RegionStatus {
    OnStore,
    Moved,
    Missing,
}

pub(crate) enum RangeStatus {
    Moved,
    OnStoreOrNoLeader,
    Gap(Key),
}

impl<C> RegionCache<C> {
    pub(crate) async fn refresh_matches(
        &self,
        store: StoreId,
        start: &Key,
        end: &Key,
    ) -> Vec<RegionWithLeader> {
        self.region_cache
            .read()
            .await
            .ver_id_to_region
            .values()
            .filter(|region| {
                region
                    .leader
                    .as_ref()
                    .is_some_and(|peer| peer.store_id == store)
                    && (end.is_empty() || region.start_key() < *end)
                    && (region.region.end_key.is_empty() || region.end_key() > *start)
            })
            .cloned()
            .collect()
    }

    pub(crate) async fn refresh_region_status(
        &self,
        id: &RegionVerId,
        store: StoreId,
    ) -> RegionStatus {
        match self
            .region_cache
            .read()
            .await
            .ver_id_to_region
            .get(id)
            .and_then(|r| r.leader.as_ref())
        {
            Some(peer) if peer.store_id == store => RegionStatus::OnStore,
            Some(peer) if peer.store_id != 0 => RegionStatus::Moved,
            _ => RegionStatus::Missing,
        }
    }

    pub(crate) async fn refresh_range_status(
        &self,
        start: &Key,
        end: &Key,
        store: StoreId,
    ) -> RangeStatus {
        let cache = self.region_cache.read().await;
        let mut cursor = start.clone();
        let mut off_store = true;
        loop {
            let region = cache
                .key_to_ver_id
                .range::<Key, _>(..=&cursor)
                .next_back()
                .and_then(|(_, id)| cache.ver_id_to_region.get(id));
            let Some(region) = region.filter(|region| region.contains(&cursor)) else {
                return RangeStatus::Gap(cursor);
            };
            off_store &= region
                .leader
                .as_ref()
                .is_some_and(|peer| peer.store_id != 0 && peer.store_id != store);
            cursor = region.end_key();
            if cursor.is_empty() || (!end.is_empty() && cursor >= *end) {
                return if off_store {
                    RangeStatus::Moved
                } else {
                    RangeStatus::OnStoreOrNoLeader
                };
            }
        }
    }

    pub(crate) async fn apply_refresh_leader(
        &self,
        id: &RegionVerId,
        old_store: StoreId,
        leader: &Peer,
    ) -> bool {
        let mut cache = self.region_cache.write().await;
        let Some(region) = cache.ver_id_to_region.get_mut(id) else {
            return false;
        };
        let Some(current) = region.leader.as_ref() else {
            return false;
        };
        if current.store_id != old_store {
            return current.store_id != 0;
        }
        if leader.store_id == 0 || leader.store_id == old_store {
            return false;
        }
        let Some(new_leader) = region
            .region
            .peers
            .iter()
            .find(|peer| peer.id == leader.id && peer.store_id == leader.store_id)
        else {
            return false;
        };
        region.leader = Some(new_leader.clone());
        true
    }

    pub(crate) async fn invalidate_refresh_region(&self, id: &RegionVerId, store: StoreId) {
        let mut cache = self.region_cache.write().await;
        let region = cache
            .ver_id_to_region
            .get(id)
            .filter(|r| r.leader.as_ref().is_some_and(|peer| peer.store_id == store));
        if let Some(region) = region {
            let start = region.start_key();
            let region_id = region.id();
            cache.ver_id_to_region.remove(id);
            cache.key_to_ver_id.remove(&start);
            cache.id_to_ver_id.remove(&region_id);
        }
    }

    pub(crate) async fn add_refresh_regions(&self, regions: Vec<RegionWithLeader>) {
        let mut cache = self.region_cache.write().await;
        for region in regions {
            cache.insert(region, true);
        }
    }
}
