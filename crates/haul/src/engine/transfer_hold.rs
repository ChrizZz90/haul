//! Free-transfer concurrency holds per `(hoster, proxy_id)` route.
//!
//! Keeps `serial` strictly for the `resolve()` phase (API rate limits, captchas) while tracking
//! active **free** slots separately — both while resolving and during the HTTP transfer. When a
//! hoster only allows N simultaneous free transfers (statically via `maxFreeDownloads`, or
//! learned dynamically from `{ parallel: true }`), queued free downloads wait on the active
//! slot(s) instead of polling every 15 minutes.
//!
//! For hosters where a very long free transfer unlocks a second slot (Keep2Share after 2 hours
//! in JD; RapidGator after 10 hours as observed on multi-hour free downloads),
//! `freeParallelAfterSecs` lets exactly one queued download probe once that timer elapses; if
//! rejected while the transfer is still running, the next probe backs off by `probe_backoff_ms`
//! (default 1 hour) instead of looping in `hoster_waits`.

mod paid;

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Mutex;

use crate::plugins::PluginManager;

pub(crate) use paid::PaidRoutes;

/// Default backoff before retrying a timed parallel probe that was still rejected while active.
pub(super) const PROBE_BACKOFF_MS: i64 = 60 * 60 * 1000;

/// Hoster and proxy profile: another exit IP is another guest for the hoster.
#[derive(Clone, PartialEq, Eq, Hash, sqlx::FromRow, serde::Serialize)]
pub(crate) struct HosterRoute {
    /// The plugin's id, or the link's host for one no plugin knows (a multihoster may load it).
    pub(crate) hoster: String,
    pub(crate) proxy_id: Option<i64>,
}

/// Information about the active transfer currently blocking queued free downloads on a route.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BlockInfo {
    pub(crate) download_id: i64,
    /// When a timed parallel probe is next allowed (ms); `None` if it waits until completion.
    pub(crate) retry_at: Option<i64>,
}

struct ActiveSlot {
    download_id: i64,
    next_probe_at: Option<i64>,
    /// `false` while resolving (slot reserved), `true` once HTTP transfer begins.
    transferring: bool,
}

#[derive(Default)]
struct RouteHolds {
    active: Vec<ActiveSlot>,
    /// Learned when a plugin throws `{ parallel: true }` while transfers run on this route.
    dynamic_cap: Option<usize>,
    /// Download ID currently performing a timed parallel probe (prevents a thundering herd).
    probing: Option<i64>,
}

impl RouteHolds {
    fn effective_cap(&self, max_free: Option<usize>) -> Option<usize> {
        match (max_free, self.dynamic_cap) {
            (Some(a), Some(b)) => Some(a.min(b).max(1)),
            (Some(a), None) => Some(a.max(1)),
            (None, Some(b)) => Some(b.max(1)),
            (None, None) => None,
        }
    }

    fn blocking(&self, max_free: Option<usize>, now: i64) -> Option<BlockInfo> {
        let cap = self.effective_cap(max_free)?;
        if self.active.len() < cap {
            return None;
        }
        let last = self.active.last()?;
        if self.probing.is_some() || !last.transferring {
            return Some(BlockInfo {
                download_id: last.download_id,
                retry_at: None,
            });
        }
        match last.next_probe_at {
            Some(t) if t <= now => None,
            Some(t) => Some(BlockInfo {
                download_id: last.download_id,
                retry_at: Some(t),
            }),
            None => Some(BlockInfo {
                download_id: last.download_id,
                retry_at: None,
            }),
        }
    }
}

pub(crate) struct TransferHolds {
    routes: Mutex<HashMap<HosterRoute, RouteHolds>>,
    probe_backoff_ms: AtomicI64,
}

impl Default for TransferHolds {
    fn default() -> Self {
        Self::new()
    }
}

impl TransferHolds {
    pub(crate) fn new() -> Self {
        Self {
            routes: Mutex::new(HashMap::new()),
            probe_backoff_ms: AtomicI64::new(PROBE_BACKOFF_MS),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_probe_backoff_ms(&self, ms: i64) {
        self.probe_backoff_ms.store(ms, Ordering::Relaxed);
    }

    /// Registers an active free transfer for `route`, promoting any resolving reservation and
    /// releasing reservations/probes left on other routes (e.g. after a mirror was promoted).
    /// Returns any other routes that were released.
    pub(super) fn register_free_transfer(
        &self,
        route: HosterRoute,
        download_id: i64,
        parallel_after_secs: Option<u64>,
        now: i64,
    ) -> Vec<HosterRoute> {
        let next_probe_at = parallel_after_secs.map(|s| now.saturating_add(s as i64 * 1000));
        let mut routes = self.routes.lock().unwrap();
        let mut released = Vec::new();
        routes.retain(|r, entry| {
            if *r == route {
                return true;
            }
            let before = entry.active.len();
            entry.active.retain(|t| t.download_id != download_id);
            let mut changed = entry.active.len() != before;
            if entry.probing == Some(download_id) {
                entry.probing = None;
                changed = true;
            }
            if changed {
                released.push(r.clone());
            }
            !(entry.active.is_empty() && entry.probing.is_none())
        });
        let entry = routes.entry(route).or_default();
        if entry.probing == Some(download_id) {
            entry.probing = None;
        }
        if let Some(slot) = entry
            .active
            .iter_mut()
            .find(|t| t.download_id == download_id)
        {
            slot.transferring = true;
            slot.next_probe_at = next_probe_at;
        } else {
            entry.active.push(ActiveSlot {
                download_id,
                next_probe_at,
                transferring: true,
            });
        }
        released
    }

    /// Releases a download's transfer hold, resolving reservation, or probe claim.
    /// Returns every route where something was removed.
    pub(super) fn release_transfer(&self, download_id: i64) -> Vec<HosterRoute> {
        let mut routes = self.routes.lock().unwrap();
        let mut released = Vec::new();
        routes.retain(|route, entry| {
            let before = entry.active.len();
            entry.active.retain(|t| t.download_id != download_id);
            let mut changed = entry.active.len() != before;
            if entry.probing == Some(download_id) {
                entry.probing = None;
                changed = true;
            }
            if changed {
                released.push(route.clone());
            }
            !(entry.active.is_empty() && entry.probing.is_none())
        });
        released
    }

    /// Releases only non-transferring reservations and probe claims owned by `download_id`.
    /// Returns every route where something was removed.
    pub(super) fn release_resolving(&self, download_id: i64) -> Vec<HosterRoute> {
        let mut routes = self.routes.lock().unwrap();
        let mut released = Vec::new();
        routes.retain(|route, entry| {
            let before = entry.active.len();
            entry
                .active
                .retain(|t| !(t.download_id == download_id && !t.transferring));
            let mut changed = entry.active.len() != before;
            if entry.probing == Some(download_id) {
                entry.probing = None;
                changed = true;
            }
            if changed {
                released.push(route.clone());
            }
            !(entry.active.is_empty() && entry.probing.is_none())
        });
        released
    }

    /// Whether any slot (resolving or transferring) is currently tracked on `route`.
    pub(super) fn has_active(&self, route: &HosterRoute) -> bool {
        let routes = self.routes.lock().unwrap();
        routes.get(route).is_some_and(|e| !e.active.is_empty())
    }

    /// Whether queued free downloads on `route` are currently blocked.
    pub(crate) fn blocking_for(
        &self,
        route: &HosterRoute,
        max_free: Option<usize>,
        now: i64,
    ) -> Option<BlockInfo> {
        let routes = self.routes.lock().unwrap();
        routes.get(route)?.blocking(max_free, now)
    }

    /// Checks whether `download_id` may start on `route` and reserves a resolving slot if capped.
    /// When at cap and a timed probe on a transferring slot has elapsed, claims the single probe
    /// slot so other queued downloads keep waiting. Idempotent for the same `download_id`.
    pub(super) fn try_acquire_start(
        &self,
        route: &HosterRoute,
        download_id: i64,
        max_free: Option<usize>,
        now: i64,
    ) -> bool {
        let mut routes = self.routes.lock().unwrap();
        if max_free.is_none() && !routes.contains_key(route) {
            return true;
        }
        let entry = routes.entry(route.clone()).or_default();
        let Some(cap) = entry.effective_cap(max_free) else {
            return true;
        };
        if entry.active.iter().any(|t| t.download_id == download_id)
            || entry.probing == Some(download_id)
        {
            return true;
        }
        if entry.active.len() < cap {
            entry.active.push(ActiveSlot {
                download_id,
                next_probe_at: None,
                transferring: false,
            });
            return true;
        }
        if entry.probing.is_some() {
            return false;
        }
        let Some(last) = entry.active.last() else {
            return true;
        };
        if last.transferring && last.next_probe_at.is_some_and(|t| t <= now) {
            entry.probing = Some(download_id);
            true
        } else {
            false
        }
    }

    /// Handles a `{ parallel: true }` hoster limit error.
    ///
    /// Returns `Some(fallback_secs)` when no other transferring Haul download exists on `route`
    /// (caller falls back to `HosterWait` / `hoster_waits`). Returns `None` when handled as a
    /// live dependency on active transfer(s).
    pub(super) fn on_parallel_limit(
        &self,
        route: &HosterRoute,
        download_id: i64,
        fallback_secs: u64,
        now: i64,
    ) -> Option<u64> {
        let mut routes = self.routes.lock().unwrap();
        let Some(entry) = routes.get_mut(route) else {
            return Some(fallback_secs);
        };
        entry
            .active
            .retain(|t| !(t.download_id == download_id && !t.transferring));
        let other_transferring = entry
            .active
            .iter()
            .filter(|t| t.download_id != download_id && t.transferring)
            .count();
        if other_transferring == 0 {
            if entry.probing == Some(download_id) {
                entry.probing = None;
            }
            if entry.active.is_empty() && entry.probing.is_none() {
                routes.remove(route);
            }
            return Some(fallback_secs);
        }
        let until = now.saturating_add(self.probe_backoff_ms.load(Ordering::Relaxed));
        if entry.probing == Some(download_id) {
            entry.probing = None;
            for active in entry.active.iter_mut().filter(|t| t.transferring) {
                active.next_probe_at = Some(until);
            }
        } else {
            entry.dynamic_cap = Some(
                entry
                    .dynamic_cap
                    .map_or(other_transferring, |c| c.min(other_transferring))
                    .max(1),
            );
            for active in entry.active.iter_mut().filter(|t| t.transferring) {
                if active.next_probe_at.is_some_and(|t| t <= now) {
                    active.next_probe_at = Some(until);
                }
            }
        }
        None
    }

    /// Routes currently blocked for free downloads (excluding hosters covered by a paid route).
    pub(super) fn blocked_routes(
        &self,
        plugins: &PluginManager,
        paid: &PaidRoutes,
        now: i64,
    ) -> Vec<HosterRoute> {
        let routes = self.routes.lock().unwrap();
        routes
            .iter()
            .filter(|(route, entry)| {
                let plugin = plugins.get(&route.hoster);
                if paid.covers_hoster(plugin.as_deref()) {
                    return false;
                }
                let max_free = plugin.and_then(|p| p.max_free_downloads);
                entry.blocking(max_free, now).is_some()
            })
            .map(|(route, _)| route.clone())
            .collect()
    }
}
