//! Paid-route snapshots and async `Engine` helpers for `TransferHolds`.

use std::collections::HashSet;

use anyhow::Result;

use super::super::accounts::TRAFFIC_REFRESH_MS;
use super::super::{mirror, multihoster, Engine};
use super::HosterRoute;
use crate::db::{self, status, Download};
use crate::events::Topic;
use crate::plugins::Plugin;
use crate::util::now_ms;

/// Snapshot of enabled accounts that can serve a link through a paid route (own non-free account
/// or non-skipped multihoster), so free-transfer holds never block paid downloads.
#[derive(Default)]
pub(crate) struct PaidRoutes {
    own_plugins: HashSet<String>,
    multihoster_hosts: Vec<String>,
}

impl PaidRoutes {
    pub(crate) fn covers_hoster(&self, plugin: Option<&Plugin>) -> bool {
        let Some(p) = plugin else { return false };
        if self.own_plugins.contains(&p.id) {
            return true;
        }
        if self.multihoster_hosts.is_empty() {
            return false;
        }
        let domains: Vec<String> = p
            .domains
            .iter()
            .map(|d| d.trim().trim_end_matches('.').to_ascii_lowercase())
            .collect();
        multihoster::covering(&self.multihoster_hosts, &domains).is_some()
    }

    pub(crate) fn covers(&self, plugin: Option<&Plugin>, url: &str) -> bool {
        if let Some(p) = plugin {
            if self.own_plugins.contains(&p.id) {
                return true;
            }
        }
        if self.multihoster_hosts.is_empty() {
            return false;
        }
        let domains = multihoster::link_domains(url, plugin);
        multihoster::covering(&self.multihoster_hosts, &domains).is_some()
    }
}

impl Engine {
    /// Snapshot of currently usable paid routes for scheduler/API free-hold checks.
    pub(crate) async fn paid_routes(&self) -> Result<PaidRoutes> {
        let rows = db::accounts_by_priority(&self.db).await?;
        let now = now_ms();
        let skips = self.multihoster_skips.lock().unwrap().clone();
        let mut own_plugins = HashSet::new();
        let mut multihoster_hosts = Vec::new();
        for a in rows
            .into_iter()
            .filter(|a| a.enabled && a.status != "invalid")
        {
            let Some(plugin) = self.plugins.get(&a.plugin_id) else {
                continue;
            };
            if plugin.multihoster {
                for host in a.host_list() {
                    let skipped = skips
                        .get(&(a.id, host.clone()))
                        .is_some_and(|(until, _)| *until > now);
                    if !skipped {
                        multihoster_hosts.push(host);
                    }
                }
                continue;
            }
            let out_of_traffic = a.traffic_left.is_some_and(|t| t <= 0)
                && a.checked_at.is_some_and(|t| t + TRAFFIC_REFRESH_MS > now);
            if a.premium != Some(false) && !out_of_traffic {
                own_plugins.insert(a.plugin_id);
            }
        }
        Ok(PaidRoutes {
            own_plugins,
            multihoster_hosts,
        })
    }

    /// Releases any hold or reservation owned by `id`, wakes queued downloads waiting on those
    /// routes (including those given a backoff `retry_at` without an error), and notifies the UI.
    pub(crate) async fn release_transfer_hold(&self, id: i64) {
        let released = self.transfer_holds.release_transfer(id);
        if released.is_empty() {
            return;
        }
        if let Err(e) = self.wake_transfer_waits(&released).await {
            tracing::error!(id, "failed to wake transfer waits: {e:#}");
        }
        self.events.changed(Topic::Downloads);
        self.wake();
    }

    /// Wakes queued downloads waiting on `retry_at` solely because a transfer hold would have
    /// restarted them despite the hold (`error IS NULL AND retry_at IS NOT NULL`).
    pub(crate) async fn wake_transfer_waits(&self, routes: &[HosterRoute]) -> Result<()> {
        if routes.is_empty() {
            return Ok(());
        }
        let changed = sqlx::query(
            "UPDATE downloads
             SET retry_at = NULL
             WHERE status = ?
               AND error IS NULL
               AND retry_at IS NOT NULL
               AND EXISTS (
                   SELECT 1 FROM packages p
                   JOIN json_each(?) r ON r.value ->> 'proxy_id' IS p.proxy_id
                   WHERE p.id = downloads.package_id
                     AND (downloads.plugin_id = r.value ->> 'hoster'
                          OR EXISTS (SELECT 1 FROM download_mirrors m
                                     WHERE m.download_id = downloads.id
                                       AND m.plugin_id = r.value ->> 'hoster'))
               )",
        )
        .bind(status::QUEUED)
        .bind(serde_json::to_string(routes)?)
        .execute(&self.db)
        .await?
        .rows_affected();
        if changed > 0 {
            self.events.changed(Topic::Downloads);
        }
        Ok(())
    }

    /// Whether the scheduler would immediately start `d` again despite a `TransferWait`
    /// (paid route covering the hoster, unblocked mirror, or active unblocked route).
    pub(crate) async fn would_restart_despite_hold(&self, d: &Download) -> Result<bool> {
        let proxy_id = db::get_package(&self.db, d.package_id)
            .await?
            .and_then(|p| p.proxy_id);
        let paid = self.paid_routes().await?;
        let Some(plugin) = d.plugin_id.as_deref().and_then(|id| self.plugins.get(id)) else {
            return Ok(true);
        };
        if paid.covers_hoster(Some(&plugin)) {
            return Ok(true);
        }
        let route = HosterRoute {
            hoster: plugin.id.clone(),
            proxy_id,
        };
        let now = now_ms();
        let blocked = self
            .transfer_holds
            .blocking_for(&route, plugin.max_free_downloads, now)
            .is_some();
        if !blocked {
            return Ok(self.transfer_holds.has_active(&route));
        }
        let mirrors = mirror::of(self, d.id).await?;
        let has_open_mirror = mirrors.iter().any(|m| {
            if m.online == "offline" {
                return false;
            }
            let Some(mp) = m.plugin_id.as_deref().and_then(|id| self.plugins.get(id)) else {
                return true;
            };
            if paid.covers_hoster(Some(&mp)) {
                return true;
            }
            let mroute = HosterRoute {
                hoster: mp.id.clone(),
                proxy_id,
            };
            self.transfer_holds
                .blocking_for(&mroute, mp.max_free_downloads, now)
                .is_none()
        });
        Ok(has_open_mirror)
    }
}
