//! Regression tests for PR #251 review findings:
//! 1. Mirror temporary error on a held hoster must keep its retry backoff (no tight loop).
//! 2. Multihoster refusal falling back to `{ parallel: true }` must back off and wake on finish.
//! 3. Timed probe on a mirrored download must claim the probe slot, back off, and wake on finish.
//! 4. `maxFreeDownloads` without `serial` must hold concurrent downloads while still resolving.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

use super::super::engine_tests::range_server;
use super::super::{AddLinks, HosterRoute};
use super::{gated_server, setup_engine, wait_status};
use crate::db::{self, status};
use crate::util::now_ms;

async fn counter_server(routes: Vec<(&'static str, Arc<AtomicU64>, u64)>) -> String {
    let mut router = axum::Router::new();
    for (path, counter, delay_ms) in routes {
        router = router.route(
            path,
            axum::routing::get(move || {
                let n = counter.fetch_add(1, Ordering::SeqCst);
                async move {
                    if delay_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    }
                    n.to_string()
                }
            }),
        );
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    format!("http://{addr}")
}

#[tokio::test(flavor = "multi_thread")]
async fn mirror_temporary_error_on_held_hoster_does_not_loop() {
    let other_calls = Arc::new(AtomicU64::new(0));
    let api = counter_server(vec![("/other", other_calls.clone(), 0)]).await;
    let (release_tx, release_rx) = watch::channel(false);
    let gated = gated_server(release_rx).await;
    let fast = format!(
        "{}/file.bin",
        range_server(Arc::new(vec![7; 100]), Arc::default()).await
    );
    let one = r#"var __plugin = { default: { id: "one", name: "One", version: 1, serial: true,
        maxFreeDownloads: 1, domains: ["one.test"], matches: [/https?:\/\/one\.test\//],
        async resolve(link) { return { url: link.split("?to=")[1], free: true }; } } };"#
        .to_string();
    let other = format!(
        r#"var __plugin = {{ default: {{ id: "other", name: "Other", version: 1,
            domains: ["other.test"], matches: [/https?:\/\/other\.test\//],
            async resolve(link, ctx) {{
                await ctx.http.get("{api}/other");
                const e = new Error("temp error"); e.haulKind = "temporary"; throw e;
            }} }} }};"#
    );
    let dir = tempfile::tempdir().unwrap();
    let e = setup_engine(dir.path(), &[("one", one), ("other", other)], 2).await;
    let p1 = e
        .add_links(AddLinks {
            links: format!("https://one.test/1?to={gated}"),
            start: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let id1 = e.package_ids(p1).await.unwrap()[0];
    wait_status(&e, id1, status::DOWNLOADING).await;
    let p2 = e
        .add_links(AddLinks {
            links: format!("https://one.test/2?to={fast}"),
            start: false,
            ..Default::default()
        })
        .await
        .unwrap();
    let id2 = e.package_ids(p2).await.unwrap()[0];
    sqlx::query("INSERT INTO download_mirrors(download_id, url, plugin_id, online) VALUES(?, 'https://other.test/2', 'other', 'online')")
        .bind(id2)
        .execute(&e.db)
        .await
        .unwrap();
    e.start_package(p2).await.unwrap();
    for _ in 0..100 {
        if other_calls.load(Ordering::SeqCst) >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(other_calls.load(Ordering::SeqCst), 1);
    let d2 = db::get_download(&e.db, id2).await.unwrap().unwrap();
    assert_eq!((d2.status.as_str(), d2.attempts), (status::QUEUED, 1));
    assert!(d2.retry_at.is_some_and(|t| t > now_ms()));
    let _ = release_tx.send(true);
    wait_status(&e, id1, status::FINISHED).await;
    sqlx::query("UPDATE downloads SET retry_at = NULL WHERE id = ?")
        .bind(id2)
        .execute(&e.db)
        .await
        .unwrap();
    e.wake();
    wait_status(&e, id2, status::FINISHED).await;
    e.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn multihoster_refusal_with_parallel_limit_does_not_loop() {
    let mh_calls = Arc::new(AtomicU64::new(0));
    let one_calls = Arc::new(AtomicU64::new(0));
    let api = counter_server(vec![
        ("/mh", mh_calls.clone(), 0),
        ("/one", one_calls.clone(), 0),
    ])
    .await;
    let (release_tx, release_rx) = watch::channel(false);
    let gated = gated_server(release_rx).await;
    let one = format!(
        r#"var __plugin = {{ default: {{ id: "one", name: "One", version: 1,
            domains: ["one.test"], matches: [/https?:\/\/one\.test\//],
            async resolve(link, ctx) {{
                const r = await ctx.http.get("{api}/one");
                if (r.body === "1") {{
                    const e = new Error("slots full");
                    e.haulKind = "temporary"; e.haulWait = 900; e.haulScope = "hoster"; e.haulParallel = true;
                    throw e;
                }}
                return {{ url: link.split("?to=")[1], free: true }};
            }} }} }};"#
    );
    let mh = format!(
        r#"var __plugin = {{ default: {{ id: "mh", name: "MH", version: 1,
            multihoster: true, accountRequired: true, matches: [],
            async resolve(link, ctx) {{
                await ctx.http.get("{api}/mh");
                const e = new Error("not supported"); e.haulKind = "temporary"; throw e;
            }} }} }};"#
    );
    let dir = tempfile::tempdir().unwrap();
    let e = setup_engine(dir.path(), &[("one", one), ("mh", mh)], 2).await;
    let p1 = e
        .add_links(AddLinks {
            links: format!("https://one.test/1?to={gated}"),
            start: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let id1 = e.package_ids(p1).await.unwrap()[0];
    wait_status(&e, id1, status::DOWNLOADING).await;
    sqlx::query(
        "INSERT INTO accounts(plugin_id, user, secret, enabled, status, premium, hosts, created_at)
         VALUES('mh', 'u', ?, 1, 'valid', 1, '[\"one.test\"]', 0)",
    )
    .bind(e.secrets.encrypt("pw").unwrap())
    .execute(&e.db)
    .await
    .unwrap();
    let p2 = e
        .add_links(AddLinks {
            links: format!("https://one.test/2?to={gated}"),
            start: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let id2 = e.package_ids(p2).await.unwrap()[0];
    for _ in 0..100 {
        if mh_calls.load(Ordering::SeqCst) >= 1 && one_calls.load(Ordering::SeqCst) >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(mh_calls.load(Ordering::SeqCst), 1);
    assert_eq!(one_calls.load(Ordering::SeqCst), 2);
    let d2 = db::get_download(&e.db, id2).await.unwrap().unwrap();
    assert_eq!(
        (d2.status.as_str(), d2.attempts, d2.error.as_deref()),
        (status::QUEUED, 0, None)
    );
    assert!(d2.retry_at.is_some_and(|t| t > now_ms() + 30_000));
    let _ = release_tx.send(true);
    wait_status(&e, id1, status::FINISHED).await;
    wait_status(&e, id2, status::FINISHED).await;
    e.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn timed_probe_on_mirrored_download_backs_off_without_looping() {
    let rg_calls = Arc::new(AtomicU64::new(0));
    let other_calls = Arc::new(AtomicU64::new(0));
    let api = counter_server(vec![
        ("/rg", rg_calls.clone(), 0),
        ("/other", other_calls.clone(), 0),
    ])
    .await;
    let (release_tx, release_rx) = watch::channel(false);
    let gated = gated_server(release_rx).await;
    let rg = format!(
        r#"var __plugin = {{ default: {{ id: "rg", name: "RapidGator", version: 1, serial: true,
            maxFreeDownloads: 1, freeParallelAfterSecs: 1,
            domains: ["rg.test"], matches: [/https?:\/\/rg\.test\//],
            async resolve(link, ctx) {{
                const r = await ctx.http.get("{api}/rg");
                if (r.body === "1") {{
                    const e = new Error("one file at a time");
                    e.haulKind = "temporary"; e.haulWait = 900; e.haulScope = "hoster"; e.haulParallel = true;
                    throw e;
                }}
                return {{ url: link.split("?to=")[1], free: true }};
            }} }} }};"#
    );
    let other = format!(
        r#"var __plugin = {{ default: {{ id: "other", name: "Other", version: 1,
            domains: ["other.test"], matches: [/https?:\/\/other\.test\//],
            async resolve(link, ctx) {{
                await ctx.http.get("{api}/other");
                const e = new Error("gone"); e.haulKind = "offline"; throw e;
            }} }} }};"#
    );
    let dir = tempfile::tempdir().unwrap();
    let e = setup_engine(dir.path(), &[("rg", rg), ("other", other)], 2).await;
    e.transfer_holds.set_probe_backoff_ms(60_000);
    let p1 = e
        .add_links(AddLinks {
            links: format!("https://rg.test/1?to={gated}"),
            start: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let id1 = e.package_ids(p1).await.unwrap()[0];
    wait_status(&e, id1, status::DOWNLOADING).await;
    // Wait until RapidGator's timed probe window has elapsed.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let p2 = e
        .add_links(AddLinks {
            links: format!("https://rg.test/2?to={gated}"),
            start: false,
            ..Default::default()
        })
        .await
        .unwrap();
    let id2 = e.package_ids(p2).await.unwrap()[0];
    sqlx::query("INSERT INTO download_mirrors(download_id, url, plugin_id, online) VALUES(?, 'https://other.test/2', 'other', 'online')")
        .bind(id2)
        .execute(&e.db)
        .await
        .unwrap();
    e.start_package(p2).await.unwrap();
    for _ in 0..100 {
        if rg_calls.load(Ordering::SeqCst) >= 2 && other_calls.load(Ordering::SeqCst) >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(rg_calls.load(Ordering::SeqCst), 2);
    assert_eq!(other_calls.load(Ordering::SeqCst), 1);
    let block = e
        .transfer_holds
        .blocking_for(
            &HosterRoute {
                hoster: "rg".into(),
                proxy_id: None,
            },
            Some(1),
            now_ms(),
        )
        .unwrap();
    assert!(block.retry_at.is_some_and(|t| t > now_ms() + 30_000));
    let d2 = db::get_download(&e.db, id2).await.unwrap().unwrap();
    assert!(d2.retry_at.is_some_and(|t| t > now_ms() + 30_000));
    let _ = release_tx.send(true);
    wait_status(&e, id1, status::FINISHED).await;
    wait_status(&e, id2, status::FINISHED).await;
    e.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn max_free_downloads_holds_without_serial_while_resolving() {
    let calls = Arc::new(AtomicU64::new(0));
    let api = counter_server(vec![("/slow", calls.clone(), 250)]).await;
    let (release_tx, release_rx) = watch::channel(false);
    let gated = gated_server(release_rx).await;
    let ddl = format!(
        r#"var __plugin = {{ default: {{ id: "ddl", name: "DDL", version: 1,
            maxFreeDownloads: 1, domains: ["ddl.test"], matches: [/https?:\/\/ddl\.test\//],
            async resolve(link, ctx) {{
                await ctx.http.get("{api}/slow");
                return {{ url: link.split("?to=")[1], free: true }};
            }} }} }};"#
    );
    let dir = tempfile::tempdir().unwrap();
    let e = setup_engine(dir.path(), &[("ddl", ddl)], 2).await;
    let pkg = e
        .add_links(AddLinks {
            links: format!("https://ddl.test/1?to={gated}\nhttps://ddl.test/2?to={gated}"),
            start: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let ids = e.package_ids(pkg).await.unwrap();
    wait_status(&e, ids[0], status::DOWNLOADING).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        db::get_download(&e.db, ids[1])
            .await
            .unwrap()
            .unwrap()
            .status,
        status::QUEUED
    );
    let _ = release_tx.send(true);
    wait_status(&e, ids[0], status::FINISHED).await;
    wait_status(&e, ids[1], status::FINISHED).await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    e.shutdown().await;
}
