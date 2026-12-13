mod common;

use std::sync::atomic::Ordering;
use std::time::Duration;

use railgun::config::{Snapshot, UpstreamId};
use railgun::pool::Pool;

const UP: UpstreamId = UpstreamId(0);

fn rt<F: std::future::Future>(f: F) -> F::Output {
    compio::runtime::Runtime::new().unwrap().block_on(f)
}

fn pool() -> Pool {
    Pool::new(512, Duration::from_secs(30), Duration::from_secs(5))
}

#[test]
fn reuses_released_connection() {
    let (addr, accepted) = common::start_counting_origin();
    rt(async {
        let p = pool();
        for i in 0..10 {
            let up = p.acquire(UP, &[addr]).await.unwrap();
            assert_eq!(up.reused, i > 0, "iteration {i}");
            p.release(up);
        }
    });
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(accepted.load(Ordering::SeqCst), 1);
}

#[test]
fn expired_idle_is_not_reused() {
    let (addr, accepted) = common::start_counting_origin();
    rt(async {
        let p = Pool::new(512, Duration::from_millis(50), Duration::from_secs(5));
        let up = p.acquire(UP, &[addr]).await.unwrap();
        p.release(up);
        compio::time::sleep(Duration::from_millis(100)).await;
        let up = p.acquire(UP, &[addr]).await.unwrap();
        assert!(!up.reused);
    });
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(accepted.load(Ordering::SeqCst), 2);
}

#[test]
fn idle_cap_is_respected() {
    let (addr, _) = common::start_counting_origin();
    rt(async {
        let p = Pool::new(2, Duration::from_secs(30), Duration::from_secs(5));
        let a = p.acquire(UP, &[addr]).await.unwrap();
        let b = p.acquire(UP, &[addr]).await.unwrap();
        let c = p.acquire(UP, &[addr]).await.unwrap();
        p.release(a);
        p.release(b);
        p.release(c);
        assert_eq!(p.idle_count(addr), 2);
    });
}

#[test]
fn down_member_is_skipped_until_backoff_expires() {
    let (live, _) = common::start_counting_origin();
    let dead = common::dead_addr();
    rt(async {
        let p = pool();
        let up = p.acquire(UP, &[dead, live]).await.unwrap();
        assert_eq!(up.member(), live);
        assert!(p.is_down(dead));
        assert!(!p.is_down(live));
        // Round robin would start at `dead` next; it must be skipped.
        let up2 = p.acquire(UP, &[dead, live]).await.unwrap();
        assert_eq!(up2.member(), live);
        compio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            !p.is_down(dead),
            "50 ms initial backoff should have expired"
        );
    });
}

#[test]
fn all_members_down_is_an_error() {
    let dead = common::dead_addr();
    rt(async {
        let p = pool();
        assert!(p.acquire(UP, &[dead]).await.is_err());
    });
}

#[test]
fn round_robin_spreads_across_members() {
    let (a, ca) = common::start_counting_origin();
    let (b, cb) = common::start_counting_origin();
    rt(async {
        let p = pool();
        let mut held = Vec::new();
        for _ in 0..4 {
            held.push(p.acquire(UP, &[a, b]).await.unwrap());
        }
    });
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(ca.load(Ordering::SeqCst), 2);
    assert_eq!(cb.load(Ordering::SeqCst), 2);
}

#[test]
fn prune_drops_removed_members() {
    let (addr, _) = common::start_counting_origin();
    let snapshot = Snapshot::from_toml(common::NO_ROUTES, 2).unwrap();
    rt(async {
        let p = pool();
        let up = p.acquire(UP, &[addr]).await.unwrap();
        p.release(up);
        assert_eq!(p.idle_count(addr), 1);
        p.prune(&snapshot);
        assert_eq!(p.idle_count(addr), 0);
    });
}
