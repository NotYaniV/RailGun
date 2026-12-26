//! Coarse per-core timeouts for I/O.
//!
//! Nearly every timeout is armed and then never fires, so arming has to be the
//! cheap part. A precise timer per operation costs an ordered-map insert and
//! remove plus several clock reads; here it is one coarse clock read and one
//! slot in a per-core table. A sweeper task sleeps until the earliest deadline
//! it has seen and wakes whatever has expired. Timeouts never fire early and
//! fire at most about `RESOLUTION` late.

use std::cell::{Cell, RefCell};
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use futures_util::future::select;

/// Milliseconds between sweeps at the fastest, and so the timeouts' accuracy.
const RESOLUTION: u64 = 50;
/// How far the coarse clock may lag (one kernel tick at 100 Hz).
const CLOCK_LAG: u64 = 10;
/// Slot deadline meaning "expired; its waiter has been woken".
const EXPIRED: u64 = 0;
/// Slot deadline of a free slot, and the sweep time when nothing is armed.
const NEVER: u64 = u64::MAX;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Elapsed;

struct Slot {
    deadline: u64,
    waker: Option<Waker>,
}

struct Timers {
    slots: RefCell<Vec<Slot>>,
    free: RefCell<Vec<usize>>,
    /// When the sweeper runs next.
    next_sweep: Cell<u64>,
    sweeper_running: Cell<bool>,
    sweeper: RefCell<Option<Waker>>,
}

thread_local! {
    static TIMERS: Timers = const {
        Timers {
            slots: RefCell::new(Vec::new()),
            free: RefCell::new(Vec::new()),
            next_sweep: Cell::new(NEVER),
            sweeper_running: Cell::new(false),
            sweeper: RefCell::new(None),
        }
    };
}

/// Monotonic milliseconds, from a clock that is a plain memory read.
#[cfg(target_os = "linux")]
fn now_ms() -> u64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::MonotonicCoarse);
    t.tv_sec as u64 * 1000 + t.tv_nsec as u64 / 1_000_000
}

#[cfg(not(target_os = "linux"))]
fn now_ms() -> u64 {
    use std::sync::OnceLock;
    use std::time::Instant;
    static START: OnceLock<Instant> = OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_millis() as u64 + 1
}

/// Run `fut`, giving up (and dropping it) once `limit` has passed.
pub async fn timeout<F: Future>(limit: Duration, fut: F) -> Result<F::Output, Elapsed> {
    let mut fut = pin!(fut);
    let mut armed = Armed(None);
    poll_fn(|cx| {
        if let Poll::Ready(v) = fut.as_mut().poll(cx) {
            return Poll::Ready(Ok(v));
        }
        armed.poll(limit, cx).map(|()| Err(Elapsed))
    })
    .await
}

/// A slot in the table, armed on first poll and freed on drop.
struct Armed(Option<usize>);

impl Armed {
    fn poll(&mut self, limit: Duration, cx: &mut Context<'_>) -> Poll<()> {
        TIMERS.with(|t| {
            let Some(i) = self.0 else {
                self.0 = Some(t.arm(limit, cx.waker()));
                return Poll::Pending;
            };
            let slot = &mut t.slots.borrow_mut()[i];
            if slot.deadline == EXPIRED {
                return Poll::Ready(());
            }
            match &slot.waker {
                Some(w) if w.will_wake(cx.waker()) => {}
                _ => slot.waker = Some(cx.waker().clone()),
            }
            Poll::Pending
        })
    }
}

impl Drop for Armed {
    fn drop(&mut self) {
        let Some(i) = self.0 else { return };
        // Dropping the waker can drop a task; do it with nothing borrowed.
        let waker = TIMERS.with(|t| {
            let slot = &mut t.slots.borrow_mut()[i];
            slot.deadline = NEVER;
            t.free.borrow_mut().push(i);
            slot.waker.take()
        });
        drop(waker);
    }
}

impl Timers {
    fn arm(&self, limit: Duration, waker: &Waker) -> usize {
        let now = now_ms();
        let limit = u64::try_from(limit.as_millis()).unwrap_or(NEVER);
        let deadline = now.saturating_add(limit).saturating_add(CLOCK_LAG);
        let slot = Slot {
            deadline: deadline.min(NEVER - 1),
            waker: Some(waker.clone()),
        };
        let i = {
            let mut slots = self.slots.borrow_mut();
            match self.free.borrow_mut().pop() {
                Some(i) => {
                    slots[i] = slot;
                    i
                }
                None => {
                    slots.push(slot);
                    slots.len() - 1
                }
            }
        };
        if !self.sweeper_running.replace(true) {
            self.next_sweep.set(NEVER);
            compio::runtime::spawn(sweep()).detach();
        } else if self.next_sweep.get() > deadline.max(now + RESOLUTION) {
            // Rare: most deadlines are later than the sweep already planned.
            self.next_sweep.set(EXPIRED);
            if let Some(w) = self.sweeper.borrow_mut().take() {
                w.wake();
            }
        }
        i
    }

    /// Expire what is due and return when to sweep again.
    fn expire(&self, now: u64) -> u64 {
        let mut due = Vec::new();
        let mut earliest = NEVER;
        for slot in self.slots.borrow_mut().iter_mut() {
            if slot.deadline == EXPIRED {
                continue;
            } else if slot.deadline <= now {
                slot.deadline = EXPIRED;
                due.extend(slot.waker.take());
            } else {
                earliest = earliest.min(slot.deadline);
            }
        }
        due.into_iter().for_each(Waker::wake);
        if earliest == NEVER {
            NEVER
        } else {
            earliest.max(now + RESOLUTION)
        }
    }
}

async fn sweep() {
    /// The task dies with its runtime; the next one on this thread needs its own.
    struct Running;
    impl Drop for Running {
        fn drop(&mut self) {
            let _ = TIMERS.try_with(|t| t.sweeper_running.set(false));
        }
    }
    let _running = Running;
    loop {
        let now = now_ms();
        let next = TIMERS.with(|t| {
            let next = t.expire(now);
            t.next_sweep.set(next);
            next
        });
        let kicked = pin!(poll_fn(|cx| {
            TIMERS.with(|t| {
                if t.next_sweep.get() == EXPIRED {
                    return Poll::Ready(());
                }
                *t.sweeper.borrow_mut() = Some(cx.waker().clone());
                Poll::Pending
            })
        }));
        if next == NEVER {
            kicked.await;
        } else {
            let sleep = pin!(compio::time::sleep(Duration::from_millis(next - now)));
            select(kicked, sleep).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::{pending, ready};
    use std::time::Instant;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    /// Generous: CI machines stall. What matters is "never early" and that a
    /// short timeout does not wait for a long one's sweep.
    const SLACK: Duration = Duration::from_millis(1000);

    #[test]
    fn fires_on_time_whatever_is_already_armed() {
        // Twice: the second runtime on this thread needs its own sweeper.
        for _ in 0..2 {
            compio::runtime::Runtime::new().unwrap().block_on(async {
                let start = Instant::now();
                let long = pin!(timeout(ms(60_000), pending::<()>()));
                let short = pin!(async {
                    // Let the long one be armed and the sweeper go to sleep on it.
                    compio::time::sleep(ms(20)).await;
                    for limit in [ms(120), ms(0), ms(200)] {
                        let t = Instant::now();
                        assert_eq!(timeout(limit, pending::<()>()).await, Err(Elapsed));
                        let took = t.elapsed();
                        assert!(took >= limit && took < limit + SLACK, "{limit:?}: {took:?}");
                    }
                });
                select(long, short).await;
                assert!(start.elapsed() < ms(320) + SLACK * 3);
            });
        }
    }

    #[test]
    fn ready_result_wins_and_slots_are_reused() {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            assert_eq!(timeout(ms(0), ready(7)).await, Ok(7));
            for _ in 0..100 {
                let r = timeout(ms(5000), compio::time::sleep(ms(1))).await;
                assert_eq!(r, Ok(()));
            }
            TIMERS.with(|t| {
                assert_eq!(t.slots.borrow().len(), 1);
                assert_eq!(t.free.borrow().len(), 1);
            });
        });
    }

    #[test]
    fn many_expire_together() {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let all = (0..500).map(|i| timeout(ms(50 + i % 50), pending::<()>()));
            let start = Instant::now();
            let r = futures_util::future::join_all(all).await;
            assert!(r.iter().all(|r| *r == Err(Elapsed)));
            assert!(start.elapsed() < ms(100) + SLACK);
        });
    }
}
