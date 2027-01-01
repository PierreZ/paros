//! The check of the end of a run, on a made-up system: each planted break of it is red,
//! and names what is open.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use journal_sim::end::{AGAIN, Budget, During, End, LOOKS, Left, Open, QUIET_FOR, Settled};
use moonpool_sim::{
    SimContext, SimulationBuilder, SimulationError, SimulationResult, TimeProvider, Workload,
};

const PACE: Duration = Duration::from_secs(2);

/// Work that takes much longer than the budget.
const SLOW: Work = Work {
    passes: 1,
    writes: false,
    steps: 20,
    pause: Duration::from_secs(30),
    ends: true,
};

/// What a look of the made-up system finds: it gets the time since the start of the check
/// and the number of the look, from 1.
type Look = fn(Duration, u32) -> Vec<Open>;

/// A made-up system.
struct Fake {
    start: Duration,
    look: Look,
    looks: u32,
    odd: Odd,
    during: Vec<During>,
    /// What was going on at the last look before each help.
    helped: Vec<During>,
}

/// What a made-up system does that most of them do not.
#[derive(Clone, Copy, Default)]
struct Odd {
    /// It shows its state for the last time then, after the start.
    silent_from: Option<Duration>,
    /// The time that a look at it takes.
    takes: Duration,
    /// It is not settled before it got this much help.
    needs_help: usize,
    /// The time that passes between the first settled state and the last work.
    pause: Duration,
    /// How many readers read beside the last work.
    readers: u32,
    /// The first reader gets no answer.
    starves: bool,
    /// The last work starts at the first settled look.
    once: bool,
}

#[async_trait]
impl Settled for Fake {
    async fn look(&mut self, ctx: &SimContext, during: During) -> Vec<Open> {
        self.looks += 1;
        self.during.push(during);
        let now = ctx.time().now().saturating_sub(self.start);
        let mut open = (self.look)(now, self.looks);
        if self.helped.len() < self.odd.needs_help {
            open.push(Open::new("spare", "the spare waits for help"));
        }
        let _ = ctx.time().sleep(self.odd.takes).await;
        open
    }

    fn speaks_of(&self, now: Duration) -> Duration {
        let silent = self.odd.silent_from.map(|from| self.start + from);
        silent.map_or(now, |silent| silent.min(now))
    }

    async fn help(&mut self, _ctx: &SimContext, _end: Duration) {
        self.helped.extend(self.during.last());
    }

    fn pace(&self) -> Duration {
        PACE
    }
}

/// How one end went.
#[derive(Clone, Debug)]
struct Went {
    /// The error, or none for a green end.
    red: Option<String>,
    took: Duration,
    looks: u32,
    during: Vec<During>,
    helped: Vec<During>,
    silence: Duration,
}

impl Went {
    /// The error of a red end.
    fn red(&self) -> &str {
        self.red.as_deref().expect("the end is red")
    }
}

/// The last work of a run: at least `passes` passes, and one more while the system changed
/// since the last one started. Each pass gets `steps` answers, one after each `pause`. The
/// last one of `passes` then `ends`, or gets no answer any more.
#[derive(Clone, Copy)]
struct Work {
    passes: u32,
    /// The first pass writes to the system. The others only read.
    writes: bool,
    steps: u32,
    pause: Duration,
    ends: bool,
}

struct Ends {
    look: Look,
    work: Option<Work>,
    odd: Odd,
    went: Arc<Mutex<Option<Went>>>,
}

#[async_trait]
impl Workload for Ends {
    fn name(&self) -> &'static str {
        "the end of a made-up run"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let start = ctx.time().now();
        let budget = Budget::from_last_fault(ctx);
        let mut fake = Fake {
            start,
            look: self.look,
            looks: 0,
            odd: self.odd,
            during: Vec::new(),
            helped: Vec::new(),
        };
        let mut end = End::new(ctx, &mut fake, &budget);
        let left = Left::new(ctx, &budget);
        let ended = async {
            // An answer that comes before the run is settled gives it no time.
            left.says("an early call", "it goes on");
            let early = async {
                for _ in 0..100 {
                    let _ = ctx.time().sleep(secs(1)).await;
                    left.advances("an early call");
                }
                std::future::pending::<()>().await;
            };
            let settled = async {
                if self.odd.once {
                    end.reaches().await
                } else {
                    end.settle().await
                }
            };
            moonpool_sim::select! {
                settled = settled => settled?,
                () = early => unreachable!("the answers end no run"),
            }
            left.done("an early call");
            let Some(work) = self.work else {
                return Ok(());
            };
            let _ = ctx.time().sleep(self.odd.pause).await;
            for pass in 1.. {
                let started = ctx.time().now();
                let works = async {
                    for step in 0..work.steps {
                        left.says("the writer", format!("{step} of {} writes", work.steps));
                        let _ = ctx.time().sleep(work.pause).await;
                        left.advances("the writer");
                    }
                    if !work.ends && pass == work.passes {
                        left.says("the writer", "no answer");
                        std::future::pending::<()>().await;
                    }
                    left.done("the writer");
                };
                // Three answers for each reader, in half the time that an answer of the
                // writer takes.
                let (odd, left) = (self.odd, &left);
                let reads = (0..odd.readers).map(|reader| async move {
                    let who = format!("reader {reader}");
                    left.says(&who, "a read");
                    if odd.starves && reader == 0 {
                        std::future::pending::<()>().await;
                    }
                    for _ in 0..3 {
                        let _ = ctx.time().sleep(work.pause / 2).await;
                        left.advances(&who);
                    }
                    left.done(&who);
                });
                let works = async {
                    futures::join!(works, futures::future::join_all(reads));
                    Ok(())
                };
                if work.writes && pass == 1 {
                    end.writes(left, works).await?;
                } else {
                    end.reads(left, works).await?;
                }
                end.settle().await?;
                let unchanged = end.settled_since().is_some_and(|since| since <= started);
                if pass >= work.passes && unchanged {
                    break;
                }
            }
            Ok(())
        }
        .await;
        *self.went.lock().expect("one task") = Some(Went {
            red: ended.err().map(|error: SimulationError| error.to_string()),
            took: ctx.time().now().saturating_sub(start),
            looks: fake.looks,
            during: fake.during,
            helped: fake.helped,
            silence: budget.longest_silence(ctx),
        });
        Ok(())
    }
}

/// Runs the end of a run where a look finds `look`.
fn ends(look: Look, work: Option<Work>) -> Went {
    odd_ends(look, work, Odd::default())
}

/// [`ends`], on a system that is `odd`.
fn odd_ends(look: Look, work: Option<Work>, odd: Odd) -> Went {
    let went = Arc::new(Mutex::new(None));
    let of_run = Arc::clone(&went);
    let report = SimulationBuilder::new()
        .workload_factory(move || {
            Box::new(Ends {
                look,
                work,
                odd,
                went: Arc::clone(&of_run),
            })
        })
        .set_iterations(1)
        .run()
        .expect("the simulation is configured");
    assert!(report.seeds_failing.is_empty(), "{report:?}");
    let went = went.lock().expect("one run").take();
    went.expect("the run ended")
}

fn open(name: &'static str) -> Open {
    Open::new(name, format!("the {name} is late"))
}

fn secs(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

#[test]
fn three_looks_in_a_row_one_pace_apart_are_green() {
    let went = ends(|_, _| Vec::new(), None);
    assert_eq!(went.red, None);
    assert_eq!(went.looks, LOOKS);
    assert!(
        (PACE * 2..PACE * 2 + AGAIN).contains(&went.took),
        "{went:?}"
    );
}

/// The pace counts from the start of a look to the start of the next one.
#[test]
fn slow_looks_are_one_pace_apart_from_start_to_start() {
    let slow = |takes| {
        let odd = Odd {
            takes,
            ..Odd::default()
        };
        odd_ends(|_, _| Vec::new(), None, odd)
    };
    let went = slow(PACE / 2);
    assert_eq!((went.red, went.looks), (None, LOOKS));
    assert!(went.took >= PACE * 2 + PACE / 2, "{:?}", went.took);
    assert!(went.took < PACE * 3, "{:?}", went.took);
    // A look that is longer than the pace: no two of them run at one time.
    let went = slow(PACE * 2);
    assert_eq!((went.red, went.looks), (None, LOOKS));
    assert!(went.took >= PACE * 6, "{:?}", went.took);
}

/// What a look finds counts only when the look ends within the budget.
#[test]
fn a_look_that_ends_after_the_budget_is_red() {
    let odd = Odd {
        takes: QUIET_FOR / 2,
        ..Odd::default()
    };
    let went = odd_ends(|_, _| Vec::new(), None, odd);
    assert!(went.red().contains("did not settle"), "{}", went.red());
}

#[test]
fn a_run_that_never_settles_names_each_open_condition() {
    let went = ends(|_, _| vec![open("disk"), open("leader")], None);
    let red = went.red();
    assert!(red.contains("within 120s after the last fault"), "{red}");
    assert!(red.contains("seen settled 0 of 3 times"), "{red}");
    assert!(
        red.contains("disk: the disk is late; leader: the leader is late"),
        "{red}"
    );
    assert!(
        (QUIET_FOR..QUIET_FOR + PACE).contains(&went.took),
        "{went:?}"
    );
}

#[test]
fn a_run_that_is_settled_one_look_in_two_is_red() {
    let one_in_two: Look = |_, look| {
        if look % 2 == 0 {
            vec![open("leader")]
        } else {
            Vec::new()
        }
    };
    let went = ends(one_in_two, None);
    let red = went.red();
    assert!(red.contains("seen settled 1 of 3 times"), "{red}");
    assert!(red.contains("leader: the leader is late"), "{red}");
}

#[test]
fn a_run_that_settles_just_after_the_budget_is_red() {
    // The third look comes after the end.
    let went = ends(
        |now, _| {
            if now + secs(3) < QUIET_FOR {
                vec![open("leader")]
            } else {
                Vec::new()
            }
        },
        None,
    );
    let red = went.red();
    assert!(red.contains("seen settled 3 of 3 times"), "{red}");
    assert!(red.contains("nothing now, and at"), "{red}");
    assert!(red.contains("leader: the leader is late"), "{red}");
}

#[test]
fn a_condition_that_opens_during_the_last_work_is_red() {
    let work = Work {
        passes: 1,
        writes: false,
        steps: 1,
        pause: secs(20),
        ends: true,
    };
    let late: Look = |now, _| {
        if now > secs(10) {
            vec![open("copies")]
        } else {
            Vec::new()
        }
    };
    let went = ends(late, Some(work));
    let red = went.red();
    assert!(
        red.contains(
            "after it was settled once: of the 120s from the last fault, it was not settled"
        ),
        "{red}"
    );
    assert!(red.contains("copies: the copies is late"), "{red}");
    assert!(went.during.contains(&During::Read));
}

#[test]
fn a_condition_that_opens_and_closes_during_the_last_work_starts_the_count_again() {
    let work = Work {
        passes: 1,
        writes: false,
        steps: 1,
        pause: secs(20),
        ends: true,
    };
    let late: Look = |now, _| {
        if (secs(18)..secs(22)).contains(&now) {
            vec![open("copies")]
        } else {
            Vec::new()
        }
    };
    let went = ends(late, Some(work));
    assert_eq!(went.red, None);
    // Three new looks from second 22 on, and not the one look of a run that stayed settled.
    assert!(went.took >= secs(22) + PACE * 2, "{went:?}");
    let steady = ends(|_, _| Vec::new(), Some(work));
    assert!(steady.took < secs(24) + PACE, "{steady:?}");
}

/// The work that starts at the first settled look: the three looks in a row after it decide, and
/// the clock runs until then.
#[test]
fn a_run_that_starts_its_last_work_at_one_look_must_settle_after_it() {
    let work = |pause| Work {
        passes: 1,
        writes: false,
        steps: 1,
        pause,
        ends: true,
    };
    let once = Odd {
        once: true,
        ..Odd::default()
    };
    let steady = odd_ends(|_, _| Vec::new(), Some(work(AGAIN)), once);
    assert_eq!((steady.red.as_deref(), steady.looks), (None, LOOKS + 1));
    assert!(steady.took >= PACE * 2, "{steady:?}");

    // Settled at the first look, and not at the end of the work.
    let late: Look = |now, _| {
        if now > secs(1) {
            vec![open("copies")]
        } else {
            Vec::new()
        }
    };
    let went = odd_ends(late, Some(work(secs(3))), once);
    let red = went.red();
    assert!(red.contains("within 120s after the last fault"), "{red}");
    assert!(red.contains("copies: the copies is late"), "{red}");
}

/// One write with its answer after `seconds`, in a run that starts it at the first settled look.
fn writes_at_one_look(look: Look, seconds: u64) -> Went {
    let work = Work {
        passes: 1,
        writes: true,
        steps: 1,
        pause: secs(seconds),
        ends: true,
    };
    let once = Odd {
        once: true,
        ..Odd::default()
    };
    odd_ends(look, Some(work), once)
}

/// A system that falls out just after the one settled look gets no time for it while a write
/// waits for its answer.
#[test]
fn the_writes_are_charged_in_a_run_that_never_settled() {
    let at_once: Look = |now, _| {
        if (secs(1)..secs(200)).contains(&now) {
            vec![open("copies")]
        } else {
            Vec::new()
        }
    };
    // Three settled looks beside the write are no proof.
    let later: Look = |now, _| {
        if (secs(10)..secs(200)).contains(&now) {
            vec![open("copies")]
        } else {
            Vec::new()
        }
    };
    for late in [at_once, later] {
        let went = writes_at_one_look(late, 110);
        let red = went.red();
        assert!(red.contains("copies: the copies is late"), "{red}");
        assert!(went.took < secs(122), "{went:?}");
    }
}

/// A look beside a write can not see what the write leaves behind.
#[test]
fn the_looks_before_the_end_of_the_writes_prove_nothing() {
    let went = writes_at_one_look(|_, _| Vec::new(), 9);
    assert_eq!(went.red, None);
    assert!(went.took >= secs(9) + PACE * 2, "{went:?}");

    // Settled at each look during the write and at the first one after it.
    let late: Look = |now, _| {
        if now > secs(10) {
            vec![open("copies")]
        } else {
            Vec::new()
        }
    };
    let went = writes_at_one_look(late, 9);
    let red = went.red();
    assert!(red.contains("within 120s after the last fault"), "{red}");
    assert!(red.contains("copies: the copies is late"), "{red}");
}

/// The world changes on its own, and only a look that reads it again sees it.
#[test]
fn each_look_reads_the_system_again() {
    let went = ends(
        |now, _| {
            if now < secs(5) {
                vec![open("leader")]
            } else {
                Vec::new()
            }
        },
        None,
    );
    assert_eq!(went.red, None);
    // Ten looks before second 5, half a second apart, and three that count.
    assert_eq!(went.looks, 10 + LOOKS);
    assert!(went.took >= secs(5) + PACE * 2, "{went:?}");
}

#[test]
fn slow_work_that_advances_is_green() {
    let work = Work {
        passes: 1,
        writes: false,
        steps: 20,
        pause: secs(30),
        ends: true,
    };
    let went = ends(|_, _| Vec::new(), Some(work));
    assert_eq!(went.red, None);
    assert!(went.took >= secs(600), "{went:?}");
    assert!((secs(30)..secs(35)).contains(&went.silence), "{went:?}");
}

#[test]
fn work_that_stops_is_red_after_the_silence_that_is_left() {
    let work = Work {
        passes: 1,
        writes: false,
        steps: 5,
        pause: secs(100),
        ends: false,
    };
    // The run settles after 14 seconds, so 106 seconds are left.
    let late: Look = |now, _| {
        if now < secs(10) {
            vec![open("leader")]
        } else {
            Vec::new()
        }
    };
    let went = ends(late, Some(work));
    let red = went.red();
    assert!(
        red.contains("the last work of the run did not end"),
        "{red}"
    );
    assert!(
        red.contains("the writer: no answer; open: nothing"),
        "{red}"
    );
    let end = secs(14 + 500 + 106);
    assert!((end..end + secs(2)).contains(&went.took), "{went:?}");
    // One silence that is longer than what is left.
    let work = Work {
        passes: 1,
        writes: false,
        steps: 1,
        pause: secs(110),
        ends: true,
    };
    let red = ends(late, Some(work));
    assert!(red.red().contains("0 of 1 writes"), "{red:?}");
}

#[test]
fn a_system_that_shows_its_state_no_more_is_not_settled() {
    let odd = Odd {
        silent_from: Some(secs(3)),
        ..Odd::default()
    };
    let went = odd_ends(|_, _| Vec::new(), None, odd);
    // The looks at 0 and 2 seconds count, and none after them speaks of a later time.
    assert!(went.red().contains("seen settled 2 of 3 times"), "{went:?}");
}

#[test]
fn work_that_ends_after_the_budget_is_red() {
    let work = Work {
        passes: 1,
        writes: false,
        steps: 0,
        pause: Duration::ZERO,
        ends: true,
    };
    let odd = Odd {
        pause: QUIET_FOR,
        ..Odd::default()
    };
    let went = odd_ends(|_, _| Vec::new(), Some(work), odd);
    assert!(
        went.red()
            .contains("the last work of the run did not end after it was settled once"),
        "{went:?}"
    );
}

#[test]
fn the_check_helps_only_while_it_waits_and_something_is_open() {
    let odd = Odd {
        needs_help: 2,
        ..Odd::default()
    };
    // A condition opens beside the last work, and nobody helps then.
    let look: Look = |now, _| {
        if now >= secs(20) && now < secs(23) {
            vec![open("leader")]
        } else {
            Vec::new()
        }
    };
    let work = Work {
        passes: 1,
        writes: false,
        steps: 40,
        pause: secs(1),
        ends: true,
    };
    let went = odd_ends(look, Some(work), odd);
    assert_eq!(went.red, None, "{went:?}");
    assert_eq!(went.helped, [During::Wait; 2], "{went:?}");
}

/// Two passes on a system that stays settled, each one longer than the budget.
#[test]
fn a_second_slow_pass_that_advances_is_green() {
    let work = Work {
        passes: 2,
        writes: false,
        steps: 20,
        pause: secs(10),
        ends: true,
    };
    let went = ends(|_, _| Vec::new(), Some(work));
    assert_eq!(went.red, None);
    assert!(went.took >= secs(400), "{went:?}");
}

/// The work of a system that changes for ever never ends, and always advances.
#[test]
fn a_system_that_changes_each_minute_spends_the_budget() {
    let work = Work {
        passes: 1,
        writes: false,
        steps: 80,
        pause: secs(1),
        ends: true,
    };
    let look: Look = |now, _| {
        if now.as_secs() % 60 >= 57 {
            vec![open("leader")]
        } else {
            Vec::new()
        }
    };
    // Also after a pass that writes.
    for writes in [false, true] {
        let went = ends(look, Some(Work { writes, ..work }));
        let red = went.red();
        assert!(red.contains("it was not settled for 1"), "{red}");
        assert!(red.contains("leader: the leader is late"), "{red}");
        // Each change costs at least two paces, so there are 30 of them at most.
        assert!(went.took < secs(30 * 60), "{went:?}");
    }
}

#[test]
fn a_second_pass_that_stops_is_red_after_the_silence_that_is_left() {
    let work = Work {
        passes: 2,
        writes: false,
        steps: 20,
        pause: secs(10),
        ends: false,
    };
    let went = ends(|_, _| Vec::new(), Some(work));
    let red = went.red();
    assert!(red.contains("the writer: no answer"), "{red}");
    // It settled in 4 seconds, so 116 seconds are left after the last answer.
    let end = secs(4 + 400 + 116);
    assert!((end..end + secs(5)).contains(&went.took), "{went:?}");
}

/// The replicas follow the last writes, so a condition is open for longer than the budget.
#[test]
fn an_open_condition_is_charged_only_while_nobody_writes() {
    let work = Work {
        passes: 1,
        writes: true,
        steps: 60,
        pause: secs(5),
        ends: true,
    };
    let look: Look = |now, _| {
        if (secs(10)..secs(300)).contains(&now) {
            vec![open("replicas")]
        } else {
            Vec::new()
        }
    };
    let went = ends(look, Some(work));
    assert_eq!(went.red, None, "{went:?}");
    // The same work without a write: each answer comes, and the time is spent.
    let reads = Work {
        writes: false,
        ..work
    };
    let went = ends(look, Some(reads));
    let red = went.red();
    assert!(red.contains("replicas: the replicas is late"), "{red}");
    assert!(went.took < secs(10) + QUIET_FOR, "{went:?}");
    // Writes that get no answer are red too.
    let stops = Work {
        steps: 1,
        ends: false,
        ..work
    };
    let went = ends(look, Some(stops));
    assert!(went.red().contains("the writer: no answer"), "{went:?}");
    assert!(went.took < secs(10) + QUIET_FOR, "{went:?}");
}

/// Each reader is done long before the writer, and is not silent then.
#[test]
fn readers_that_get_their_answers_are_green() {
    let odd = Odd {
        readers: 2,
        ..Odd::default()
    };
    let went = odd_ends(|_, _| Vec::new(), Some(SLOW), odd);
    assert_eq!(went.red, None);
    assert!(went.took >= secs(600), "{went:?}");
}

/// The others get their answers for much longer than the budget.
#[test]
fn a_reader_that_gets_no_answer_is_red_beside_others_that_do() {
    for writes in [true, false] {
        let odd = Odd {
            readers: 2,
            starves: true,
            ..Odd::default()
        };
        let work = Work { writes, ..SLOW };
        let went = odd_ends(|_, _| Vec::new(), Some(work), odd);
        let red = went.red();
        assert!(
            red.contains("and reader 0 got no answer for 116.0 s"),
            "{red}"
        );
        assert!(red.contains("reader 0: a read"), "{red}");
        assert!(went.took <= QUIET_FOR + secs(1), "{went:?}");
    }
}

/// A condition is open until the writes end. The time until the run is settled again is
/// spent for good.
#[test]
fn the_wait_after_the_writes_is_charged() {
    let work = Work {
        passes: 2,
        writes: true,
        steps: 1,
        pause: secs(16),
        ends: false,
    };
    let look: Look = |now, _| {
        if (secs(10)..secs(20)).contains(&now) {
            vec![open("replicas")]
        } else {
            Vec::new()
        }
    };
    let went = ends(look, Some(work));
    // Settled after 4 seconds, written at 20, settled at 24, and the last answer at 40.
    let end = (secs(40) + QUIET_FOR).saturating_sub(secs(4 + 4));
    assert!((end..end + secs(1)).contains(&went.took), "{went:?}");
}

/// The silence before the last work counts for its first actor.
#[test]
fn a_new_actor_gets_no_new_budget() {
    let work = Work {
        steps: 0,
        ends: false,
        ..SLOW
    };
    let odd = Odd {
        pause: secs(100),
        ..Odd::default()
    };
    let went = odd_ends(|_, _| Vec::new(), Some(work), odd);
    assert!(went.red().contains("the writer: no answer"), "{went:?}");
    assert!(went.took <= QUIET_FOR + secs(1), "{went:?}");
}
