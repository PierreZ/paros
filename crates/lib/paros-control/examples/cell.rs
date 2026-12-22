//! A cell of five machines, on a control journal in memory.
//!
//! The example plays the machines by hand: it runs no task and has no
//! network. It shows what the controller writes, what each machine then
//! reads, and which tasks each machine must start.
//!
//! Run it with `cargo run -p paros-control --example cell`.

use std::future::Future;
use std::net::SocketAddr;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use paros_consensus::journal::LeaderUuid;
use paros_control::cell::{
    Cell, Command, Creation, Done, JournalName, MachineId, Manifest, Plan, Refusal, RequestId,
    Service, Start, WriteLimits, work,
};
use paros_replicated_state_machine::journal::mem::MemJournal;
use paros_replicated_state_machine::journal::{Journal, WriterMode};
use paros_replicated_state_machine::{Error, Member, Tunables};

/// The address of machine `n`.
fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

/// A copy of the cell on one machine: every machine has one.
fn follower<J: Journal>(journal: J, plan: &Plan) -> Member<J, Cell> {
    let formed = Cell::formed(plan);
    Member::new(journal, WriterMode::Single, formed, Tunables::DEFAULT)
}

/// Starts everything that the machine must run and does not run yet, and
/// answers how many tasks started. A real machine formats the store of
/// each task here, and then runs it.
fn start(manifest: &mut Manifest, cell: Option<&Cell>) -> usize {
    let mut started = 0;
    for (task, work) in work(manifest, cell) {
        if work.start == Start::First {
            manifest.started(task, work.config);
            started += 1;
        }
    }
    started
}

async fn run<J: Journal + Copy>(journal: J) {
    // `cell init`: five machines, each with the id it drew, get one plan.
    let ids = [0xA1, 0xB2, 0xC3, 0xD4, 0xE5].map(MachineId);
    let first = ids.into_iter().zip((1..=5).map(socket));
    let plan = Plan::new(first.clone(), WriteLimits::DEFAULT).expect("five machines");
    let mut manifests: Vec<Manifest> = first
        .map(|(id, socket)| Manifest::new(id, socket))
        .collect();
    for manifest in &mut manifests {
        manifest
            .take(plan.clone())
            .expect("a machine without a cell");
        // The plan alone names the tasks of the control journal: nobody
        // read a record yet.
        let started = start(manifest, None);
        println!(
            "{} starts {started} tasks of the control journal",
            manifest.machine()
        );
    }

    // The first machine wins the control journal: it is the controller.
    // Its first record tells where it answers.
    let mut controller = follower(journal, &plan);
    controller
        .lead(LeaderUuid(1))
        .await
        .expect("a free journal");
    let renew = Command::Renew {
        machine: ids[0],
        service: Service(b"the reference of its calls".to_vec()),
    };
    let renewed = controller.propose(&renew).await.expect("the writer writes");
    assert_eq!(renewed.outcome, Ok(Done::Renewed));

    // A client creates a journal. The controller places it and writes it.
    let orders = JournalName::new("orders").expect("a name");
    let request = RequestId(77);
    let cell = controller.state().expect("the state is known");
    let Ok(Creation::Write(create)) = cell.create(&orders, request) else {
        panic!("a new name is placed");
    };
    let created = controller
        .propose(&create)
        .await
        .expect("the writer writes");
    let Ok(Done::Created(id)) = created.outcome else {
        panic!("a placed journal is created: {:?}", created.outcome);
    };
    println!("journal {orders} is born with id {}", id.0);

    // The client lost the answer and asks again: same answer, no record.
    let cell = controller.state().expect("the state is known");
    assert_eq!(cell.create(&orders, request), Ok(Creation::Done(id)));
    // Another request for the same name is refused.
    let taken = cell.create(&orders, RequestId(78));
    assert_eq!(taken, Err(Refusal::NameTaken));

    // Nobody sends an order. Each machine reads the control journal, and
    // starts what the cell books on it.
    for manifest in &mut manifests {
        let mut machine = follower(journal, &plan);
        machine.sync().await.expect("a read");
        let started = start(manifest, machine.state());
        println!("{} starts {started} tasks of {orders}", manifest.machine());
        assert_eq!(start(manifest, machine.state()), 0, "nothing starts twice");
        // A machine that restarts runs its tasks before it reads a record.
        let again = work(manifest, None);
        assert!(again.values().all(|work| work.start == Start::Again));
        assert_eq!(again.len(), manifest.tasks().len());
    }

    // Machine 5 loses its disk: a new id, at the same address. The cell
    // books nothing on it for the old journals: their spares heal them.
    let mut blank = Manifest::new(MachineId(0xF6), socket(5));
    let register = Command::Register {
        machine: blank.machine(),
        socket: blank.socket(),
    };
    let registered = controller.propose(&register).await.expect("a write");
    assert_eq!(registered.outcome, Ok(Done::Registered));
    blank.take(plan.clone()).expect("a machine without a cell");
    assert_eq!(start(&mut blank, controller.state()), 0);
    println!("{} replaces {} and starts empty", blank.machine(), ids[4]);

    // Machine 2 takes the control journal over. The old controller learns
    // it at its next write, and stops.
    let mut next = follower(journal, &plan);
    next.lead(LeaderUuid(2)).await.expect("a takeover");
    let late = controller.propose(&renew).await;
    assert!(matches!(late, Err(Error::Deposed(_))));
    let cell = next.state().expect("the state is known");
    assert_eq!(cell.create(&orders, request), Ok(Creation::Done(id)));
    println!("the next controller gives the same answer for {orders}");

    // Any machine describes the journal to a client: the configuration is
    // all that a handle needs.
    let config = cell.open(&orders).expect("a known journal").config();
    for (role, address) in config.tasks() {
        println!("  {:<10} {address}", role.name());
    }
}

fn main() {
    let journal = MemJournal::new(WriterMode::Single);
    // Every call of a MemJournal is ready at its first poll.
    match pin!(run(&journal)).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(()) => {}
        Poll::Pending => panic!("a call of a MemJournal is ready at its first poll"),
    }
}
