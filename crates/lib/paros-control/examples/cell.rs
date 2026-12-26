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

use paros_consensus::journal::{JournalId, LeaderUuid};
use paros_control::cell::{
    Cell, CellId, CellIds, Creation, Done, JournalName, MachineId, Manifest, NamespacePath, Plan,
    Refusal, RequestId, Start, TenantId, TenantName, UniverseId, WriteLimits, work,
};
use paros_replicated_state_machine::journal::Journal;
use paros_replicated_state_machine::journal::mem::MemJournal;
use paros_replicated_state_machine::{Error, Member, Tunables, WriterMode};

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
            manifest.formatted(task.role, work.journal);
            started += 1;
        }
    }
    started
}

/// The controller sees which seats the journals miss, and gives them to the
/// new machine `blank`, one record for each journal. The journals of the cell
/// come first. The new machine reads the records and starts the tasks.
async fn give_seats<J: Journal>(controller: &mut Member<J, Cell>, blank: &mut Manifest) {
    loop {
        let cell = controller.state().expect("the state is known");
        let Some(missing) = cell.missing().first().cloned() else {
            break;
        };
        let seat = cell.seat(&missing);
        let seated = controller.propose(&seat).await.expect("a write");
        assert_eq!(seated.outcome, Ok(Done::Seated));
        let started = start(blank, controller.state());
        let journal = missing.journal.0;
        println!("{} starts {started} tasks of {journal:x}", blank.machine());
    }
    let cell = controller.state().expect("the state is known");
    for booking in cell.bookings() {
        let nodes = booking.nodes.all();
        let live = nodes.filter(|(_, on)| cell.machines()[on].in_service);
        assert_eq!(live.count(), 5, "the journal is on five machines again");
    }
}

async fn run<J: Journal + Copy>(journal: J) {
    // `cell init`: five machines, each with the id it drew, get one plan.
    let ids = [0xA1, 0xB2, 0xC3, 0xD4, 0xE5].map(MachineId);
    let first = ids.into_iter().zip((1..=5).map(socket));
    let own = CellIds {
        universe: UniverseId(0x0A11),
        cell: CellId(0xCE),
        tenant: TenantId(0xCE11),
        control: JournalId(0xC0),
        election: JournalId(0xE1),
        catalog: JournalId(0xCA),
    };
    let plan = Plan::new(own, first.clone(), WriteLimits::DEFAULT).expect("five machines");
    let mut manifests: Vec<Manifest> = first
        .map(|(id, socket)| Manifest::new(id, socket))
        .collect();
    for manifest in &mut manifests {
        manifest
            .take(plan.clone())
            .expect("a machine without a cell");
        // The plan alone names the tasks of the two journals of the cell:
        // nobody read a record yet.
        let started = start(manifest, None);
        println!("{} starts {started} tasks of the cell", manifest.machine());
    }

    // The first machine wins the control journal: it is the controller.
    let mut controller = follower(journal, &plan);
    controller
        .lead(LeaderUuid(1))
        .await
        .expect("a free journal");

    // A client creates a tenant. The controller draws its id.
    let acme = TenantName::new("acme").expect("a name");
    let cell = controller.state().expect("the state is known");
    let drawn = TenantId(0xACE);
    let Ok(Creation::Write(tenant)) =
        cell.create_tenant(&acme, RequestId(76), (drawn, JournalId(0xACA)))
    else {
        panic!("a new tenant");
    };
    let founded = controller.propose(&tenant).await.expect("a write");
    let Ok(Done::CreatedTenant(new)) = founded.outcome else {
        panic!("a new tenant is created: {:?}", founded.outcome);
    };
    assert_eq!(new.id, drawn);
    println!("tenant {acme} exists");
    // It is born with the namespace `default`, where its journals go.
    let acme = NamespacePath::default_of(acme);

    // A client creates a journal in it. The controller draws an id, places
    // the journal on machines that answer, and writes it.
    let orders = JournalName::new("orders").expect("a name");
    let request = RequestId(77);
    let create =
        |cell: &Cell, request| cell.create(&acme, &orders, request, JournalId(0x0DE5), |_| true);
    let cell = controller.state().expect("the state is known");
    let Ok(Creation::Write(record)) = create(cell, request) else {
        panic!("a new name is placed");
    };
    let created = controller
        .propose(&record)
        .await
        .expect("the writer writes");
    let Ok(Done::Created(new)) = created.outcome else {
        panic!("a placed journal is created: {:?}", created.outcome);
    };
    println!("journal {acme}/{orders} is born with id {:x}", new.id.0);

    // The client lost the answer and asks again: same answer, no record.
    let cell = controller.state().expect("the state is known");
    assert_eq!(create(cell, request), Ok(Creation::Done(new)));
    // Another request for the same name is refused.
    let taken = create(cell, RequestId(78));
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

    // Machine 5 loses its disk: a new id, at the same address.
    let mut blank = Manifest::new(MachineId(0xF6), socket(5));
    let cell = controller.state().expect("the state is known");
    let register = cell.join(blank.machine(), blank.socket());
    let register = register.expect("a new id").expect("a record to write");
    let registered = controller.propose(&register).await.expect("a write");
    assert_eq!(registered.outcome, Ok(Done::Registered));
    blank.take(plan.clone()).expect("a machine without a cell");
    assert_eq!(start(&mut blank, controller.state()), 0);
    println!("{} replaces {} and starts empty", blank.machine(), ids[4]);

    give_seats(&mut controller, &mut blank).await;

    // Machine 2 takes the control journal over. The old controller learns
    // it at its next write, and stops.
    let mut next = follower(journal, &plan);
    next.lead(LeaderUuid(2)).await.expect("a takeover");
    let late = controller.propose(&register).await;
    assert!(matches!(late, Err(Error::Deposed(_))));
    let cell = next.state().expect("the state is known");
    assert_eq!(create(cell, request), Ok(Creation::Done(new)));
    println!("the next controller gives the same answer for {orders}");

    // Any machine describes the journal to a client: the configuration is
    // all that a handle needs.
    let config = cell.open(&acme, &orders);
    let opened = config.expect("a known tenant").expect("a known journal");
    let config = opened.config();
    for (role, address) in config.tasks() {
        println!("  {:<10} {address}", role.name());
    }
}

fn main() {
    let journal = MemJournal::new();
    // Every call of a MemJournal is ready at its first poll.
    match pin!(run(&journal)).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(()) => {}
        Poll::Pending => panic!("a call of a MemJournal is ready at its first poll"),
    }
}
