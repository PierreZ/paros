//! The rules of the directory: the birth of a universe, and its tenants.

use std::collections::BTreeSet;
use std::net::SocketAddr;

use paros_consensus::journal::{JournalId, Seq};
use paros_control::cell::{
    CellId, NamespaceName, NamespacePath, Owner, RequestId, TenantId, TenantName, UniverseId,
};
use paros_control::creation::{self, Next, State};
use paros_control::universe::{Command, Directory, Origin, Refusal};
use paros_replicated_state_machine::StateMachine;

const CELL: CellId = CellId(3);
const PAROS: TenantId = TenantId(4);
const ACME: TenantId = TenantId(40);
const ONE: RequestId = RequestId(1);
const TWO: RequestId = RequestId(2);
const NAME_TAKEN: Refusal = Refusal::Creation(creation::Refusal::NameTaken);
const USED_ID: Refusal = Refusal::Creation(creation::Refusal::UsedId);
const STALE: Refusal = Refusal::Creation(creation::Refusal::Stale);

fn tenant(text: &str) -> TenantName {
    TenantName::new(text).expect("a name")
}

fn namespace(text: &str) -> NamespaceName {
    NamespaceName::new(text).expect("a name")
}

fn path(of: &str, name: &str) -> NamespacePath {
    NamespacePath {
        tenant: tenant(of),
        namespace: namespace(name),
    }
}

fn at(host: u8) -> BTreeSet<SocketAddr> {
    BTreeSet::from([SocketAddr::from(([10, 0, 0, host], 4500))])
}

fn origin() -> Origin {
    Origin {
        universe: UniverseId(9),
        cell: CELL,
        addresses: at(1),
        paros: PAROS,
        of_cell: JournalId(100),
        of_universe: JournalId(101),
    }
}

fn create(name: &str, request: RequestId, id: u64, catalog: u64) -> Command {
    Command::CreateTenant {
        name: tenant(name),
        request,
        tenant: TenantId(id),
        catalog: JournalId(catalog),
    }
}

fn create_namespace(of: TenantId, name: &str, request: RequestId, catalog: u64) -> Command {
    Command::CreateNamespace {
        tenant: of,
        namespace: namespace(name),
        request,
        catalog: JournalId(catalog),
    }
}

fn finish(of: TenantId, name: &str, catalog: u64) -> Command {
    Command::Finish {
        tenant: of,
        namespace: namespace(name),
        catalog: JournalId(catalog),
    }
}

fn change(from: u64, to: u64) -> Command {
    Command::Change {
        tenant: ACME,
        namespace: NamespaceName::default(),
        from: JournalId(from),
        to: JournalId(to),
    }
}

/// A directory and the position of its next record.
#[derive(Default)]
struct Log {
    directory: Directory,
    next: u64,
}

impl Log {
    /// The directory of a universe that is born.
    fn born() -> Self {
        let mut log = Self::default();
        log.write(&Command::Begin(origin()))
            .expect("the first record");
        log
    }

    /// The same one, with the tenant `acme` whose creation is not finished.
    fn with_acme() -> Self {
        let mut log = Self::born();
        log.write(&create("acme", ONE, ACME.0, 200))
            .expect("a new tenant");
        log
    }

    /// Writes `command`, through its bytes. The state stays one that a checkpoint
    /// keeps.
    fn write(&mut self, command: &Command) -> Result<(), Refusal> {
        let command = Directory::decode(&Directory::encode(command)).expect("a command");
        let before = self.directory.clone();
        let done = self.directory.apply(Seq(self.next), command);
        self.next += 1;
        if done.is_err() {
            assert_eq!(self.directory, before, "a refusal changes nothing");
        }
        let kept = Directory::restore(&self.directory.checkpoint());
        assert_eq!(kept.as_ref(), Some(&self.directory));
        done
    }

    fn unfinished(&self) -> Vec<String> {
        let paths = self.directory.unfinished();
        paths.map(|(path, _)| path.to_string()).collect()
    }
}

#[test]
fn a_directory_with_no_record_knows_nothing() {
    let mut log = Log::default();
    let ids = (ACME, JournalId(200));
    let create_acme = log.directory.create_tenant(&tenant("acme"), ONE, ids);
    assert_eq!(create_acme, Err(Refusal::Unborn));
    assert_eq!(log.directory.tenants(), Err(Refusal::Unborn));
    assert_eq!(log.directory.map(), Err(Refusal::Unborn));
    // Each other record is refused before the first one.
    let first = create("acme", ONE, ACME.0, 200);
    assert_eq!(log.write(&first), Err(Refusal::Unborn));
    assert_eq!(log.directory.position(), Seq(0));
}

#[test]
fn a_universe_is_born_once_with_the_tenant_paros() {
    let mut log = Log::born();
    let tenants = log.directory.tenants().expect("a universe");
    let paros = &tenants[&TenantName::paros()];
    assert_eq!((paros.id, paros.owner), (PAROS, Owner::Paros));
    let of_cell = paros.namespaces[&NamespaceName::of_cell(CELL)];
    let of_universe = paros.namespaces[&NamespaceName::universe()];
    assert_eq!(
        (of_cell.catalog.id(), of_cell.pinned),
        (JournalId(100), true)
    );
    let found = (of_universe.catalog.id(), of_universe.pinned);
    assert_eq!(found, (JournalId(101), false));
    assert_eq!(
        of_universe.catalog.state(),
        State::Live { at: Some(Seq(0)) }
    );
    assert_eq!(log.unfinished(), [""; 0]);

    let map = log.directory.map().expect("a universe");
    assert_eq!(map.universe(), UniverseId(9));
    // It is newer than the map of the plan, which a machine has before.
    assert_eq!(map.version(), 1);
    for one in [
        NamespacePath::of_cell(CELL),
        NamespacePath::of_universe(),
        path("acme", "default"),
    ] {
        assert_eq!(map.cell_of(&one), CELL);
    }
    assert_eq!(map.override_of(&NamespacePath::of_universe()), Some(CELL));

    // The next controller writes the birth again, with another draw.
    let again = Origin {
        of_universe: JournalId(102),
        ..origin()
    };
    for again in [origin(), again] {
        assert_eq!(log.write(&Command::Begin(again)), Err(Refusal::Born));
    }
}

#[test]
fn a_birth_needs_its_ids_and_an_address() {
    let bad = [
        Origin {
            universe: UniverseId(0),
            ..origin()
        },
        Origin {
            cell: CellId(0),
            ..origin()
        },
        Origin {
            addresses: BTreeSet::new(),
            ..origin()
        },
        Origin {
            paros: TenantId(0),
            ..origin()
        },
        Origin {
            of_cell: JournalId(0),
            ..origin()
        },
        Origin {
            of_universe: JournalId(100),
            ..origin()
        },
    ];
    for origin in bad {
        let mut log = Log::default();
        let done = log.write(&Command::Begin(origin.clone()));
        assert_eq!(done, Err(Refusal::BadOrigin), "{origin:?}");
        log.write(&Command::Begin(self::origin()))
            .expect("a good one is still the first");
    }
}

#[test]
fn a_tenant_is_live_once_the_cell_has_its_namespace() {
    let mut log = Log::born();
    let acme = tenant("acme");
    let ids = (ACME, JournalId(200));
    let first = log.directory.create_tenant(&acme, ONE, ids);
    assert_eq!(first, Ok(Next::Write(create("acme", ONE, 40, 200))));
    log.write(&create("acme", ONE, 40, 200))
        .expect("a new tenant");
    // The controller dies here. The repeat draws other ids, and gets the first ones.
    let drawn = (TenantId(41), JournalId(201));
    let again = log.directory.create_tenant(&acme, ONE, drawn);
    assert_eq!(again, Ok(Next::Place(JournalId(200))));
    assert_eq!(log.unfinished(), ["acme/default"]);
    log.write(&create("acme", ONE, 41, 201))
        .expect("a repeat changes nothing");
    assert_eq!(log.directory.tenants().expect("a universe")[&acme].id, ACME);

    log.write(&finish(ACME, "default", 200))
        .expect("the cell has it");
    let done = Next::Done {
        id: JournalId(200),
        at: Some(Seq(3)),
    };
    assert_eq!(log.directory.create_tenant(&acme, ONE, drawn), Ok(done));
    assert_eq!(log.unfinished(), [""; 0]);
}

#[test]
fn a_name_and_an_id_are_taken_once() {
    let mut log = Log::with_acme();
    let refused = [
        (create("acme", TWO, 41, 201), NAME_TAKEN),
        (create("globex", TWO, ACME.0, 201), USED_ID),
        (create("globex", TWO, PAROS.0, 201), USED_ID),
        (create("globex", TWO, 0, 201), USED_ID),
        (create("globex", TWO, 41, 200), USED_ID),
        (create("globex", TWO, 41, 101), USED_ID),
        (create("globex", TWO, 41, 0), USED_ID),
        (create("paros", TWO, 41, 201), Refusal::ReservedName),
        (create("paros-x", TWO, 41, 201), Refusal::ReservedName),
    ];
    for (command, refusal) in refused {
        // The controller sees it before it writes, and the fold judges it again.
        if let Command::CreateTenant {
            name,
            request,
            tenant,
            catalog,
        } = &command
        {
            let asked = log
                .directory
                .create_tenant(name, *request, (*tenant, *catalog));
            assert_eq!(asked, Err(refusal), "{command:?}");
        }
        assert_eq!(log.write(&command), Err(refusal), "{command:?}");
    }
}

#[test]
fn a_namespace_is_created_in_a_tenant_of_a_person_only() {
    let mut log = Log::with_acme();
    let eu = path("acme", "eu");
    let next = log.directory.create_namespace(&eu, TWO, JournalId(300));
    let record = create_namespace(ACME, "eu", TWO, 300);
    assert_eq!(next, Ok(Next::Write(record.clone())));
    log.write(&record).expect("a new namespace");
    let again = log.directory.create_namespace(&eu, TWO, JournalId(301));
    assert_eq!(again, Ok(Next::Place(JournalId(300))));
    assert_eq!(log.unfinished(), ["acme/default", "acme/eu"]);

    let ask = |path: &NamespacePath| log.directory.create_namespace(path, ONE, JournalId(301));
    assert_eq!(ask(&eu), Err(NAME_TAKEN));
    assert_eq!(ask(&path("globex", "eu")), Err(Refusal::UnknownTenant));
    assert_eq!(ask(&path("paros", "eu")), Err(Refusal::OfParos));
    let refused = [
        (create_namespace(ACME, "eu", ONE, 301), NAME_TAKEN),
        (create_namespace(ACME, "us", ONE, 300), USED_ID),
        (
            create_namespace(TenantId(41), "eu", ONE, 301),
            Refusal::UnknownTenant,
        ),
        (create_namespace(PAROS, "eu", ONE, 301), Refusal::OfParos),
    ];
    for (command, refusal) in refused {
        assert_eq!(log.write(&command), Err(refusal), "{command:?}");
    }
}

#[test]
fn a_late_record_of_an_old_controller_changes_no_namespace() {
    let mut log = Log::with_acme();
    assert_eq!(log.write(&change(200, 101)), Err(USED_ID));
    log.write(&change(200, 201))
        .expect("the cell gave 200 to another journal");
    assert_eq!(log.write(&finish(ACME, "default", 200)), Err(STALE));
    assert_eq!(log.write(&change(200, 202)), Err(STALE));
    log.write(&finish(ACME, "default", 201))
        .expect("the cell has it");
    assert_eq!(log.write(&change(201, 202)), Err(STALE));
    assert_eq!(log.write(&finish(ACME, "eu", 201)), Err(STALE));
    // The id that nobody has any more is free here. The cell judges it.
    log.write(&create("globex", TWO, 41, 200))
        .expect("a new tenant");
}

#[test]
fn a_cell_moves_to_new_addresses_with_the_same_map() {
    let mut log = Log::born();
    let to = |cell, from, to| Command::SetAddresses { cell, from, to };
    log.write(&to(CELL, at(1), at(2))).expect("new addresses");
    let map = log.directory.map().expect("a universe");
    assert_eq!((map.version(), &map.cells()[&CELL]), (1, &at(2)));
    let refused = [
        // A record of a task that stopped for a while: it brings nothing back.
        (to(CELL, at(1), at(3)), STALE),
        (to(CellId(8), at(2), at(3)), STALE),
        (to(CELL, at(2), at(2)), Refusal::SamePlace),
        (to(CELL, at(2), BTreeSet::new()), Refusal::SamePlace),
    ];
    for (command, refusal) in refused {
        assert_eq!(log.write(&command), Err(refusal), "{command:?}");
    }
}

#[test]
fn a_command_ends_where_its_bytes_end() {
    let commands = [
        Command::Begin(origin()),
        create("acme", ONE, 40, 200),
        create_namespace(ACME, "eu", TWO, 300),
        change(200, 201),
        finish(ACME, "default", 200),
        Command::SetAddresses {
            cell: CELL,
            from: at(1),
            to: at(2),
        },
    ];
    for command in commands {
        let mut bytes = Directory::encode(&command);
        for end in 0..bytes.len() {
            assert_eq!(Directory::decode(&bytes[..end]), None);
        }
        bytes.push(0);
        assert_eq!(Directory::decode(&bytes), None, "{command:?}");
    }
}

#[test]
fn bytes_that_no_record_builds_are_no_directory() {
    let log = Log::with_acme();
    let bytes = log.directory.checkpoint();
    for end in 0..bytes.len() {
        assert_eq!(Directory::restore(&bytes[..end]), None);
    }
    let mut longer = bytes;
    longer.push(0);
    assert_eq!(Directory::restore(&longer), None);
}
