//! The answers of a machine: pure functions of the cell that it folds.
//!
//! `cell` is `None` while the machine did not read the control journal: it
//! then answers [`Status::NotReady`], never "no such journal".

use paros_control::cell::{
    Cell, Done, JournalName, MachineId, Plan, Refusal, Renewal, RequestId, Service,
};
use paros_protocol::{
    CatalogRef, CellControllerRef, CreateReply, CreateRequest, ListReply, ListRequest, Listed,
    OpenReply, OpenRequest, RegisterReply, RegisterRequest, Status, WhereReply,
};

/// The most journals of one page of [`list`].
pub const PAGE: usize = 1000;

/// The reference of the controller, as its renewal carries it.
#[must_use]
pub fn service(controller: &CellControllerRef) -> Service {
    Service(controller.to_bytes())
}

/// The reference that `renewal` carries, or `None` when its bytes hold no
/// reference.
#[must_use]
pub fn controller(renewal: &Renewal) -> Option<CellControllerRef> {
    CellControllerRef::from_bytes(&renewal.service.0).ok()
}

/// The answer to `WhereIs` of the machine that serves `catalog`.
#[must_use]
pub fn where_is(catalog: &CatalogRef, cell: Option<&Cell>) -> WhereReply {
    WhereReply {
        catalog: Some(catalog.clone()),
        controller: cell.and_then(Cell::renewal).and_then(controller),
    }
}

/// The answer to `open`.
#[must_use]
pub fn open(cell: Option<&Cell>, request: &OpenRequest) -> OpenReply {
    let refused = |status: Status| OpenReply {
        status: status.into(),
        description: Vec::new(),
    };
    let Some(name) = JournalName::new(&request.name) else {
        return refused(Status::BadRequest);
    };
    let Some(cell) = cell else {
        return refused(Status::NotReady);
    };
    match cell.open(&name) {
        None => refused(Status::NotFound),
        Some(description) => OpenReply {
            status: Status::Done.into(),
            description: description.to_bytes(),
        },
    }
}

/// The answer to `list`.
#[must_use]
pub fn list(cell: Option<&Cell>, request: &ListRequest) -> ListReply {
    let Some(cell) = cell else {
        return ListReply::default();
    };
    let after = |name: &JournalName| name.as_str() > request.after.as_str();
    let mut rest = cell.journals().iter().filter(|(name, _)| after(name));
    let page = rest.by_ref().take(PAGE).map(|(name, entry)| Listed {
        name: name.to_string(),
        journal: entry.booking.journal.0,
    });
    ListReply {
        status: Status::Done.into(),
        journals: page.collect(),
        more: rest.next().is_some(),
    }
}

/// What `request` asks the controller to create, or `None` for a bad
/// request ([`Status::BadRequest`]).
#[must_use]
pub fn creation(request: &CreateRequest) -> Option<(JournalName, RequestId)> {
    let id = <[u8; 16]>::try_from(request.request.as_slice()).ok()?;
    let id = RequestId(u128::from_le_bytes(id));
    Some((JournalName::new(&request.name)?, id))
}

/// The machine that `request` brings, or `None` for a bad request
/// ([`Status::BadRequest`]).
#[must_use]
pub fn registration(request: &RegisterRequest) -> Option<(MachineId, std::net::SocketAddr)> {
    Some((MachineId(request.machine), request.socket.parse().ok()?))
}

/// The status of an outcome of the fold.
fn status(outcome: Result<Done, Refusal>) -> Status {
    match outcome {
        Ok(_) => Status::Done,
        Err(Refusal::NameTaken) => Status::NameTaken,
        Err(Refusal::Moved) => Status::Moved,
        Err(Refusal::Replaced) => Status::Replaced,
        // Another record landed before the one of the controller: it asks
        // the cell again.
        Err(Refusal::BadBooking(_) | Refusal::UnknownMachine(_)) => Status::NotReady,
    }
}

/// The answer to `create`, from the outcome of its command.
#[must_use]
pub fn created(outcome: Result<Done, Refusal>) -> CreateReply {
    CreateReply {
        status: status(outcome).into(),
        journal: match outcome {
            Ok(Done::Created(journal)) => journal.0,
            _ => 0,
        },
    }
}

/// The answer to `register`, from the outcome of its command.
#[must_use]
pub fn registered(outcome: Result<Done, Refusal>, plan: &Plan) -> RegisterReply {
    RegisterReply {
        status: status(outcome).into(),
        plan: outcome.map_or_else(|_| Vec::new(), |_| plan.to_bytes()),
    }
}
