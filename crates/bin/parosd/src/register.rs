//! The register of this machine for the election of the controller
//! ([`paros_client::election::register`]).
//!
//! It runs beside the loop of the machine, which waits for the disk, and it
//! needs no seat in the journal of the election and no controller. It takes beats
//! from the moment that the machine has a plan, also while it makes its first stores. A machine that starts again has an empty one.

use std::io;

use moonpool_core::RandomProvider;
use moonpool_rpc::{AccessClass, IncomingRequest, RpcProviders};
use paros_client::election::register::Register;
use paros_protocol::{Beat, REGISTER};

use crate::controller::Machinery;
use crate::machine::MachineError;
use crate::watch::Watch;

/// Answers the beats of the candidates, until the network stops.
pub(crate) async fn run<P: RpcProviders, W: Watch>(on: &Machinery<'_, P, W>) -> MachineError {
    let (_, mut beats) = match on
        .rpc
        .register_well_known::<Beat>(REGISTER, AccessClass::Public)
    {
        Ok(registered) => registered,
        Err(error) => return error.into(),
    };
    let mut register = Register::new(on.providers.random().random());
    while let Some(asked) = beats.recv().await {
        let caller = on.caller_of(&asked);
        let IncomingRequest { request, reply, .. } = asked;
        caller.gets(reply, &register.answer(on.calls.cell(), &request));
    }
    MachineError::Failed(io::Error::other("the network stopped"))
}
