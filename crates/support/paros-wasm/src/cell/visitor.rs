//! The faults that the visitor asks for, as acts on the simulated world.

use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{FaultContext, FaultInjector, RebootKind, SimulationResult, TimeProvider as _};

use super::{Act, Fault, Inner, Shared, State, TICK, socket};

/// moonpool ends a cut by itself after one hour. A cut of the visitor lasts until
/// they heal it, so each one starts again after this time.
const CUT_AGAIN: Duration = Duration::from_mins(30);

pub(super) struct Visitor(pub(super) Shared);

fn ip(node: u8) -> String {
    socket(node).ip().to_string()
}

impl Visitor {
    /// Every address that `node` can reach: the other nodes, and the commands.
    fn others(&self, ctx: &FaultContext, node: u8) -> Vec<String> {
        let mut others = ctx.process_ips();
        others.retain(|other| *other != ip(node));
        others.extend(self.0.with(|inner| inner.operator.clone()));
        others
    }

    fn is_cut(&self, address: &str) -> bool {
        self.0.with(|inner| {
            let mut nodes = inner.nodes.values();
            nodes.any(|node| node.cut && ip(node.node) == address)
        })
    }

    fn cut_again(&self, ctx: &FaultContext) -> SimulationResult<()> {
        for node in self
            .0
            .numbers()
            .into_iter()
            .filter(|node| self.is_cut(&ip(*node)))
        {
            for other in self.others(ctx, node) {
                ctx.partition(&ip(node), &other)?;
            }
        }
        Ok(())
    }

    fn act(&self, ctx: &FaultContext, Act { fault, node }: Act) -> SimulationResult<()> {
        let at = ip(node);
        let what = match fault {
            Fault::Kill => {
                ctx.crash(&at)?;
                if ctx.is_dead(&at) {
                    self.0.set(node, State::Down);
                    "is killed"
                } else {
                    "is not killed: moonpool refused it"
                }
            }
            // A node that is off runs already, and waits for this.
            Fault::Start if self.0.state(node) == Some(State::Off) => {
                self.0.set(node, State::Starting);
                "is added"
            }
            Fault::Start => {
                self.0.set(node, State::Starting);
                ctx.restart(&at)?;
                "is started"
            }
            Fault::Wipe => {
                ctx.reboot_with_delays(&at, RebootKind::CrashAndWipe, &(1_000..1_001), &(1..2))?;
                if ctx.is_dead(&at) {
                    self.0.with(|inner| {
                        if let Some(node) = inner.nodes.get_mut(&node) {
                            node.state = State::Starting;
                            node.disks += 1;
                        }
                    });
                    "loses its disk"
                } else {
                    "keeps its disk: moonpool refused the wipe"
                }
            }
            Fault::Cut | Fault::Heal => {
                let cut = fault == Fault::Cut;
                for other in self.others(ctx, node) {
                    // A pair stays cut while the other node of it is.
                    if cut {
                        ctx.partition(&at, &other)?;
                    } else if !self.is_cut(&other) {
                        ctx.heal_partition(&at, &other)?;
                    }
                }
                self.0.with(|inner| {
                    if let Some(node) = inner.nodes.get_mut(&node) {
                        node.cut = cut;
                    }
                });
                if cut {
                    "is cut from the network"
                } else {
                    "is on the network again"
                }
            }
        };
        self.0
            .world(ctx.time().now(), format_args!("node {node} {what}"));
        Ok(())
    }
}

#[async_trait]
impl FaultInjector for Visitor {
    fn name(&self) -> &'static str {
        "the visitor"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        let mut cut = Duration::ZERO;
        loop {
            let now = ctx.time().now();
            if now >= cut + CUT_AGAIN {
                cut = now;
                self.cut_again(ctx)?;
            }
            // A cut also cuts the commands, so no act comes before their address.
            let next = |inner: &mut Inner| {
                inner.operator.as_ref()?;
                inner.acts.pop_front()
            };
            while let Some(act) = self.0.with(next) {
                self.act(ctx, act)?;
            }
            ctx.sleep(TICK).await?;
        }
    }
}
