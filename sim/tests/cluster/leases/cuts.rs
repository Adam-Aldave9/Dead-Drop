//! Cuts between the nodes and the machines around them.

use std::{rc::Rc, time::Duration};

use turmoil::Sim;
use video_types::NodeId;

use crate::nodes::{Node, host};

/// Until when a machine and a node cannot reach each other.
#[derive(Default)]
pub struct Cuts(Vec<(String, NodeId, Duration)>);

impl Cuts {
    pub fn cut(&mut self, sim: &Sim<'_>, machine: &str, node: NodeId, until: Duration) {
        sim.partition_oneway(machine, host(node));
        sim.partition_oneway(host(node), machine);
        self.0.push((machine.to_owned(), node, until));
    }

    /// Call this right before the machine dies. tokio closes its connections in an order that no
    /// seed controls, so nobody may hear of it. If this lasts for no time, it ends with the next
    /// step.
    pub fn silence(&mut self, sim: &Sim<'_>, machine: &str, nodes: &[Rc<Node>], lasts: Duration) {
        for node in nodes {
            self.cut(sim, machine, node.id, sim.elapsed() + lasts);
        }
    }

    /// Call this after every step.
    pub fn end(&mut self, sim: &Sim<'_>) {
        let now = sim.elapsed();
        let over: Vec<_> = self.0.extract_if(.., |cut| cut.2 <= now).collect();
        for (machine, node, _) in over {
            let mut left = self.0.iter();
            if !left.any(|(other, from, _)| (other, *from) == (&machine, node)) {
                sim.repair_oneway(&*machine, host(node));
                sim.repair_oneway(host(node), &*machine);
            }
        }
    }
}
