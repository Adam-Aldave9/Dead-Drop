use std::collections::BTreeMap;

use reel_types::{
    ClusterMap, CommandSet, Epoch, FailureDomain, InstanceId, Node, NodeId, NodeState,
};
use serde_json::json;

#[test]
fn a_cluster_map_survives_json() {
    let node = Node {
        instance_id: InstanceId::from_bytes([0xab; 16]),
        address: "reeld-2:7000".into(),
        capacity: u64::MAX,
        failure_domain: FailureDomain::new("rack-1"),
        state: NodeState::Down,
        commands: CommandSet::JOBS,
    };
    let map = ClusterMap {
        epoch: Epoch::new(7),
        nodes: BTreeMap::from([(NodeId::new(2), node)]),
    };
    let mut json = json!({
        "epoch": 7,
        "nodes": {
            "2": {
                "instance_id": "ab".repeat(16),
                "address": "reeld-2:7000",
                "capacity": u64::MAX,
                "failure_domain": "rack-1",
                "state": "down",
                "commands": 1,
            },
        },
    });
    assert_eq!(serde_json::to_value(&map).unwrap(), json);
    assert_eq!(
        serde_json::from_str::<ClusterMap>(&json.to_string()).unwrap(),
        map
    );

    // As milestone 2 saved it.
    let node = json["nodes"]["2"].as_object_mut().unwrap();
    node.remove("state");
    node.remove("commands");
    let old = serde_json::from_value::<ClusterMap>(json).unwrap();
    let old = &old.nodes[&NodeId::new(2)];
    assert_eq!(old.state, NodeState::Up);
    assert!(old.commands < CommandSet::JOBS);
}
