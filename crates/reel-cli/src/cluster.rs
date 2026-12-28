use std::{array, iter, time::Duration};

use reel_env::Env;
use reel_types::{
    Missing,
    api::{ClusterStatus, Health, NodeStatus},
};

use crate::{Gateways, StatusError, client::Client};

const STATUS_PATH: &str = "/v1/cluster";
const COLUMNS: usize = 9;
const HEADINGS: [&str; COLUMNS] = [
    "NODE",
    "STATE",
    "ADDRESS",
    "LAST CHECK-IN",
    "CHUNKS",
    "STORED",
    "MISSING",
    "READS IN 10 S",
    "CLOCK",
];
/// The columns before this one are text, and the others are numbers.
const FIRST_NUMBER: usize = 3;
const SIZE_UNITS: [&str; 5] = ["B", "kB", "MB", "GB", "TB"];

/// Asks the admin port of one gateway after another how the cluster is, until one knows the leader. Without a
/// leader, the first answer counts.
pub async fn cluster_status(env: Env, gateways: Gateways) -> Result<ClusterStatus, StatusError> {
    let client = Client::new(env, gateways.clone(), Box::new(|_| {}));
    let knows_leader = |status: &ClusterStatus| status.leader.is_some();
    let mut best = client.get(gateways.turn(0), STATUS_PATH).await;
    for gateway in gateways.iter().skip(1) {
        if best.as_ref().is_ok_and(knows_leader) {
            break;
        }
        let next = client.get(gateway, STATUS_PATH).await;
        if next
            .as_ref()
            .is_ok_and(|status| knows_leader(status) || best.is_err())
        {
            best = next;
        }
    }
    best
}

/// The status as text, with one line for each node.
pub fn table(status: &ClusterStatus) -> String {
    let leader = match status.leader {
        Some(leader) => format!("node {leader} leads"),
        None => "no leader, so this is only what the asked node knows by itself".into(),
    };
    let mut text = format!("epoch {}, {leader}\n", status.epoch);
    if status.nodes.is_empty() {
        text += "no node is on the cluster map\n";
        return text;
    }
    let rows: Vec<_> = iter::once(HEADINGS.map(String::from))
        .chain(status.nodes.iter().map(|node| row(status, node)))
        .collect();
    let widths: [usize; COLUMNS] = array::from_fn(|column| {
        let cells = rows.iter().map(|row| row[column].chars().count());
        cells.max().unwrap_or_default()
    });
    let Missing { copies, lost } = status.missing;
    if copies > 0 {
        text += &format!("missing copies: {copies}\n");
    }
    if lost > 0 {
        text += &format!("ALERT: missing copies that no other node can supply: {lost}\n");
    }
    text.push('\n');
    for row in &rows {
        let cells = row.iter().zip(widths).enumerate();
        let line: Vec<_> = cells
            .map(|(column, (cell, width))| {
                if column < FIRST_NUMBER {
                    format!("{cell:<width$}")
                } else {
                    format!("{cell:>width$}")
                }
            })
            .collect();
        text += line.join("  ").trim_end();
        text.push('\n');
    }
    text
}

fn row(status: &ClusterStatus, node: &NodeStatus) -> [String; COLUMNS] {
    let health = match node.health {
        Health::Responding => "responding",
        Health::NotResponding => "not responding",
        Health::Down => "down",
        Health::Unknown => "unknown",
    };
    let nothing = || "-".to_owned();
    let numbers = match node.last_check_in {
        None => array::from_fn(|_| nothing()),
        Some(last) => [
            format!("{} ago", time(last.millis_ago)),
            last.chunks.to_string(),
            size(last.bytes),
            last.missing
                .map_or_else(nothing, |missing| missing.copies.to_string()),
            last.recent_reads.to_string(),
            if status.leader == Some(node.id) {
                nothing()
            } else {
                let sign = if last.clock_ahead_millis < 0 {
                    '-'
                } else {
                    '+'
                };
                format!("{sign}{}", time(last.clock_ahead_millis.unsigned_abs()))
            },
        ],
    };
    let [last_check_in, chunks, stored, missing, reads, clock] = numbers;
    [
        node.id.to_string(),
        health.into(),
        node.address.clone(),
        last_check_in,
        chunks,
        stored,
        missing,
        reads,
        clock,
    ]
}

pub(crate) fn time(millis: u64) -> String {
    let seconds = Duration::from_millis(millis).as_secs_f64();
    match millis {
        0..1_000 => format!("{millis} ms"),
        1_000..60_000 => format!("{seconds:.1} s"),
        60_000..3_600_000 => format!("{:.1} min", seconds / 60.0),
        3_600_000.. => format!("{:.1} h", seconds / 3_600.0),
    }
}

fn size(bytes: u64) -> String {
    let mut size = bytes as f64;
    let mut unit = 0;
    while size >= 1_000.0 && unit < SIZE_UNITS.len() - 1 {
        size /= 1_000.0;
        unit += 1;
    }
    let digits = usize::from(unit > 0);
    format!("{size:.digits$} {}", SIZE_UNITS[unit])
}

#[cfg(test)]
mod tests {
    use reel_types::{Epoch, NodeId, api::CheckInStatus};

    use super::*;

    fn node(id: u64, health: Health, last_check_in: Option<CheckInStatus>) -> NodeStatus {
        NodeStatus {
            id: NodeId::new(id),
            address: format!("reeld-{id}:9000"),
            health,
            last_check_in,
        }
    }

    #[test]
    fn a_table_has_a_line_for_each_node() {
        let last = |millis_ago, chunks, clock_ahead_millis| CheckInStatus {
            millis_ago,
            chunks,
            bytes: chunks * 4_194_304,
            recent_reads: chunks / 10,
            clock_ahead_millis,
            missing: (chunks > 0).then_some(Missing::default()),
        };
        let status = ClusterStatus::new(
            Epoch::new(3),
            Some(NodeId::new(1)),
            vec![
                node(1, Health::Responding, Some(last(412, 120, 0))),
                node(2, Health::Responding, Some(last(0, 0, -7_200_000))),
                node(3, Health::NotResponding, Some(last(75_000, 1_200, 3))),
                node(4, Health::Down, None),
                node(10, Health::Unknown, None),
            ],
        );
        let expected = "\
epoch 3, node 1 leads

NODE  STATE           ADDRESS        LAST CHECK-IN  CHUNKS    STORED  MISSING  READS IN 10 S   CLOCK
1     responding      reeld-1:9000      412 ms ago     120  503.3 MB        0             12       -
2     responding      reeld-2:9000        0 ms ago       0       0 B        -              0  -2.0 h
3     not responding  reeld-3:9000     1.2 min ago    1200    5.0 GB        0            120   +3 ms
4     down            reeld-4:9000               -       -         -        -              -       -
10    unknown         reeld-10:9000              -       -         -        -              -       -
";
        assert_eq!(table(&status), expected);
    }

    #[test]
    fn a_table_begins_with_what_is_missing() {
        let table = |copies, lost| {
            let last_check_in = CheckInStatus {
                millis_ago: 0,
                chunks: 0,
                bytes: 0,
                recent_reads: 0,
                clock_ahead_millis: 0,
                missing: Some(Missing { copies, lost }),
            };
            let nodes = [1, 2].map(|id| node(id, Health::Responding, Some(last_check_in)));
            table(&ClusterStatus::new(
                Epoch::new(3),
                Some(NodeId::new(1)),
                nodes.into(),
            ))
        };
        let beginning = |copies, lost| {
            let table = table(copies, lost);
            let (beginning, _) = table.split_once("\n\n").unwrap();
            beginning.to_owned()
        };
        assert_eq!(beginning(0, 0), "epoch 3, node 1 leads");
        assert_eq!(beginning(5, 0), "epoch 3, node 1 leads\nmissing copies: 10");
        assert_eq!(
            beginning(5, 1),
            "epoch 3, node 1 leads\nmissing copies: 10\n\
             ALERT: missing copies that no other node can supply: 2"
        );
    }

    #[test]
    fn a_table_says_if_there_is_no_leader_or_no_node() {
        assert_eq!(
            table(&ClusterStatus::default()),
            "epoch 0, no leader, so this is only what the asked node knows by itself\n\
             no node is on the cluster map\n"
        );
    }
}
