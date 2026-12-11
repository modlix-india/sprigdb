//! The Redis Cluster presentation of a tenant's sharded Redis databases
//! (N2 M15 step 2b, SE1647).
//!
//! A Redis database on the storage engine splits by hash slot (SE1646):
//! each shard holds a range of slots and is led by one node. A tenant in
//! cluster mode (`redis.cluster_mode`, off by default) sees that as Redis
//! Cluster: `CLUSTER SLOTS`, `CLUSTER SHARDS` and `CLUSTER NODES` name each
//! slot range's leader by its Redis address, and a command whose first key
//! is in a slot led by another node is answered `MOVED <slot> <host:port>`,
//! so a cluster client sends it there. Without cluster mode a connection
//! is served for any key, wherever its shard is led (the engine reaches the
//! other nodes), and `CLUSTER` answers one node holding every slot, as
//! before.
//!
//! There is no `ASK`: a slot moves between shards by a split's cutover, a
//! short wait (as for SQL), not a migration a client takes part in.
//!
//! The gateway answers the questions ([`ClusterView`]): which nodes serve
//! a database's slots, and whether a tenant is in cluster mode.

use std::fmt::Write as _;

use bytes::Bytes;
use sprig_proto_redis::Frame;

/// Redis Cluster's slot count.
pub const SLOTS: u16 = 16_384;

/// A node as a Redis Cluster client sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterNode {
    /// Its 40-character node id ([`node_id`] of its gateway id).
    pub id: String,
    /// The host clients reach its Redis listener at.
    pub host: String,
    /// Its Redis listener's port.
    pub port: u16,
    /// This node.
    pub myself: bool,
}

impl ClusterNode {
    /// `host:port`, as `MOVED` and `CLUSTER NODES` give it.
    #[must_use]
    pub fn addr(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

/// A range of slots, `start..=end`, and the node that serves it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotRange {
    /// First slot.
    pub start: u16,
    /// Last slot (inclusive).
    pub end: u16,
    /// The leader of the shard holding these slots.
    pub node: ClusterNode,
}

/// What the gateway knows about a tenant's Redis databases across nodes.
pub trait ClusterView: Send + Sync + std::fmt::Debug {
    /// Whether tenant `scope`'s connections see Redis Cluster.
    fn cluster_mode(&self, scope: &str) -> bool;

    /// Database `db` of `scope`, by slot range, each with the node that
    /// serves it; empty when not known.
    fn slots(&self, scope: &str, db: u32) -> Vec<SlotRange>;

    /// Every node clients may reach (this one included).
    fn nodes(&self) -> Vec<ClusterNode>;

    /// The node serving slot `slot` of database `db` when it isn't this
    /// one; `None`: this node serves it (or nobody is known now: the
    /// command runs here and the engine finds the leader).
    fn moved(&self, scope: &str, db: u32, slot: u16) -> Option<ClusterNode>;
}

/// A gateway's node id as Redis Cluster shows it: the gateway id's letters
/// and digits, padded with zeros to 40 characters (every node names every
/// node alike).
#[must_use]
pub fn node_id(gateway_id: &str) -> String {
    format!(
        "{:0>40}",
        gateway_id
            .chars()
            .filter(char::is_ascii_alphanumeric)
            .take(40)
            .collect::<String>()
    )
}

/// The `MOVED` reply for `slot`, served at `to`.
#[must_use]
pub fn moved(slot: u16, to: &ClusterNode) -> Frame {
    Frame::error(format!("MOVED {slot} {}", to.addr()))
}

/// `CLUSTER SLOTS|SHARDS|NODES|INFO|MYID|KEYSLOT` in cluster mode, from the
/// view's `ranges` (the selected database's) and `nodes`. `None` for a
/// subcommand answered as one node would.
#[must_use]
pub fn answer(a: &[Bytes], ranges: &[SlotRange], nodes: &[ClusterNode]) -> Option<Frame> {
    let sub = String::from_utf8_lossy(a.get(1)?).to_ascii_uppercase();
    let me = nodes.iter().find(|n| n.myself);
    Some(match sub.as_str() {
        "SLOTS" => Frame::Array(
            ranges
                .iter()
                .map(|r| {
                    Frame::Array(vec![
                        Frame::Integer(i64::from(r.start)),
                        Frame::Integer(i64::from(r.end)),
                        Frame::Array(vec![
                            Frame::bulk(r.node.host.clone()),
                            Frame::Integer(i64::from(r.node.port)),
                            Frame::bulk(r.node.id.clone()),
                            Frame::Map(Vec::new()),
                        ]),
                    ])
                })
                .collect(),
        ),
        "SHARDS" => Frame::Array(
            ranges
                .iter()
                .map(|r| {
                    Frame::Map(vec![
                        (
                            Frame::bulk("slots"),
                            Frame::Array(vec![
                                Frame::Integer(i64::from(r.start)),
                                Frame::Integer(i64::from(r.end)),
                            ]),
                        ),
                        (
                            Frame::bulk("nodes"),
                            Frame::Array(vec![Frame::Map(vec![
                                (Frame::bulk("id"), Frame::bulk(r.node.id.clone())),
                                (Frame::bulk("port"), Frame::Integer(i64::from(r.node.port))),
                                (Frame::bulk("ip"), Frame::bulk(r.node.host.clone())),
                                (Frame::bulk("endpoint"), Frame::bulk(r.node.host.clone())),
                                (Frame::bulk("role"), Frame::bulk("master")),
                                (Frame::bulk("replication-offset"), Frame::Integer(0)),
                                (Frame::bulk("health"), Frame::bulk("online")),
                            ])]),
                        ),
                    ])
                })
                .collect(),
        ),
        "NODES" => Frame::bulk(nodes_text(ranges, nodes)),
        "MYID" => Frame::bulk(me.map(|n| n.id.clone()).unwrap_or_default()),
        "INFO" => {
            let assigned: u32 = ranges
                .iter()
                .map(|r| u32::from(r.end) - u32::from(r.start) + 1)
                .sum();
            let masters = nodes
                .iter()
                .filter(|n| ranges.iter().any(|r| r.node.id == n.id))
                .count();
            let state = if assigned == u32::from(SLOTS) {
                "ok"
            } else {
                "fail"
            };
            Frame::Verbatim(
                *b"txt",
                Bytes::from(format!(
                    "cluster_state:{state}\r\ncluster_slots_assigned:{assigned}\r\n\
                     cluster_slots_ok:{assigned}\r\ncluster_slots_pfail:0\r\n\
                     cluster_slots_fail:0\r\ncluster_known_nodes:{}\r\n\
                     cluster_size:{masters}\r\ncluster_current_epoch:1\r\n\
                     cluster_my_epoch:1\r\n",
                    nodes.len()
                )),
            )
        }
        _ => return None,
    })
}

/// `CLUSTER NODES`: one line per node, `id host:port@cport flags master
/// ping pong epoch link slots...`, its slot ranges at the end.
fn nodes_text(ranges: &[SlotRange], nodes: &[ClusterNode]) -> String {
    let mut out = String::new();
    for n in nodes {
        let mut line = format!(
            "{} {}@{} {} - 0 0 1 connected",
            n.id,
            n.addr(),
            u32::from(n.port) + 10_000,
            if n.myself { "myself,master" } else { "master" }
        );
        for r in ranges.iter().filter(|r| r.node.id == n.id) {
            let _ = if r.start == r.end {
                write!(line, " {}", r.start)
            } else {
                write!(line, " {}-{}", r.start, r.end)
            };
        }
        out.push_str(&line);
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: &str, port: u16, myself: bool) -> ClusterNode {
        ClusterNode {
            id: node_id(id),
            host: "10.0.0.1".into(),
            port,
            myself,
        }
    }

    fn args(a: &[&str]) -> Vec<Bytes> {
        a.iter().map(|s| Bytes::from(s.to_string())).collect()
    }

    #[test]
    fn node_ids_are_forty_characters_from_the_gateway_id() {
        assert_eq!(node_id("gw-1"), format!("{:0>40}", "gw1"));
        assert_eq!(node_id(&"a".repeat(60)).len(), 40);
    }

    #[test]
    fn moved_names_the_slot_and_the_address() {
        let f = moved(12182, &node("gw2", 6380, false));
        assert_eq!(f, Frame::error("MOVED 12182 10.0.0.1:6380"));
    }

    #[test]
    fn cluster_answers_follow_the_slot_ranges() {
        let (a, b) = (node("gw1", 6379, true), node("gw2", 6380, false));
        let ranges = vec![
            SlotRange {
                start: 0,
                end: 8191,
                node: a.clone(),
            },
            SlotRange {
                start: 8192,
                end: 16383,
                node: b.clone(),
            },
        ];
        let nodes = vec![a.clone(), b.clone()];
        let Some(Frame::Array(slots)) = answer(&args(&["CLUSTER", "SLOTS"]), &ranges, &nodes)
        else {
            panic!("SLOTS")
        };
        assert_eq!(slots.len(), 2);
        assert_eq!(
            slots[1],
            Frame::Array(vec![
                Frame::Integer(8192),
                Frame::Integer(16383),
                Frame::Array(vec![
                    Frame::bulk("10.0.0.1"),
                    Frame::Integer(6380),
                    Frame::bulk(b.id.clone()),
                    Frame::Map(Vec::new()),
                ]),
            ])
        );
        let Some(Frame::Bulk(text)) = answer(&args(&["cluster", "nodes"]), &ranges, &nodes) else {
            panic!("NODES")
        };
        let text = String::from_utf8_lossy(&text).into_owned();
        assert_eq!(
            text,
            format!(
                "{} 10.0.0.1:6379@16379 myself,master - 0 0 1 connected 0-8191\n\
                 {} 10.0.0.1:6380@16380 master - 0 0 1 connected 8192-16383\n",
                a.id, b.id
            )
        );
        let Some(Frame::Verbatim(_, info)) = answer(&args(&["CLUSTER", "INFO"]), &ranges, &nodes)
        else {
            panic!("INFO")
        };
        let info = String::from_utf8_lossy(&info).into_owned();
        assert!(info.contains("cluster_state:ok\r\n"), "{info}");
        assert!(info.contains("cluster_size:2\r\n"), "{info}");
        assert!(info.contains("cluster_known_nodes:2\r\n"), "{info}");
        assert_eq!(
            answer(&args(&["CLUSTER", "MYID"]), &ranges, &nodes),
            Some(Frame::bulk(a.id.clone()))
        );
        assert_eq!(
            answer(&args(&["CLUSTER", "KEYSLOT", "x"]), &ranges, &nodes),
            None
        );
    }
}
