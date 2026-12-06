//! Fixed cluster membership.

use std::collections::BTreeSet;

use crate::error::Error;
use crate::types::NodeId;

/// Identity of a node and the fixed set of servers in its cluster.
///
/// Membership never changes in this version (no §6). Members are kept sorted,
/// so iterating over peers, and therefore the order of outgoing messages, is
/// deterministic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    id: NodeId,
    members: BTreeSet<NodeId>,
}

impl Config {
    /// Creates the configuration of node `id` in a cluster of `members`.
    ///
    /// `members` must include `id` itself; duplicates are ignored.
    pub fn new(id: NodeId, members: impl IntoIterator<Item = NodeId>) -> Result<Self, Error> {
        let members: BTreeSet<NodeId> = members.into_iter().collect();
        if !members.contains(&id) {
            return Err(Error::NotAMember(id));
        }
        Ok(Self { id, members })
    }

    /// This node's id.
    pub fn id(&self) -> NodeId {
        self.id
    }

    /// Every server in the cluster, including this one.
    pub fn members(&self) -> &BTreeSet<NodeId> {
        &self.members
    }

    /// Whether `id` is a server of this cluster (this node included).
    pub fn is_member(&self, id: NodeId) -> bool {
        self.members.contains(&id)
    }

    /// Every server in the cluster except this one.
    pub fn peers(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.members.iter().copied().filter(move |&m| m != self.id)
    }

    /// Number of votes needed to win an election: a strict majority of all
    /// configured members, whether they are reachable or not (§5.2).
    pub fn quorum(&self) -> usize {
        self.members.len() / 2 + 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(raw: &[u64]) -> Vec<NodeId> {
        raw.iter().copied().map(NodeId::new).collect()
    }

    #[test]
    fn node_must_be_a_member_of_its_own_cluster() {
        assert_eq!(
            Config::new(NodeId::new(4), ids(&[1, 2, 3])),
            Err(Error::NotAMember(NodeId::new(4)))
        );
    }

    #[test]
    fn quorum_is_a_strict_majority_of_all_members() {
        let quorum = |n: u64| {
            let members: Vec<u64> = (1..=n).collect();
            Config::new(NodeId::new(1), ids(&members)).unwrap().quorum()
        };
        assert_eq!(quorum(1), 1);
        assert_eq!(quorum(2), 2);
        assert_eq!(quorum(3), 2);
        assert_eq!(quorum(4), 3);
        assert_eq!(quorum(5), 3);
    }

    #[test]
    fn peers_exclude_self_and_duplicates() {
        let config = Config::new(NodeId::new(2), ids(&[3, 1, 2, 3])).unwrap();
        assert_eq!(config.peers().collect::<Vec<_>>(), ids(&[1, 3]));
        assert_eq!(config.members().len(), 3);
    }
}
