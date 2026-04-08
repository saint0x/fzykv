use std::collections::{BTreeMap, BTreeSet};

use thiserror::Error;

pub type NodeId = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FencingToken {
    pub node_id: NodeId,
    pub term: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    pub index: u64,
    pub term: u64,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct NodeState {
    pub id: NodeId,
    pub az: String,
    pub role: Role,
    pub current_term: u64,
    pub voted_for: Option<NodeId>,
    pub commit_index: u64,
    pub applied_index: u64,
    pub online: bool,
    pub log: Vec<LogEntry>,
}

impl NodeState {
    fn last_log_index(&self) -> u64 {
        self.log.last().map(|entry| entry.index).unwrap_or(0)
    }

    fn last_log_term(&self) -> u64 {
        self.log.last().map(|entry| entry.term).unwrap_or(0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ElectionOutcome {
    pub term: u64,
    pub votes_granted: usize,
    pub became_leader: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProposeOutcome {
    pub term: u64,
    pub index: u64,
    pub replicated: usize,
    pub committed: bool,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConsensusError {
    #[error("unknown node: {0}")]
    UnknownNode(NodeId),
    #[error("node already exists: {0}")]
    NodeExists(NodeId),
    #[error("cannot remove last node")]
    LastNodeRemoval,
    #[error("node is offline: {0}")]
    Offline(NodeId),
    #[error("node is not leader: {0}")]
    NotLeader(NodeId),
    #[error("stale fencing token for node {node_id}: token_term={token_term} current_term={current_term}")]
    Fenced {
        node_id: NodeId,
        token_term: u64,
        current_term: u64,
    },
}

#[derive(Debug, Clone)]
pub struct ConsensusCluster {
    nodes: BTreeMap<NodeId, NodeState>,
    dropped_links: BTreeSet<(NodeId, NodeId)>,
    last_leader_az: Option<String>,
}

impl ConsensusCluster {
    pub fn new(node_ids: &[NodeId]) -> Self {
        let mut nodes = BTreeMap::new();
        for node_id in node_ids {
            nodes.insert(
                *node_id,
                NodeState {
                    id: *node_id,
                    az: "az-0".to_string(),
                    role: Role::Follower,
                    current_term: 0,
                    voted_for: None,
                    commit_index: 0,
                    applied_index: 0,
                    online: true,
                    log: Vec::new(),
                },
            );
        }
        Self {
            nodes,
            dropped_links: BTreeSet::new(),
            last_leader_az: None,
        }
    }

    pub fn quorum_size(&self) -> usize {
        (self.nodes.len() / 2) + 1
    }

    pub fn node(&self, node_id: NodeId) -> Option<&NodeState> {
        self.nodes.get(&node_id)
    }

    pub fn leader(&self) -> Option<NodeId> {
        self.nodes
            .values()
            .find(|node| node.role == Role::Leader && node.online)
            .map(|node| node.id)
    }

    pub fn tick_failover(&mut self) -> Result<Option<NodeId>, ConsensusError> {
        if self.leader().is_some() {
            return Ok(None);
        }

        let mut candidates: Vec<&NodeState> =
            self.nodes.values().filter(|node| node.online).collect();
        if let Some(last_az) = &self.last_leader_az {
            let cross_az: Vec<&NodeState> = candidates
                .iter()
                .copied()
                .filter(|node| node.az != *last_az)
                .collect();
            if !cross_az.is_empty() {
                candidates = cross_az;
            }
        }

        let candidate = candidates
            .into_iter()
            .max_by(|a, b| {
                a.last_log_term()
                    .cmp(&b.last_log_term())
                    .then(a.last_log_index().cmp(&b.last_log_index()))
                    .then(b.id.cmp(&a.id))
            })
            .map(|node| node.id);

        let Some(candidate_id) = candidate else {
            return Ok(None);
        };

        let outcome = self.start_election(candidate_id)?;
        if outcome.became_leader {
            Ok(Some(candidate_id))
        } else {
            Ok(None)
        }
    }

    pub fn set_online(&mut self, node_id: NodeId, online: bool) -> Result<(), ConsensusError> {
        let node = self
            .nodes
            .get_mut(&node_id)
            .ok_or(ConsensusError::UnknownNode(node_id))?;
        node.online = online;
        if !online && node.role == Role::Leader {
            self.last_leader_az = Some(node.az.clone());
            node.role = Role::Follower;
        }
        Ok(())
    }

    pub fn set_node_az(
        &mut self,
        node_id: NodeId,
        az: impl Into<String>,
    ) -> Result<(), ConsensusError> {
        let node = self
            .nodes
            .get_mut(&node_id)
            .ok_or(ConsensusError::UnknownNode(node_id))?;
        node.az = az.into();
        Ok(())
    }

    pub fn online_az_count(&self) -> usize {
        let mut azs = BTreeSet::new();
        for node in self.nodes.values() {
            if node.online {
                azs.insert(node.az.clone());
            }
        }
        azs.len()
    }

    pub fn add_node(&mut self, node_id: NodeId) -> Result<(), ConsensusError> {
        if self.nodes.contains_key(&node_id) {
            return Err(ConsensusError::NodeExists(node_id));
        }
        self.nodes.insert(
            node_id,
            NodeState {
                id: node_id,
                az: "az-0".to_string(),
                role: Role::Follower,
                current_term: 0,
                voted_for: None,
                commit_index: 0,
                applied_index: 0,
                online: true,
                log: Vec::new(),
            },
        );
        Ok(())
    }

    pub fn remove_node(&mut self, node_id: NodeId) -> Result<(), ConsensusError> {
        if self.nodes.len() <= 1 {
            return Err(ConsensusError::LastNodeRemoval);
        }
        let removed = self.nodes.remove(&node_id);
        let Some(removed_node) = removed else {
            return Err(ConsensusError::UnknownNode(node_id));
        };
        if removed_node.role == Role::Leader {
            self.last_leader_az = Some(removed_node.az.clone());
        }
        self.dropped_links
            .retain(|(a, b)| *a != node_id && *b != node_id);
        Ok(())
    }

    pub fn partition(&mut self, a: NodeId, b: NodeId) {
        self.dropped_links.insert((a, b));
        self.dropped_links.insert((b, a));
    }

    pub fn heal(&mut self, a: NodeId, b: NodeId) {
        self.dropped_links.remove(&(a, b));
        self.dropped_links.remove(&(b, a));
    }

    pub fn start_election(
        &mut self,
        candidate_id: NodeId,
    ) -> Result<ElectionOutcome, ConsensusError> {
        let (term, last_log_term, last_log_index) = {
            let candidate = self
                .nodes
                .get_mut(&candidate_id)
                .ok_or(ConsensusError::UnknownNode(candidate_id))?;
            if !candidate.online {
                return Err(ConsensusError::Offline(candidate_id));
            }
            candidate.current_term += 1;
            candidate.role = Role::Candidate;
            candidate.voted_for = Some(candidate_id);
            (
                candidate.current_term,
                candidate.last_log_term(),
                candidate.last_log_index(),
            )
        };

        let mut votes_granted = 1usize;
        let node_ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for voter_id in node_ids {
            if voter_id == candidate_id {
                continue;
            }
            if self.request_vote(voter_id, candidate_id, term, last_log_term, last_log_index)? {
                votes_granted += 1;
            }
        }

        let quorum = self.quorum_size();
        let became_leader = votes_granted >= quorum;
        let mut leader_az: Option<String> = None;
        {
            let candidate = self
                .nodes
                .get_mut(&candidate_id)
                .ok_or(ConsensusError::UnknownNode(candidate_id))?;
            candidate.role = if became_leader {
                Role::Leader
            } else {
                Role::Follower
            };
            if became_leader {
                leader_az = Some(candidate.az.clone());
            }
        }
        if let Some(az) = leader_az {
            self.last_leader_az = Some(az);
        }
        if became_leader {
            for (id, node) in &mut self.nodes {
                if *id != candidate_id {
                    node.role = Role::Follower;
                    if node.current_term < term {
                        node.current_term = term;
                    }
                }
            }
        }

        Ok(ElectionOutcome {
            term,
            votes_granted,
            became_leader,
        })
    }

    pub fn leader_token(&self, leader_id: NodeId) -> Result<FencingToken, ConsensusError> {
        let node = self
            .nodes
            .get(&leader_id)
            .ok_or(ConsensusError::UnknownNode(leader_id))?;
        if !node.online {
            return Err(ConsensusError::Offline(leader_id));
        }
        if node.role != Role::Leader {
            return Err(ConsensusError::NotLeader(leader_id));
        }
        Ok(FencingToken {
            node_id: leader_id,
            term: node.current_term,
        })
    }

    pub fn propose_with_token(
        &mut self,
        token: FencingToken,
        payload: Vec<u8>,
    ) -> Result<ProposeOutcome, ConsensusError> {
        let global_term = self
            .nodes
            .values()
            .map(|node| node.current_term)
            .max()
            .unwrap_or(0);

        {
            let leader = self
                .nodes
                .get(&token.node_id)
                .ok_or(ConsensusError::UnknownNode(token.node_id))?;
            if !leader.online {
                return Err(ConsensusError::Offline(token.node_id));
            }
            if leader.role != Role::Leader {
                return Err(ConsensusError::NotLeader(token.node_id));
            }
            if token.term != leader.current_term || token.term < global_term {
                return Err(ConsensusError::Fenced {
                    node_id: token.node_id,
                    token_term: token.term,
                    current_term: leader.current_term.max(global_term),
                });
            }
        }

        let (new_index, term) = {
            let leader = self
                .nodes
                .get_mut(&token.node_id)
                .ok_or(ConsensusError::UnknownNode(token.node_id))?;
            let index = leader.last_log_index() + 1;
            let term = leader.current_term;
            leader.log.push(LogEntry {
                index,
                term,
                payload: payload.clone(),
            });
            (index, term)
        };

        let mut replicated = 1usize;
        let peer_ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for peer_id in peer_ids {
            if peer_id == token.node_id {
                continue;
            }
            if !self.can_reach(token.node_id, peer_id) {
                continue;
            }
            let Some(peer) = self.nodes.get_mut(&peer_id) else {
                continue;
            };
            if !peer.online {
                continue;
            }
            peer.current_term = peer.current_term.max(term);
            peer.log.push(LogEntry {
                index: new_index,
                term,
                payload: payload.clone(),
            });
            replicated += 1;
        }

        let committed = replicated >= self.quorum_size();
        if committed {
            for node in self.nodes.values_mut() {
                let has_entry = node
                    .log
                    .iter()
                    .any(|entry| entry.index == new_index && entry.term == term);
                if has_entry {
                    node.commit_index = node.commit_index.max(new_index);
                }
            }
        }

        Ok(ProposeOutcome {
            term,
            index: new_index,
            replicated,
            committed,
        })
    }

    pub fn apply_committed(&mut self, node_id: NodeId) -> Result<u64, ConsensusError> {
        let node = self
            .nodes
            .get_mut(&node_id)
            .ok_or(ConsensusError::UnknownNode(node_id))?;
        if !node.online {
            return Err(ConsensusError::Offline(node_id));
        }
        node.applied_index = node.commit_index;
        Ok(node.applied_index)
    }

    pub fn apply_all_committed(&mut self) {
        for node in self.nodes.values_mut() {
            if node.online {
                node.applied_index = node.commit_index;
            }
        }
    }

    fn request_vote(
        &mut self,
        voter_id: NodeId,
        candidate_id: NodeId,
        candidate_term: u64,
        candidate_last_log_term: u64,
        candidate_last_log_index: u64,
    ) -> Result<bool, ConsensusError> {
        if !self.can_reach(candidate_id, voter_id) {
            return Ok(false);
        }
        let voter = self
            .nodes
            .get_mut(&voter_id)
            .ok_or(ConsensusError::UnknownNode(voter_id))?;
        if !voter.online {
            return Ok(false);
        }
        if candidate_term < voter.current_term {
            return Ok(false);
        }
        if candidate_term > voter.current_term {
            voter.current_term = candidate_term;
            voter.voted_for = None;
            voter.role = Role::Follower;
        }

        let voter_last_log_term = voter.last_log_term();
        let voter_last_log_index = voter.last_log_index();
        let candidate_up_to_date = candidate_last_log_term > voter_last_log_term
            || (candidate_last_log_term == voter_last_log_term
                && candidate_last_log_index >= voter_last_log_index);
        if !candidate_up_to_date {
            return Ok(false);
        }

        if voter.voted_for.is_none() || voter.voted_for == Some(candidate_id) {
            voter.voted_for = Some(candidate_id);
            return Ok(true);
        }
        Ok(false)
    }

    fn can_reach(&self, a: NodeId, b: NodeId) -> bool {
        !self.dropped_links.contains(&(a, b))
    }
}

#[cfg(test)]
mod tests {
    use super::{ConsensusCluster, ConsensusError, Role};

    #[test]
    fn elects_single_leader_with_quorum() {
        let mut cluster = ConsensusCluster::new(&[1, 2, 3]);
        let outcome = cluster.start_election(1).expect("election");
        assert!(outcome.became_leader);
        assert_eq!(outcome.term, 1);
        assert_eq!(outcome.votes_granted, 3);
        assert_eq!(cluster.leader(), Some(1));
        assert_eq!(cluster.node(1).expect("node1").role, Role::Leader);
        assert_eq!(cluster.node(2).expect("node2").role, Role::Follower);
        assert_eq!(cluster.node(3).expect("node3").role, Role::Follower);
    }

    #[test]
    fn commit_index_advances_only_with_quorum_and_applies_later() {
        let mut cluster = ConsensusCluster::new(&[1, 2, 3]);
        cluster.start_election(1).expect("elect");
        let token = cluster.leader_token(1).expect("leader token");

        cluster.set_online(3, false).expect("offline");
        let committed = cluster
            .propose_with_token(token, b"tx-1".to_vec())
            .expect("propose");
        assert!(committed.committed);
        assert_eq!(committed.replicated, 2);
        assert_eq!(cluster.node(1).expect("n1").commit_index, 1);
        assert_eq!(cluster.node(1).expect("n1").applied_index, 0);

        cluster.apply_committed(1).expect("apply");
        cluster.apply_committed(2).expect("apply");
        assert_eq!(cluster.node(1).expect("n1").applied_index, 1);
        assert_eq!(cluster.node(2).expect("n2").applied_index, 1);

        cluster.set_online(2, false).expect("offline");
        let token2 = cluster.leader_token(1).expect("leader token");
        let not_committed = cluster
            .propose_with_token(token2, b"tx-2".to_vec())
            .expect("propose");
        assert!(!not_committed.committed);
        assert_eq!(cluster.node(1).expect("n1").commit_index, 1);
    }

    #[test]
    fn stale_leader_token_is_fenced_after_new_term() {
        let mut cluster = ConsensusCluster::new(&[1, 2, 3]);
        cluster.start_election(1).expect("elect n1");
        let stale = cluster.leader_token(1).expect("token n1");

        cluster.partition(1, 2);
        cluster.partition(1, 3);
        cluster.start_election(2).expect("elect n2");
        cluster.heal(1, 2);
        cluster.heal(1, 3);

        let err = cluster
            .propose_with_token(stale, b"stale-write".to_vec())
            .expect_err("fenced");
        assert!(matches!(
            err,
            ConsensusError::NotLeader(1) | ConsensusError::Fenced { .. }
        ));
    }

    #[test]
    fn automatic_failover_elects_new_leader_and_fences_old_token() {
        let mut cluster = ConsensusCluster::new(&[1, 2, 3]);
        cluster.start_election(1).expect("elect n1");
        let stale = cluster.leader_token(1).expect("token n1");

        cluster.set_online(1, false).expect("n1 offline");
        let failover = cluster.tick_failover().expect("failover tick");
        assert_eq!(failover, Some(2));
        assert_eq!(cluster.leader(), Some(2));

        let stale_err = cluster
            .propose_with_token(stale, b"stale-write".to_vec())
            .expect_err("stale token fenced");
        assert!(matches!(
            stale_err,
            ConsensusError::Offline(1)
                | ConsensusError::NotLeader(1)
                | ConsensusError::Fenced { .. }
        ));

        let token2 = cluster.leader_token(2).expect("token n2");
        let accepted = cluster
            .propose_with_token(token2, b"after-failover".to_vec())
            .expect("new leader write");
        assert!(accepted.committed);
        cluster.apply_all_committed();
        assert!(cluster.node(2).expect("n2").applied_index >= 1);
    }

    #[test]
    fn membership_add_remove_updates_quorum_and_leader_validity() {
        let mut cluster = ConsensusCluster::new(&[1, 2, 3]);
        assert_eq!(cluster.quorum_size(), 2);

        cluster.add_node(4).expect("add n4");
        assert_eq!(cluster.quorum_size(), 3);
        assert!(cluster.node(4).is_some());

        cluster.start_election(1).expect("elect n1");
        assert_eq!(cluster.leader(), Some(1));

        cluster.remove_node(1).expect("remove leader");
        assert_eq!(cluster.leader(), None);
        assert_eq!(cluster.quorum_size(), 2);
        assert!(cluster.node(1).is_none());

        let elected = cluster.tick_failover().expect("re-elect");
        assert_eq!(elected, Some(2));
        assert_eq!(cluster.leader(), Some(2));
    }

    #[test]
    fn failover_prefers_other_az_when_available() {
        let mut cluster = ConsensusCluster::new(&[1, 2, 3]);
        cluster.set_node_az(1, "az-a").expect("az1");
        cluster.set_node_az(2, "az-b").expect("az2");
        cluster.set_node_az(3, "az-b").expect("az3");
        assert_eq!(cluster.online_az_count(), 2);

        cluster.start_election(1).expect("leader az-a");
        cluster.set_online(1, false).expect("down leader");

        let elected = cluster.tick_failover().expect("failover");
        assert_eq!(elected, Some(2));
        assert_eq!(cluster.leader(), Some(2));
    }
}
