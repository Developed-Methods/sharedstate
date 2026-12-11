//! High-level entry point that provisions everything a node needs to share
//! state with a cluster: the RPC listener, peer discovery, leader election,
//! and the state sync task.
//!
//! Voters are configured with each other's addresses. Observers that can
//! reach the voters individually are configured the same way; observers
//! that can only reach them through a shared address set
//! [`SharedStateConfig::voter_gateway`] instead and need no voter
//! addresses at all. Observers that other nodes must never dial or use as
//! a relay clear [`SharedStateConfig::accessible`].

use std::{collections::HashMap, sync::Arc};

use message_encoding::MessageEncoding;
use sequenced_broadcast::{SequencedBroadcastSettings, SettingsError};
use tokio::{
    sync::{
        Mutex,
        mpsc::{self, error::SendError},
        watch,
    },
    task::JoinHandle,
};

use crate::{
    cluster::{
        leader::{LeaderTask, LeaderTiming, PeerExpiry},
        node_state::{NodeState, PeerState, SyncStatus},
        peer_connections::{PeerConnections, PeerLinkStats},
        peer_discovery::{PeerDiscoveryTask, PeerDiscoveryTiming},
        rpc_server::RpcServer,
        state_sync::{StateSyncTask, StateSyncTiming},
    },
    protocol::messages::{ElectionTerm, LeaderMode, LeaderState},
    state::{
        deterministic_state::DeterministicState,
        recoverable_state::RecoverableState,
        subscribable_state::{StateHandle, SubscribableState},
    },
    transport::{channels::NetIoSettings, traits::SyncIOListener},
    utils::unique_state_id,
};

pub struct SharedStateConfig<I: SyncIOListener, D: DeterministicState> {
    pub io: Arc<I>,
    pub my_address: I::Address,
    pub can_lead: bool,
    /// Whether other nodes may dial this node and use it as a relay. See
    /// [`NodeState::accessible`]. Must be `true` when `can_lead` is set.
    pub accessible: bool,
    /// For observers that cannot dial voters individually: an address (such
    /// as a load balancer) that reaches some voter. See
    /// [`NodeState::voter_gateway`]. Must be `None` when `can_lead` is set.
    pub voter_gateway: Option<I::Address>,
    pub initial_peers: Vec<I::Address>,
    pub initial_state: D,
    pub settings: SharedStateSettings,
}

pub struct SharedStateRecoverableConfig<I: SyncIOListener, D: DeterministicState> {
    pub io: Arc<I>,
    pub my_address: I::Address,
    pub can_lead: bool,
    /// See [`SharedStateConfig::accessible`].
    pub accessible: bool,
    /// See [`SharedStateConfig::voter_gateway`].
    pub voter_gateway: Option<I::Address>,
    pub initial_peers: Vec<I::Address>,
    pub initial_state: RecoverableState<D>,
    pub settings: SharedStateSettings,
}

#[derive(Debug)]
pub enum ConfigError {
    Broadcast(SettingsError),
    /// Voters reach each other directly; a gateway only makes sense for
    /// observers. Refusing it avoids a voter dialing itself through the
    /// load balancer.
    VoterWithGateway,
    /// The gateway is a dial target for other nodes, so it can never be
    /// this node's own address.
    GatewayIsSelf,
    /// Voters must be able to dial each other to elect a leader and feed
    /// the rest of the cluster.
    VoterNotAccessible,
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Broadcast(error) => write!(f, "invalid broadcast settings: {error:?}"),
            Self::VoterWithGateway => write!(f, "voter_gateway is only valid when can_lead is false"),
            Self::GatewayIsSelf => write!(f, "voter_gateway cannot be this node's own address"),
            Self::VoterNotAccessible => write!(f, "accessible must be true when can_lead is true"),
        }
    }
}

impl std::error::Error for ConfigError {}

impl From<SettingsError> for ConfigError {
    fn from(error: SettingsError) -> Self {
        Self::Broadcast(error)
    }
}

#[derive(Clone, Debug, Default)]
pub struct SharedStateSettings {
    pub net: NetIoSettings,
    pub broadcast: SequencedBroadcastSettings,
    pub discovery_timing: PeerDiscoveryTiming,
    pub leader_timing: LeaderTiming,
    pub sync_timing: StateSyncTiming,
    pub peer_expiry: PeerExpiry,
    /// How many other voters must back a voter before it leads. See
    /// [`LeaderTask::with_min_leader_peers`]; zero disables the floor.
    pub min_leader_peers: usize,
}

const ACTION_QUEUE_CAPACITY: usize = 512;

/// A running shared-state node. Dropping it stops the background tasks.
pub struct SharedState<I: SyncIOListener, D: DeterministicState> {
    node: Arc<NodeState<I::Address, D>>,
    actions_tx: mpsc::Sender<(I::Address, D::Action)>,
    peer_connections: Arc<PeerConnections<I, D>>,
    rpc_server: Arc<RpcServer<I::Address, D>>,
    tasks: Vec<JoinHandle<()>>,
}

/// Failure counters for this node's links since it started, to export as
/// metrics. The logs only mark when a failure starts and ends; these count
/// each one.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LinkStats<A> {
    pub peers: Vec<(A, PeerLinkStats)>,
    /// Actions other nodes forwarded here that were rejected because the
    /// local action queue was full.
    pub rejected_forwarded_actions: u64,
}

impl<I, D> SharedState<I, D>
where
    I: SyncIOListener,
    D: DeterministicState + MessageEncoding,
    D::Action: MessageEncoding,
    D::AuthorityAction: MessageEncoding,
{
    pub fn start(config: SharedStateConfig<I, D>) -> Result<Self, ConfigError> {
        let SharedStateConfig {
            io,
            my_address,
            can_lead,
            accessible,
            voter_gateway,
            initial_peers,
            initial_state,
            settings,
        } = config;

        Self::start_recoverable(SharedStateRecoverableConfig {
            io,
            my_address,
            can_lead,
            accessible,
            voter_gateway,
            initial_peers,
            initial_state: RecoverableState::new(unique_state_id(&my_address), initial_state),
            settings,
        })
    }

    pub fn start_recoverable(config: SharedStateRecoverableConfig<I, D>) -> Result<Self, ConfigError> {
        let SharedStateRecoverableConfig {
            io,
            my_address,
            can_lead,
            accessible,
            voter_gateway,
            initial_peers,
            initial_state,
            settings,
        } = config;

        if can_lead && voter_gateway.is_some() {
            return Err(ConfigError::VoterWithGateway);
        }
        if can_lead && !accessible {
            return Err(ConfigError::VoterNotAccessible);
        }
        if voter_gateway == Some(my_address) {
            return Err(ConfigError::GatewayIsSelf);
        }

        let peers = initial_peers
            .into_iter()
            .filter(|peer| *peer != my_address && Some(*peer) != voter_gateway)
            .map(|peer| (peer, PeerState::empty(peer)))
            .collect::<HashMap<_, _>>();

        let node = Arc::new(NodeState {
            my_address,
            can_lead,
            accessible,
            voter_gateway,
            gateway_view: Mutex::new(None),
            peers: Mutex::new(peers),
            state: SubscribableState::new(initial_state, settings.broadcast.clone())?,
            leader_state: Mutex::new(LeaderState {
                term: ElectionTerm::default(),
                mode: LeaderMode::NoLeader,
            }),
            sync_status: watch::Sender::new(SyncStatus::NotSynced),
        });

        let peer_connections = Arc::new(PeerConnections::new(io.clone(), settings.net.clone(), node.clone()));
        let (actions_tx, actions_rx) = mpsc::channel(ACTION_QUEUE_CAPACITY);
        let rpc_server = Arc::new(RpcServer::new(node.clone(), actions_tx.clone()));

        /* other voters dial us on their discovery rounds, so two rounds
         * without hearing of one means we really are alone */
        let lone_leader_grace = settings
            .leader_timing
            .lone_leader_grace
            .unwrap_or(settings.discovery_timing.observation_interval * 2);

        let tasks = vec![
            rpc_server.clone().start_listener(io.clone(), settings.net.clone()),
            tokio::spawn(
                PeerDiscoveryTask::new(node.clone(), peer_connections.clone(), settings.discovery_timing).run(),
            ),
            tokio::spawn(
                LeaderTask::new(node.clone(), settings.leader_timing, settings.peer_expiry)
                    .with_lone_leader_grace(lone_leader_grace)
                    .with_min_leader_peers(settings.min_leader_peers)
                    .run(),
            ),
            tokio::spawn(
                StateSyncTask::new(
                    node.clone(),
                    peer_connections.clone(),
                    io,
                    settings.net,
                    actions_rx,
                    settings.sync_timing,
                )
                .run(),
            ),
        ];

        Ok(Self {
            node,
            actions_tx,
            peer_connections,
            rpc_server,
            tasks,
        })
    }

    pub fn my_address(&self) -> I::Address {
        self.node.my_address
    }

    pub fn can_lead(&self) -> bool {
        self.node.can_lead
    }

    pub fn accessible(&self) -> bool {
        self.node.accessible
    }

    pub fn voter_gateway(&self) -> Option<I::Address> {
        self.node.voter_gateway
    }

    /// The underlying node state, for inspecting peers or leader details.
    pub fn node(&self) -> &Arc<NodeState<I::Address, D>> {
        &self.node
    }

    /// A read handle over the deterministic state.
    pub fn state_handle(&self) -> StateHandle<D> {
        self.node.state.create_handle()
    }

    pub async fn leader_state(&self) -> LeaderState<I::Address> {
        self.node.leader_state.lock().await.clone()
    }

    /// Queues an action originating from this node. The sync task applies it
    /// with authority when leading and forwards it to the leader otherwise.
    pub async fn submit_action(&self, action: D::Action) -> Result<(), SendError<(I::Address, D::Action)>> {
        self.actions_tx.send((self.node.my_address, action)).await
    }

    /// Sender for queueing actions on behalf of other sources.
    pub fn actions_sender(&self) -> mpsc::Sender<(I::Address, D::Action)> {
        self.actions_tx.clone()
    }

    pub fn link_stats(&self) -> LinkStats<I::Address> {
        LinkStats {
            peers: self.peer_connections.link_stats(),
            rejected_forwarded_actions: self.rpc_server.rejected_forwarded_actions(),
        }
    }
}

impl<I: SyncIOListener, D: DeterministicState> Drop for SharedState<I, D> {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        io::Result,
        time::{Duration, Instant},
    };

    use super::*;
    use crate::{
        cluster::{leader::LeaderTiming, peer_discovery::PeerDiscoveryTiming, state_sync::StateSyncTiming},
        state::recoverable_state::RecoverableStateAction,
        transport::simulated::{SimulatedIo, SimulatedNet},
    };

    #[derive(Clone, Debug, Default, PartialEq, Eq)]
    struct KvState {
        seq: u64,
        values: BTreeMap<u64, u64>,
    }

    impl DeterministicState for KvState {
        type Action = (u64, u64);
        type AuthorityAction = (u64, u64);

        fn accept_seq(&self) -> u64 {
            self.seq
        }

        fn authority(&self, action: Self::Action) -> Self::AuthorityAction {
            action
        }

        fn update(&mut self, (key, value): &Self::AuthorityAction) {
            self.values.insert(*key, *value);
            self.seq += 1;
        }
    }

    impl MessageEncoding for KvState {
        fn write_to<T: std::io::Write>(&self, out: &mut T) -> Result<usize> {
            let mut sum = self.seq.write_to(out)?;
            sum += (self.values.len() as u64).write_to(out)?;
            for (key, value) in &self.values {
                sum += key.write_to(out)?;
                sum += value.write_to(out)?;
            }
            Ok(sum)
        }

        fn read_from<T: std::io::Read>(read: &mut T) -> Result<Self> {
            let seq = MessageEncoding::read_from(read)?;
            let len = u64::read_from(read)? as usize;
            let mut values = BTreeMap::new();
            for _ in 0..len {
                values.insert(MessageEncoding::read_from(read)?, MessageEncoding::read_from(read)?);
            }
            Ok(Self { seq, values })
        }
    }

    fn fast_settings() -> SharedStateSettings {
        SharedStateSettings {
            net: NetIoSettings {
                process_timeout: Duration::from_secs(1),
                message_timeout: Duration::from_secs(2),
            },
            broadcast: SequencedBroadcastSettings::default(),
            discovery_timing: PeerDiscoveryTiming {
                observation_interval: Duration::from_millis(50),
                max_concurrent_observations: 8,
                gateway_view_ttl: Duration::from_secs(2),
            },
            leader_timing: LeaderTiming {
                tick_interval: Duration::from_millis(25),
                ..Default::default()
            },
            sync_timing: StateSyncTiming {
                leader_poll_interval: Duration::from_millis(20),
                retry_delay: Duration::from_millis(50),
                ..Default::default()
            },
            peer_expiry: Default::default(),
            min_leader_peers: 0,
        }
    }

    async fn start_node(
        net: &SimulatedNet,
        address: u64,
        can_lead: bool,
        peers: &[u64],
    ) -> SharedState<SimulatedIo, KvState> {
        let io = net.start_io(address).await;
        SharedState::start(SharedStateConfig {
            io,
            my_address: address,
            can_lead,
            accessible: true,
            voter_gateway: None,
            initial_peers: peers.to_vec(),
            initial_state: KvState::default(),
            settings: fast_settings(),
        })
        .unwrap()
    }

    /// An observer that only knows the voter set through `gateway`.
    async fn start_observer_via_gateway(
        net: &SimulatedNet,
        address: u64,
        gateway: u64,
        peers: &[u64],
    ) -> SharedState<SimulatedIo, KvState> {
        let io = net.start_io(address).await;
        SharedState::start(SharedStateConfig {
            io,
            my_address: address,
            can_lead: false,
            accessible: true,
            voter_gateway: Some(gateway),
            initial_peers: peers.to_vec(),
            initial_state: KvState::default(),
            settings: fast_settings(),
        })
        .unwrap()
    }

    /// An observer other nodes must never dial or relay through.
    async fn start_inaccessible_node(
        net: &SimulatedNet,
        address: u64,
        voter_gateway: Option<u64>,
        peers: &[u64],
    ) -> SharedState<SimulatedIo, KvState> {
        let io = net.start_io(address).await;
        SharedState::start(SharedStateConfig {
            io,
            my_address: address,
            can_lead: false,
            accessible: false,
            voter_gateway,
            initial_peers: peers.to_vec(),
            initial_state: KvState::default(),
            settings: fast_settings(),
        })
        .unwrap()
    }

    async fn assert_never_learned(nodes: &[&SharedState<SimulatedIo, KvState>], net: &SimulatedNet, hidden: u64) {
        for node in nodes {
            let peers = node.node().peers.lock().await;
            assert!(!peers.contains_key(&hidden), "node {} learned the inaccessible node", node.my_address());
            assert_eq!(
                net.dials(node.my_address(), hidden).await,
                0,
                "node {} dialed the inaccessible node",
                node.my_address()
            );
        }
    }

    const GATEWAY: u64 = 100;

    /// Three voters behind a gateway that cannot dial back out to observers,
    /// already agreed on voter 1 as leader.
    async fn start_voters_behind_gateway(net: &SimulatedNet) -> [SharedState<SimulatedIo, KvState>; 3] {
        let voters = [
            start_node(net, 1, true, &[2, 3]).await,
            start_node(net, 2, true, &[1, 3]).await,
            start_node(net, 3, true, &[1, 2]).await,
        ];
        net.add_gateway(GATEWAY, vec![1, 2, 3]).await;
        wait_for_leader(&[&voters[0], &voters[1], &voters[2]], 1).await;
        voters
    }

    async fn block_dials_to_observers(net: &SimulatedNet, observers: &[u64]) {
        for voter in [1, 2, 3] {
            for observer in observers {
                net.set_dial_blocked(voter, *observer, true).await;
            }
        }
    }

    async fn wait_for<F: FnMut() -> bool>(what: &str, mut check: F) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !check() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn wait_for_value(node: &SharedState<SimulatedIo, KvState>, key: u64, value: u64) {
        let mut handle = node.state_handle();
        wait_for(&format!("node {} to see {key}={value}", node.my_address()), || {
            handle.read_with(|state| state.state().values.get(&key) == Some(&value))
        })
        .await;
    }

    async fn wait_for_state(node: &SharedState<SimulatedIo, KvState>, expected: &BTreeMap<u64, u64>) {
        let mut handle = node.state_handle();
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let actual = handle.read_with(|state| state.state().clone());
            if actual.seq == expected.len() as u64 && actual.values == *expected {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for node {} to settle on {expected:?}, actual seq {} values {:?}",
                node.my_address(),
                actual.seq,
                actual.values,
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn wait_for_cluster_state(nodes: &[&SharedState<SimulatedIo, KvState>], expected: &BTreeMap<u64, u64>) {
        for node in nodes {
            wait_for_state(node, expected).await;
        }
    }

    async fn wait_for_common_leader(nodes: &[&SharedState<SimulatedIo, KvState>]) -> u64 {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let mut observed_leader = None;
            let mut leader_is_leading = false;
            let mut unsettled = Vec::new();

            for node in nodes {
                let state = node.leader_state().await;
                let leader = match state.mode {
                    LeaderMode::Leading => {
                        leader_is_leading = true;
                        node.my_address()
                    }
                    LeaderMode::Following { leader } => leader,
                    _ => {
                        unsettled.push((node.my_address(), state));
                        continue;
                    }
                };

                if observed_leader.is_some_and(|observed| observed != leader) {
                    unsettled.push((node.my_address(), state));
                }
                observed_leader.get_or_insert(leader);
            }

            if let Some(leader) = observed_leader {
                if unsettled.is_empty() && leader_is_leading {
                    return leader;
                }
            }

            assert!(
                Instant::now() < deadline,
                "nodes never settled on a common leader, unsettled states {unsettled:?}",
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn wait_for_leader(nodes: &[&SharedState<SimulatedIo, KvState>], leader: u64) {
        for node in nodes {
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                let state = node.leader_state().await;
                let settled = match &state.mode {
                    LeaderMode::Leading => node.my_address() == leader,
                    LeaderMode::Following { leader: followed } => *followed == leader,
                    _ => false,
                };
                if settled {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "node {} never settled on leader {leader}, last state {state:?}",
                    node.my_address(),
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }

    #[tokio::test]
    async fn cluster_replicates_actions_from_any_node() {
        let net = SimulatedNet::new();
        let node1 = start_node(&net, 1, true, &[2, 3]).await;
        let node2 = start_node(&net, 2, true, &[1, 3]).await;
        let node3 = start_node(&net, 3, false, &[1]).await;

        wait_for_leader(&[&node1, &node2, &node3], 1).await;

        /* leader applies its own action with authority */
        node1.submit_action((10, 100)).await.unwrap();
        wait_for_value(&node1, 10, 100).await;
        wait_for_value(&node2, 10, 100).await;
        wait_for_value(&node3, 10, 100).await;

        /* followers forward actions to the leader */
        node2.submit_action((20, 200)).await.unwrap();
        node3.submit_action((30, 300)).await.unwrap();
        for node in [&node1, &node2, &node3] {
            wait_for_value(node, 20, 200).await;
            wait_for_value(node, 30, 300).await;
        }
    }

    #[tokio::test]
    async fn gateway_is_rejected_for_voters_and_for_self() {
        let net = SimulatedNet::new();

        let result = SharedState::start(SharedStateConfig {
            io: net.start_io(1).await,
            my_address: 1,
            can_lead: true,
            accessible: true,
            voter_gateway: Some(100),
            initial_peers: Vec::new(),
            initial_state: KvState::default(),
            settings: fast_settings(),
        });
        assert!(matches!(result, Err(ConfigError::VoterWithGateway)));

        let result = SharedState::start(SharedStateConfig {
            io: net.start_io(2).await,
            my_address: 2,
            can_lead: false,
            accessible: true,
            voter_gateway: Some(2),
            initial_peers: Vec::new(),
            initial_state: KvState::default(),
            settings: fast_settings(),
        });
        assert!(matches!(result, Err(ConfigError::GatewayIsSelf)));
    }

    #[tokio::test]
    async fn voters_must_be_accessible() {
        let net = SimulatedNet::new();
        let result = SharedState::start(SharedStateConfig {
            io: net.start_io(1).await,
            my_address: 1,
            can_lead: true,
            accessible: false,
            voter_gateway: None,
            initial_peers: Vec::new(),
            initial_state: KvState::default(),
            settings: fast_settings(),
        });
        assert!(matches!(result, Err(ConfigError::VoterNotAccessible)));
    }

    #[tokio::test]
    async fn inaccessible_observer_syncs_without_being_learned() {
        let net = SimulatedNet::new();
        let voter1 = start_node(&net, 1, true, &[2, 3]).await;
        let voter2 = start_node(&net, 2, true, &[1, 3]).await;
        let voter3 = start_node(&net, 3, true, &[1, 2]).await;
        let observer = start_node(&net, 4, false, &[1, 2, 3]).await;
        /* seeded with one voter only: nobody dials it, so the rest of the
         * cluster and the election state must be pulled */
        let hidden = start_inaccessible_node(&net, 5, None, &[2]).await;

        wait_for_leader(&[&voter1, &voter2, &voter3, &observer, &hidden], 1).await;
        wait_for("inaccessible node to learn the cluster", || {
            hidden
                .node()
                .peers
                .try_lock()
                .map(|peers| [1, 2, 3, 4].iter().all(|addr| peers.contains_key(addr)))
                .unwrap_or(false)
        })
        .await;

        voter1.submit_action((1, 1)).await.unwrap();
        wait_for_value(&hidden, 1, 1).await;

        hidden.submit_action((2, 2)).await.unwrap();
        for node in [&voter1, &voter2, &voter3, &observer, &hidden] {
            wait_for_value(node, 2, 2).await;
        }

        assert_never_learned(&[&voter1, &voter2, &voter3, &observer], &net, 5).await;
    }

    #[tokio::test]
    async fn inaccessible_node_is_never_a_relay() {
        let net = SimulatedNet::new();
        let voter1 = start_node(&net, 1, true, &[2, 3]).await;
        let voter2 = start_node(&net, 2, true, &[1, 3]).await;
        let voter3 = start_node(&net, 3, true, &[1, 2]).await;
        /* misconfigured to know the inaccessible node, so it dials it and
         * gossips it on; the inaccessible node must still refuse to feed
         * anyone */
        let observer = start_node(&net, 4, false, &[1, 2, 3, 5]).await;
        let hidden = start_inaccessible_node(&net, 5, None, &[1, 2, 3]).await;

        wait_for_leader(&[&voter1, &voter2, &voter3, &observer, &hidden], 1).await;
        voter1.submit_action((1, 1)).await.unwrap();
        wait_for_value(&observer, 1, 1).await;
        wait_for_value(&hidden, 1, 1).await;

        /* the observer loses every voter; the inaccessible node is the only
         * live source it can still reach */
        for voter in [1, 2, 3] {
            net.set_edge_blocked(voter, 4, true).await;
        }
        voter1.submit_action((2, 2)).await.unwrap();
        wait_for_value(&hidden, 2, 2).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(
            observer
                .state_handle()
                .read_with(|state| !state.state().values.contains_key(&2)),
            "observer was fed by the inaccessible node"
        );
        assert!(
            !matches!(*observer.node().sync_status.borrow(), SyncStatus::Relayed { relay: 5, .. }),
            "observer relays through the inaccessible node"
        );

        for voter in [1, 2, 3] {
            net.set_edge_blocked(voter, 4, false).await;
        }
        wait_for_value(&observer, 2, 2).await;
    }

    #[tokio::test]
    async fn inaccessible_observer_behind_gateway_is_never_learned() {
        let net = SimulatedNet::new();
        let [voter1, voter2, voter3] = start_voters_behind_gateway(&net).await;
        block_dials_to_observers(&net, &[4, 5]).await;
        let observer = start_observer_via_gateway(&net, 4, GATEWAY, &[]).await;
        let hidden = start_inaccessible_node(&net, 5, Some(GATEWAY), &[]).await;

        wait_for_leader(&[&observer, &hidden], GATEWAY).await;
        voter1.submit_action((1, 1)).await.unwrap();
        wait_for_value(&hidden, 1, 1).await;

        hidden.submit_action((2, 2)).await.unwrap();
        for node in [&voter1, &voter2, &voter3, &observer, &hidden] {
            wait_for_value(node, 2, 2).await;
        }

        /* the hidden node still learns the accessible observer through the
         * gateway, but nothing learns it back */
        wait_for("inaccessible node to learn observer 4", || {
            hidden
                .node()
                .peers
                .try_lock()
                .map(|peers| peers.contains_key(&4))
                .unwrap_or(false)
        })
        .await;
        assert_never_learned(&[&voter1, &voter2, &voter3, &observer], &net, 5).await;
    }

    #[tokio::test]
    async fn gateway_is_never_a_peer() {
        let net = SimulatedNet::new();
        let node = SharedState::start(SharedStateConfig {
            io: net.start_io(1).await,
            my_address: 1,
            can_lead: false,
            accessible: true,
            voter_gateway: Some(100),
            initial_peers: vec![100, 2],
            initial_state: KvState::default(),
            settings: fast_settings(),
        })
        .unwrap();

        let peers = node.node().peers.lock().await;
        assert!(!peers.contains_key(&100), "gateway seeded as a peer");
        assert!(peers.contains_key(&2));
    }

    #[tokio::test]
    async fn start_recoverable_preserves_initial_recovery_details() {
        let net = SimulatedNet::new();
        let io = net.start_io(1).await;

        let mut initial_state = RecoverableState::new(101, KvState::default());
        initial_state.update(&RecoverableStateAction::StateAction { action: (1, 10) });
        initial_state.update(&RecoverableStateAction::BumpGeneration { new_id: 202 });
        initial_state.update(&RecoverableStateAction::StateAction { action: (2, 20) });
        let expected_details = initial_state.details().clone();

        let node = SharedState::start_recoverable(SharedStateRecoverableConfig {
            io,
            my_address: 1,
            can_lead: true,
            accessible: true,
            voter_gateway: None,
            initial_peers: Vec::new(),
            initial_state,
            settings: fast_settings(),
        })
        .unwrap();

        let mut handle = node.state_handle();
        let actual_details = handle.recover_details();

        assert_eq!(actual_details, expected_details);
    }

    #[tokio::test]
    async fn follower_relays_through_peer_when_leader_is_unreachable() {
        let net = SimulatedNet::new();
        let node1 = start_node(&net, 1, true, &[2, 3]).await;
        let node2 = start_node(&net, 2, true, &[1, 3]).await;
        let node3 = start_node(&net, 3, false, &[1, 2]).await;

        wait_for_leader(&[&node1, &node2, &node3], 1).await;

        node1.submit_action((1, 1)).await.unwrap();
        wait_for_value(&node3, 1, 1).await;

        /* sever the direct path between the observer and the leader; node 3
         * must sync and forward actions through node 2 */
        net.set_edge_blocked(1, 3, true).await;

        node1.submit_action((2, 2)).await.unwrap();
        wait_for_value(&node3, 2, 2).await;

        node3.submit_action((3, 3)).await.unwrap();
        wait_for_value(&node1, 3, 3).await;
        wait_for_value(&node2, 3, 3).await;
        wait_for_value(&node3, 3, 3).await;
    }

    #[tokio::test]
    async fn follower_recovers_when_leader_link_goes_silent() {
        let net = SimulatedNet::new();
        let node1 = start_node(&net, 1, true, &[2, 3]).await;
        let node2 = start_node(&net, 2, true, &[1, 3]).await;
        let node3 = start_node(&net, 3, false, &[1, 2]).await;

        wait_for_leader(&[&node1, &node2, &node3], 1).await;
        node1.submit_action((1, 1)).await.unwrap();
        wait_for_value(&node3, 1, 1).await;

        /* silently stall the observer's link to the leader, like a half-open
         * TCP connection: connections stay up but carry no bytes. The
         * subscription must time out instead of idling forever, and sync must
         * continue through node 2 */
        net.set_edge_blackholed(1, 3, true).await;

        node1.submit_action((2, 2)).await.unwrap();
        wait_for_value(&node3, 2, 2).await;

        /* the observer's actions must still reach the leader via the relay */
        node3.submit_action((3, 3)).await.unwrap();
        wait_for_value(&node1, 3, 3).await;
        wait_for_value(&node2, 3, 3).await;
    }

    #[tokio::test]
    async fn observers_resume_after_losing_every_voter() {
        let net = SimulatedNet::new();
        let node1 = start_node(&net, 1, true, &[2, 3, 4, 5]).await;
        let node2 = start_node(&net, 2, true, &[1, 3, 4, 5]).await;
        let node3 = start_node(&net, 3, true, &[1, 2, 4, 5]).await;
        let node4 = start_node(&net, 4, false, &[1, 2, 3, 5]).await;
        let node5 = start_node(&net, 5, false, &[1, 2, 3, 4]).await;

        wait_for_leader(&[&node1, &node2, &node3, &node4, &node5], 1).await;
        node1.submit_action((1, 1)).await.unwrap();
        wait_for_value(&node4, 1, 1).await;
        wait_for_value(&node5, 1, 1).await;

        /* every voter loses the observers, like a datacenter link outage; the
         * observers can still reach each other and must not lock onto one
         * another as relays */
        for voter in [1, 2, 3] {
            for observer in [4, 5] {
                net.set_edge_blocked(voter, observer, true).await;
            }
        }

        node1.submit_action((2, 2)).await.unwrap();
        wait_for_value(&node3, 2, 2).await;
        tokio::time::sleep(Duration::from_secs(3)).await;

        for voter in [1, 2, 3] {
            for observer in [4, 5] {
                net.set_edge_blocked(voter, observer, false).await;
            }
        }

        wait_for_value(&node4, 2, 2).await;
        wait_for_value(&node5, 2, 2).await;

        node1.submit_action((3, 3)).await.unwrap();
        wait_for_value(&node4, 3, 3).await;
        wait_for_value(&node5, 3, 3).await;
    }

    #[tokio::test]
    async fn relayed_observer_moves_when_its_relay_loses_the_leader() {
        let net = SimulatedNet::new();
        let node1 = start_node(&net, 1, true, &[2, 3, 4]).await;
        let node2 = start_node(&net, 2, true, &[1, 3, 4]).await;
        let node3 = start_node(&net, 3, true, &[1, 2, 4]).await;
        let node4 = start_node(&net, 4, false, &[1, 2, 3]).await;

        wait_for_leader(&[&node1, &node2, &node3, &node4], 1).await;
        node1.submit_action((1, 1)).await.unwrap();
        wait_for_value(&node4, 1, 1).await;

        /* the observer can only reach the leader through voters 2 and 3 */
        net.set_edge_blocked(1, 4, true).await;
        node1.submit_action((2, 2)).await.unwrap();
        wait_for_value(&node4, 2, 2).await;

        let relay = match *node4.node().sync_status.borrow() {
            SyncStatus::Relayed { relay, leader: 1 } => relay,
            status => panic!("observer should be relayed from a voter, got {status:?}"),
        };
        let other_voter = if relay == 2 { 3 } else { 2 };

        /* the relay loses its direct link to the leader; it is still vouched
         * for by the rest of the cluster so it keeps following, but it must
         * stop serving the observer, which then moves to the other voter */
        net.set_edge_blocked(1, relay, true).await;
        node1.submit_action((3, 3)).await.unwrap();
        wait_for_value(&node4, 3, 3).await;
        wait_for(&format!("observer to relay through voter {other_voter}"), || {
            matches!(
                *node4.node().sync_status.borrow(),
                SyncStatus::Relayed { relay, leader: 1 } if relay == other_voter
            )
        })
        .await;

        /* healing the direct link lets the observer subscribe directly again
         * once the relayed feed is disturbed; a further action still arrives */
        net.set_edge_blocked(1, 4, false).await;
        node1.submit_action((4, 4)).await.unwrap();
        wait_for_value(&node4, 4, 4).await;
    }

    #[tokio::test]
    async fn observers_behind_gateway_sync_and_forward_actions() {
        let net = SimulatedNet::new();
        let [voter1, voter2, voter3] = start_voters_behind_gateway(&net).await;
        block_dials_to_observers(&net, &[4, 5]).await;
        let observer4 = start_observer_via_gateway(&net, 4, GATEWAY, &[]).await;
        let observer5 = start_observer_via_gateway(&net, 5, GATEWAY, &[]).await;

        /* observers follow the gateway address, never a voter */
        wait_for_leader(&[&observer4, &observer5], GATEWAY).await;

        voter1.submit_action((1, 1)).await.unwrap();
        wait_for_value(&observer4, 1, 1).await;
        wait_for_value(&observer5, 1, 1).await;
        assert_eq!(*observer4.node().sync_status.borrow(), SyncStatus::Gateway { gateway: GATEWAY });

        /* actions forwarded through whichever voter answers still reach
         * the leader and replicate everywhere */
        observer4.submit_action((2, 2)).await.unwrap();
        for node in [&voter1, &voter2, &voter3, &observer4, &observer5] {
            wait_for_value(node, 2, 2).await;
        }

        /* the gateway is not a node: no voter may have learned it as a peer */
        for voter in [&voter1, &voter2, &voter3] {
            let peers = voter.node().peers.lock().await;
            assert!(!peers.contains_key(&GATEWAY), "voter {} learned the gateway as a peer", voter.my_address());
            assert_eq!(peers.get(&4).and_then(|peer| peer.can_lead), Some(false));
        }

        /* observers only ever dial the gateway, and learn about each other
         * through it */
        for voter in [1, 2, 3] {
            assert_eq!(net.dials(4, voter).await, 0, "observer dialed voter {voter} directly");
        }
        assert!(0 < net.dials(4, GATEWAY).await);
        wait_for("observer 4 to learn observer 5 through the gateway", || {
            observer4
                .node()
                .peers
                .try_lock()
                .map(|peers| peers.get(&5).and_then(|peer| peer.can_lead) == Some(false))
                .unwrap_or(false)
        })
        .await;
    }

    #[tokio::test]
    async fn observer_behind_gateway_survives_leader_failure() {
        let net = SimulatedNet::new();
        let [voter1, voter2, voter3] = start_voters_behind_gateway(&net).await;
        block_dials_to_observers(&net, &[4]).await;
        let observer = start_observer_via_gateway(&net, 4, GATEWAY, &[]).await;

        wait_for_leader(&[&observer], GATEWAY).await;
        voter1.submit_action((1, 1)).await.unwrap();
        wait_for_value(&observer, 1, 1).await;

        net.set_node_blocked(1, true).await;
        net.stop_node(1).await;
        drop(voter1);
        wait_for_leader(&[&voter2, &voter3], 2).await;

        voter2.submit_action((2, 2)).await.unwrap();
        wait_for_value(&observer, 2, 2).await;

        observer.submit_action((3, 3)).await.unwrap();
        wait_for_value(&voter2, 3, 3).await;
        wait_for_value(&voter3, 3, 3).await;
        wait_for_value(&observer, 3, 3).await;
    }

    /// The gateway's first pick is a voter cut off from the others, stuck
    /// electing and refusing subscriptions. The observer must move on to
    /// a live voter instead of pinning to that one.
    #[tokio::test]
    async fn observer_moves_past_an_unsynced_voter_behind_the_gateway() {
        let net = SimulatedNet::new();
        net.set_edge_blocked(3, 1, true).await;
        net.set_edge_blocked(3, 2, true).await;
        let voter1 = start_node(&net, 1, true, &[2, 3]).await;
        let voter2 = start_node(&net, 2, true, &[1, 3]).await;
        let _voter3 = start_node(&net, 3, true, &[1, 2]).await;
        net.add_gateway(GATEWAY, vec![3, 1, 2]).await;
        wait_for_leader(&[&voter1, &voter2], 1).await;
        block_dials_to_observers(&net, &[4]).await;

        let observer = start_observer_via_gateway(&net, 4, GATEWAY, &[]).await;
        wait_for_leader(&[&observer], GATEWAY).await;
        voter1.submit_action((1, 1)).await.unwrap();
        wait_for_value(&observer, 1, 1).await;

        assert!(0 < net.gateway_connections_opened(GATEWAY, 3).await, "test never exercised the stuck voter");
        assert_eq!(*observer.node().sync_status.borrow(), SyncStatus::Gateway { gateway: GATEWAY });
    }

    #[tokio::test]
    async fn observer_relays_through_another_observer_when_the_gateway_is_lost() {
        let net = SimulatedNet::new();
        let [voter1, _voter2, _voter3] = start_voters_behind_gateway(&net).await;
        block_dials_to_observers(&net, &[4, 5]).await;
        let observer4 = start_observer_via_gateway(&net, 4, GATEWAY, &[]).await;
        let observer5 = start_observer_via_gateway(&net, 5, GATEWAY, &[4]).await;

        wait_for_leader(&[&observer4, &observer5], GATEWAY).await;
        voter1.submit_action((1, 1)).await.unwrap();
        wait_for_value(&observer4, 1, 1).await;
        wait_for_value(&observer5, 1, 1).await;

        /* observer 5 loses the gateway; it keeps following it and must be
         * fed by observer 4, which is a live source through the gateway */
        net.set_edge_blocked(5, GATEWAY, true).await;
        voter1.submit_action((2, 2)).await.unwrap();
        wait_for_value(&observer5, 2, 2).await;
        wait_for("observer 5 to relay through observer 4", || {
            matches!(
                *observer5.node().sync_status.borrow(),
                SyncStatus::Relayed { relay: 4, leader: GATEWAY }
            )
        })
        .await;

        observer5.submit_action((3, 3)).await.unwrap();
        wait_for_value(&voter1, 3, 3).await;

        /* the gateway comes back; a further action still arrives */
        net.set_edge_blocked(5, GATEWAY, false).await;
        voter1.submit_action((4, 4)).await.unwrap();
        wait_for_value(&observer5, 4, 4).await;
    }

    #[tokio::test]
    async fn old_leader_rejoins_as_follower_and_its_actions_apply() {
        let net = SimulatedNet::new();
        let node1 = start_node(&net, 1, true, &[2, 3]).await;
        let node2 = start_node(&net, 2, true, &[1, 3]).await;
        let node3 = start_node(&net, 3, true, &[1, 2]).await;

        wait_for_leader(&[&node1, &node2, &node3], 1).await;
        node1.submit_action((1, 1)).await.unwrap();
        wait_for_value(&node3, 1, 1).await;

        /* partition the leader away; the others elect node 2 */
        net.set_node_blocked(1, true).await;
        wait_for_leader(&[&node2, &node3], 2).await;

        node2.submit_action((2, 2)).await.unwrap();
        wait_for_value(&node3, 2, 2).await;

        /* heal the partition; node 1 must concede and follow node 2. When
         * the partition outlasts a discovery round, dials across it fail and
         * discovery waits 10s before dialing those peers again */
        net.set_node_blocked(1, false).await;
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let state = node1.leader_state().await;
            if matches!(state.mode, LeaderMode::Following { leader: 2 }) {
                break;
            }
            assert!(Instant::now() < deadline, "node 1 never conceded to node 2, last state {state:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        wait_for_value(&node1, 2, 2).await;

        /* the moved follower's actions must reach the new leader */
        node1.submit_action((3, 3)).await.unwrap();
        wait_for_value(&node1, 3, 3).await;
        wait_for_value(&node2, 3, 3).await;
        wait_for_value(&node3, 3, 3).await;
    }

    #[tokio::test]
    async fn observer_actions_apply_after_leader_change() {
        let net = SimulatedNet::new();
        let node1 = start_node(&net, 1, true, &[2, 3, 4]).await;
        let node2 = start_node(&net, 2, true, &[1, 3, 4]).await;
        let node3 = start_node(&net, 3, true, &[1, 2, 4]).await;
        let node4 = start_node(&net, 4, false, &[1, 2, 3]).await;

        wait_for_leader(&[&node1, &node2, &node3, &node4], 1).await;

        node4.submit_action((1, 1)).await.unwrap();
        wait_for_value(&node1, 1, 1).await;
        wait_for_value(&node4, 1, 1).await;

        /* leader dies; observer must move to the new leader and its actions
         * must keep applying */
        net.set_node_blocked(1, true).await;
        net.stop_node(1).await;
        drop(node1);

        wait_for_leader(&[&node2, &node3, &node4], 2).await;

        node4.submit_action((2, 2)).await.unwrap();
        wait_for_value(&node2, 2, 2).await;
        wait_for_value(&node3, 2, 2).await;
        wait_for_value(&node4, 2, 2).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn action_flood_during_failover_does_not_wedge_sync() {
        let net = SimulatedNet::new();
        let node1 = Arc::new(start_node(&net, 1, true, &[2, 3]).await);
        let node2 = Arc::new(start_node(&net, 2, true, &[1, 3]).await);
        let node3 = Arc::new(start_node(&net, 3, true, &[1, 2]).await);

        let old_leader = wait_for_common_leader(&[&node1, &node2, &node3]).await;
        let (survivor_a, survivor_b) = match old_leader {
            1 => (node2.clone(), node3.clone()),
            2 => (node1.clone(), node3.clone()),
            3 => (node1.clone(), node2.clone()),
            _ => unreachable!("test only starts nodes 1, 2, and 3"),
        };

        /* keep a continuous stream of actions flowing from both survivors
         * while the leader dies; the sync tasks must still notice the leader
         * change instead of forwarding in circles forever */
        let flood = {
            let survivor_a = survivor_a.clone();
            let survivor_b = survivor_b.clone();
            tokio::spawn(async move {
                let mut i = 0u64;
                loop {
                    let _ = survivor_a.submit_action((1000 + i, i)).await;
                    let _ = survivor_b.submit_action((2000 + i, i)).await;
                    i += 1;
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
        };

        net.set_node_blocked(old_leader, true).await;
        net.stop_node(old_leader).await;
        flood.abort();

        /* the survivors have equal state, so the connectivity tiebreak
         * decides between them; either may win */
        let new_leader = wait_for_common_leader(&[&survivor_a, &survivor_b]).await;
        assert_ne!(new_leader, old_leader);
        let moved_follower = if survivor_a.my_address() == new_leader {
            &survivor_b
        } else {
            &survivor_a
        };

        /* after the failover flood, a fresh action from the moved follower
         * must not be wedged behind stale routing state */
        moved_follower.submit_action((1, 1)).await.unwrap();
        wait_for_value(&survivor_a, 1, 1).await;
        wait_for_value(&survivor_b, 1, 1).await;
    }

    #[tokio::test]
    async fn cluster_recovers_after_leader_failure() {
        let net = SimulatedNet::new();
        let node1 = start_node(&net, 1, true, &[2, 3]).await;
        let node2 = start_node(&net, 2, true, &[1, 3]).await;
        let node3 = start_node(&net, 3, true, &[1, 2]).await;

        wait_for_leader(&[&node1, &node2, &node3], 1).await;

        node1.submit_action((1, 1)).await.unwrap();
        wait_for_value(&node2, 1, 1).await;
        wait_for_value(&node3, 1, 1).await;

        /* leader goes down: the survivors elect node 2 and keep accepting
         * actions */
        net.set_node_blocked(1, true).await;
        net.stop_node(1).await;
        drop(node1);

        wait_for_leader(&[&node2, &node3], 2).await;

        node3.submit_action((2, 2)).await.unwrap();
        wait_for_value(&node2, 2, 2).await;
        wait_for_value(&node3, 2, 2).await;
    }

    #[tokio::test]
    async fn five_node_cluster_replicates_from_all_nodes_after_leader_failure() {
        let net = SimulatedNet::new();
        let node1 = start_node(&net, 1, true, &[2, 3, 4, 5]).await;
        let node2 = start_node(&net, 2, true, &[1, 3, 4, 5]).await;
        let node3 = start_node(&net, 3, true, &[1, 2, 4, 5]).await;
        let node4 = start_node(&net, 4, false, &[1, 2, 3, 5]).await;
        let node5 = start_node(&net, 5, false, &[1, 2, 3, 4]).await;

        let all_nodes = [&node1, &node2, &node3, &node4, &node5];
        let first_leader = wait_for_common_leader(&all_nodes).await;
        assert_eq!(first_leader, 1);

        let mut expected = BTreeMap::new();
        for node in all_nodes {
            let key = 100 + node.my_address();
            let value = key * 10;
            node.submit_action((key, value)).await.unwrap();
            expected.insert(key, value);
        }
        wait_for_cluster_state(&[&node1, &node2, &node3, &node4, &node5], &expected).await;

        net.set_node_blocked(first_leader, true).await;
        net.stop_node(first_leader).await;
        drop(node1);

        let remaining_nodes = [&node2, &node3, &node4, &node5];
        let second_leader = wait_for_common_leader(&remaining_nodes).await;
        assert_ne!(second_leader, first_leader);
        assert_eq!(second_leader, 2);

        for node in remaining_nodes {
            let key = 200 + node.my_address();
            let value = key * 10;
            node.submit_action((key, value)).await.unwrap();
            expected.insert(key, value);
        }
        wait_for_cluster_state(&[&node2, &node3, &node4, &node5], &expected).await;
    }
}
