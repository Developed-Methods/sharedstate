use std::{
    collections::{hash_map, HashMap},
    fmt::Debug,
    sync::{Arc, Mutex as StdMutex},
    time::Duration,
};

use message_encoding::MessageEncoding;
use tokio::{
    sync::{
        mpsc::{error::TrySendError, Receiver, Sender},
        oneshot, Mutex,
    },
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use crate::{
    cluster::{
        failure_log::{FailureEpisode, FailureLog},
        node_state::NodeState,
    },
    protocol::messages::{LeaderInfo, LeaderState, SharePeerDetails, SyncRequest, SyncResponse, PROTOCOL_VERSION},
    state::deterministic_state::DeterministicState,
    transport::{
        channels::NetIoSettings,
        traits::{SyncIO, SyncIOAddress},
    },
};

const RPC_QUEUE_CAPACITY: usize = 512;
const CONNECT_RETRY_LIMIT: u64 = 3;
const CONNECT_RETRY_DELAY: Duration = Duration::from_millis(100);
/// After a connection gives up dialing, RPC requests to that peer fail at
/// once for this long instead of starting another round of dials. Forwarded
/// actions are exempt; see `try_enqueue_forwarded_action`.
const CONNECT_FAIL_HOLD_DELAY: Duration = Duration::from_secs(5);
/// Most peers whose link counters are kept. Past this, counters of peers
/// with no connection and no ongoing failure are forgotten.
const MAX_TRACKED_LINKS: usize = 1024;

type ConnectionMap<I, D> = HashMap<<I as SyncIO>::Address, Connection<<I as SyncIO>::Address, D>>;
type LinkMap<A> = HashMap<A, SharedPeerLink<A>>;

pub struct PeerConnections<I: SyncIO, D: DeterministicState> {
    io: Arc<I>,
    conn_settings: NetIoSettings,
    state: Arc<NodeState<I::Address, D>>,
    connections: Mutex<ConnectionMap<I, D>>,
    /// Outlives each connection, so a failure that spans reconnects is one
    /// episode with one count.
    links: StdMutex<LinkMap<I::Address>>,
}

struct Connection<A: SyncIOAddress, D: DeterministicState> {
    tx: Sender<RpcMessage<A, D>>,
    cancel: CancellationToken,
}

/// Failure counters for the link to one peer since the node started.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PeerLinkStats {
    /// Dials and handshakes that failed or timed out.
    pub connect_failures: u64,
    /// Forwarded actions dropped without being queued because the
    /// connection queue was full.
    pub forwarded_actions_dropped: u64,
    /// Forwarded actions queued but not accepted by the peer: the connection
    /// failed before the answer, or the peer rejected them.
    pub forwarded_actions_failed: u64,
}

type SharedPeerLink<A> = Arc<StdMutex<PeerLink<A>>>;

struct PeerLink<A: SyncIOAddress> {
    peer: A,
    stats: PeerLinkStats,
    connect: FailureEpisode,
    forwarding: FailureEpisode,
    /// Set when a connection gave up dialing; until then new RPC requests
    /// fail with `FailedToConnectToPeer` instead of dialing again.
    hold_until: Option<Instant>,
}

/// Why a forwarded action did not reach the peer.
#[derive(Debug)]
#[allow(dead_code, reason = "the fields are read through Debug in the log line")]
enum ForwardFailure {
    /// Not queued; see `PeerLinkStats::forwarded_actions_dropped`.
    Dropped(PeerRpcError),
    /// Queued, then the connection failed before the peer answered.
    Undelivered(PeerRpcError),
    /// The peer answered with this response instead of `Ok`.
    Rejected(&'static str),
}

fn lock_link<A: SyncIOAddress>(link: &SharedPeerLink<A>) -> std::sync::MutexGuard<'_, PeerLink<A>> {
    link.lock().expect("peer link lock poisoned")
}

impl<A: SyncIOAddress> PeerLink<A> {
    fn new(peer: A) -> Self {
        Self {
            peer,
            stats: PeerLinkStats::default(),
            connect: FailureEpisode::default(),
            forwarding: FailureEpisode::default(),
            hold_until: None,
        }
    }

    fn holding(&self, now: Instant) -> bool {
        self.hold_until.is_some_and(|until| now < until)
    }

    /// The hold is not checked: it only lasts while the connect episode is
    /// open.
    fn is_idle(&self) -> bool {
        !self.connect.is_failing() && !self.forwarding.is_failing()
    }

    fn connect_failed(&mut self, error: &dyn Debug, now: Instant) {
        let peer = self.peer;
        self.stats.connect_failures += 1;
        match self.connect.fail(now) {
            FailureLog::Started => {
                tracing::error!(?peer, ?error, repeat_failures = 0, "failed to connect to peer");
            }
            FailureLog::StillFailing { failures, failing_for } => {
                tracing::error!(
                    ?peer,
                    ?error,
                    repeat_failures = failures - 1,
                    failing_secs = failing_for.as_secs(),
                    "failed to connect to peer"
                );
            }
            FailureLog::Quiet { failures } => {
                tracing::debug!(?peer, ?error, repeat_failures = failures - 1, "failed to connect to peer");
            }
        }
    }

    fn connected(&mut self, now: Instant) {
        self.hold_until = None;
        let Some(recovered) = self.connect.succeed(now) else {
            return;
        };
        tracing::info!(
            peer = ?self.peer,
            repeat_failures = recovered.failures,
            failing_ms = recovered.failing_for.as_millis() as u64,
            "connected to peer after failures"
        );
    }

    fn forward_failed(&mut self, error: ForwardFailure, now: Instant) {
        let target = self.peer;
        match &error {
            ForwardFailure::Dropped(_) => self.stats.forwarded_actions_dropped += 1,
            ForwardFailure::Undelivered(_) | ForwardFailure::Rejected(_) => self.stats.forwarded_actions_failed += 1,
        }
        match self.forwarding.fail(now) {
            FailureLog::Started => {
                tracing::warn!(?target, ?error, "failed to forward action to sync target");
            }
            FailureLog::StillFailing { failures, failing_for } => {
                tracing::warn!(
                    ?target,
                    ?error,
                    failures,
                    failing_secs = failing_for.as_secs(),
                    "failed to forward action to sync target"
                );
            }
            FailureLog::Quiet { .. } => {}
        }
    }

    fn forward_delivered(&mut self, now: Instant) {
        let Some(recovered) = self.forwarding.succeed(now) else {
            return;
        };
        tracing::info!(
            target = ?self.peer,
            failures = recovered.failures,
            failing_ms = recovered.failing_for.as_millis() as u64,
            "forwarded actions reach sync target again"
        );
    }
}

struct RpcMessage<A: SyncIOAddress, D: DeterministicState> {
    request: SyncRequest<A, D>,
    response: RpcResponseHandler<A, D>,
}

enum RpcResponseHandler<A: SyncIOAddress, D: DeterministicState> {
    Sender(oneshot::Sender<Result<SyncResponse<A, D>, PeerRpcError>>),
    /// Nobody waits for the answer; it only feeds the link's counters and
    /// its one log line per failure episode.
    ForwardedAction(SharedPeerLink<A>),
}

impl<A: SyncIOAddress, D: DeterministicState> RpcResponseHandler<A, D> {
    fn handle(self, response: Result<SyncResponse<A, D>, PeerRpcError>) {
        match self {
            Self::Sender(tx) => {
                let _ = tx.send(response);
            }
            Self::ForwardedAction(link) => {
                let now = Instant::now();
                let mut link = lock_link(&link);
                match response {
                    Ok(SyncResponse::Ok) => link.forward_delivered(now),
                    Ok(response) => link.forward_failed(ForwardFailure::Rejected(response.name()), now),
                    Err(error) => link.forward_failed(ForwardFailure::Undelivered(error), now),
                }
            }
        }
    }
}

impl<I, D> PeerConnections<I, D>
where
    I: SyncIO,
    D: DeterministicState + MessageEncoding,
    D::Action: MessageEncoding,
    D::AuthorityAction: MessageEncoding,
{
    pub fn new(io: Arc<I>, conn_settings: NetIoSettings, state: Arc<NodeState<I::Address, D>>) -> Self {
        Self {
            io,
            conn_settings,
            state,
            connections: Mutex::new(HashMap::new()),
            links: StdMutex::new(HashMap::new()),
        }
    }

    /// Failure counters for each peer link, for export as metrics.
    pub fn link_stats(&self) -> Vec<(I::Address, PeerLinkStats)> {
        let links = self.links.lock().expect("peer links lock poisoned");
        links
            .iter()
            .map(|(peer, link)| (*peer, lock_link(link).stats))
            .collect()
    }

    fn link(&self, peer: I::Address) -> SharedPeerLink<I::Address> {
        let mut links = self.links.lock().expect("peer links lock poisoned");
        if let Some(link) = links.get(&peer) {
            return link.clone();
        }
        if MAX_TRACKED_LINKS <= links.len() {
            /* a link held only by this map has no connection */
            links.retain(|_, link| 1 < Arc::strong_count(link) || !lock_link(link).is_idle());
        }
        let link = Arc::new(StdMutex::new(PeerLink::new(peer)));
        links.insert(peer, link.clone());
        link
    }

    fn create_connection(&self, peer: I::Address, link: SharedPeerLink<I::Address>) -> Connection<I::Address, D> {
        Connection::create(peer, link, self.state.clone(), self.io.clone(), self.conn_settings.clone())
    }

    pub async fn send_rpc(
        &self,
        peer: I::Address,
        request: SyncRequest<I::Address, D>,
    ) -> Result<SyncResponse<I::Address, D>, PeerRpcError> {
        let rx = self.enqueue_rpc(peer, request).await?;
        await_rpc_response(rx).await
    }

    pub async fn enqueue_rpc(
        &self,
        peer: I::Address,
        request: SyncRequest<I::Address, D>,
    ) -> Result<oneshot::Receiver<Result<SyncResponse<I::Address, D>, PeerRpcError>>, PeerRpcError> {
        if matches!(&request, SyncRequest::SubscribeFresh | SyncRequest::SubscribeRecovery(_)) {
            return Err(PeerRpcError::RequestNotAllowedOverRpc);
        }

        let (tx, rx) = oneshot::channel();
        self.enqueue_message(
            peer,
            RpcMessage {
                request,
                response: RpcResponseHandler::Sender(tx),
            },
        )
        .await?;
        Ok(rx)
    }

    /// Queues a forwarded action without waiting for room. The caller is the
    /// state sync task, which also reads the action feed; if it waited on a
    /// target that accepts the connection but never answers, the queue would
    /// stay full for good and the feed would stop being read. A full queue
    /// drops the action instead. Forwarded actions are best effort anyway:
    /// each drop or failed delivery is counted in `link_stats`, and logged
    /// once when forwarding to the peer starts failing and once when it
    /// works again.
    pub async fn try_enqueue_forwarded_action(
        &self,
        peer: I::Address,
        source: I::Address,
        action: D::Action,
    ) -> Result<(), PeerRpcError> {
        let link = self.link(peer);
        let result = self.try_enqueue_message(peer, link.clone(), source, action).await;
        if let Err(error) = &result {
            lock_link(&link).forward_failed(ForwardFailure::Dropped(error.clone()), Instant::now());
        }
        result
    }

    async fn try_enqueue_message(
        &self,
        peer: I::Address,
        link: SharedPeerLink<I::Address>,
        source: I::Address,
        action: D::Action,
    ) -> Result<(), PeerRpcError> {
        let msg = RpcMessage {
            request: SyncRequest::Action { source, action },
            response: RpcResponseHandler::ForwardedAction(link.clone()),
        };

        let mut connections = self.connections.lock().await;
        if connections
            .get(&peer)
            .is_some_and(|conn| conn.tx.is_closed() || conn.cancel.is_cancelled())
        {
            /* the worker exits on its own once cancelled; waiting for it
             * here is what this path must avoid */
            if let Some(connection) = connections.remove(&peer) {
                connection.cancel.cancel();
            }
        }

        /* no connect-failure hold here: actions are forwarded only while a
         * subscription to the peer is streaming, so it was just reachable */
        let connection = connections
            .entry(peer)
            .or_insert_with(|| self.create_connection(peer, link));
        match connection.tx.try_send(msg) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => Err(PeerRpcError::QueueFull),
            Err(TrySendError::Closed(_)) => Err(PeerRpcError::FailedToSendRequest),
        }
    }

    async fn enqueue_message(&self, peer: I::Address, msg: RpcMessage<I::Address, D>) -> Result<(), PeerRpcError> {
        let link = self.link(peer);
        let mut pending = Some(msg);

        loop {
            let msg = pending.take().expect("rpc message missing while send is still pending");
            let mut connections = self.connections.lock().await;

            match connections.entry(peer) {
                hash_map::Entry::Occupied(entry) => {
                    if entry.get().cancel.is_cancelled() {
                        let connection = entry.remove();
                        drop(connections);
                        connection.kill().await;
                        pending = Some(msg);
                    } else {
                        match entry.get().tx.try_send(msg) {
                            Ok(()) => {
                                drop(connections);
                                return Ok(());
                            }
                            Err(TrySendError::Closed(msg)) => {
                                entry.remove();
                                pending = Some(msg);
                            }
                            Err(TrySendError::Full(msg)) => {
                                let sender = entry.get().tx.clone();
                                drop(connections);

                                match sender.send(msg).await {
                                    Ok(()) => return Ok(()),
                                    Err(error) => {
                                        pending = Some(error.0);
                                        let mut connections = self.connections.lock().await;
                                        if connections
                                            .get(&peer)
                                            .is_some_and(|conn| conn.tx.is_closed() || conn.cancel.is_cancelled())
                                        {
                                            connections.remove(&peer);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                hash_map::Entry::Vacant(entry) => {
                    if lock_link(&link).holding(Instant::now()) {
                        return Err(PeerRpcError::FailedToConnectToPeer);
                    }
                    entry.insert(self.create_connection(peer, link.clone()));
                    pending = Some(msg);
                }
            }
        }
    }

    pub async fn kill_connection(&self, peer: I::Address) {
        let connection = self.connections.lock().await.remove(&peer);
        if let Some(connection) = connection {
            connection.kill().await;
        }
    }

    pub async fn send_peers_info(
        &self,
        peer: I::Address,
        peers: Vec<SharePeerDetails<I::Address>>,
    ) -> Result<Vec<SharePeerDetails<I::Address>>, PeerRpcError> {
        let response = self.send_rpc(peer, SyncRequest::SharePeers(peers)).await?;
        match response {
            SyncResponse::Peers(peers) => Ok(peers),
            response => self.unexpected_response(peer, "Peers", response).await,
        }
    }

    pub async fn send_leader_info(&self, peer: I::Address, info: LeaderInfo<I::Address>) -> Result<(), PeerRpcError> {
        let response = self.send_rpc(peer, SyncRequest::LeaderInformation(info)).await?;
        match response {
            SyncResponse::Ok => Ok(()),
            response => self.unexpected_response(peer, "Ok", response).await,
        }
    }

    pub async fn query_leader(&self, peer: I::Address) -> Result<LeaderState<I::Address>, PeerRpcError> {
        let response = self.send_rpc(peer, SyncRequest::LeaderQuery).await?;
        match response {
            SyncResponse::LeaderState(state) => Ok(state),
            response => self.unexpected_response(peer, "LeaderState", response).await,
        }
    }

    pub async fn query_leader_info(&self, peer: I::Address) -> Result<LeaderInfo<I::Address>, PeerRpcError> {
        let response = self.send_rpc(peer, SyncRequest::LeaderInfoQuery).await?;
        match response {
            SyncResponse::LeaderInformation(info) => Ok(info),
            response => self.unexpected_response(peer, "LeaderInformation", response).await,
        }
    }

    async fn unexpected_response<T>(
        &self,
        peer: I::Address,
        expected: &'static str,
        response: SyncResponse<I::Address, D>,
    ) -> Result<T, PeerRpcError> {
        let actual = response.name();
        tracing::debug!(?peer, expected, actual, "peer returned unexpected rpc response");
        self.kill_connection(peer).await;
        Err(PeerRpcError::UnexpectedResponse { expected, actual })
    }
}

async fn await_rpc_response<A: SyncIOAddress, D: DeterministicState>(
    rx: oneshot::Receiver<Result<SyncResponse<A, D>, PeerRpcError>>,
) -> Result<SyncResponse<A, D>, PeerRpcError> {
    match rx.await {
        Ok(res) => res,
        Err(_) => Err(PeerRpcError::ResponseDropped),
    }
}

impl<A, D> Connection<A, D>
where
    A: SyncIOAddress,
    D: DeterministicState + MessageEncoding,
    D::Action: MessageEncoding,
    D::AuthorityAction: MessageEncoding,
{
    fn create<I>(
        remote_addr: A,
        link: SharedPeerLink<A>,
        state: Arc<NodeState<A, D>>,
        io: Arc<I>,
        settings: NetIoSettings,
    ) -> Self
    where
        I: SyncIO<Address = A>,
    {
        let (tx, rx) = tokio::sync::mpsc::channel(RPC_QUEUE_CAPACITY);
        let cancel = CancellationToken::new();

        tokio::spawn(
            ConnectionWorker {
                rx,
                cancel: cancel.clone(),
                remote_addr,
                link,
                state,
            }
            .run(io, settings),
        );

        Self { tx, cancel }
    }

    async fn kill(self) {
        self.cancel.cancel();
        self.tx.closed().await;
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerRpcError {
    RequestNotAllowedOverRpc,
    FailedToConnectToPeer,
    FailedToSendRequest,
    /// The connection already holds `RPC_QUEUE_CAPACITY` requests waiting
    /// to be sent or answered.
    QueueFull,
    FailedToReceiveResponse,
    HandshakeRejected,
    ResponseTimedOut,
    ResponseDropped,
    UnexpectedResponse {
        expected: &'static str,
        actual: &'static str,
    },
}

struct ConnectionWorker<A: SyncIOAddress, D: DeterministicState> {
    rx: Receiver<RpcMessage<A, D>>,
    cancel: CancellationToken,
    remote_addr: A,
    link: SharedPeerLink<A>,
    state: Arc<NodeState<A, D>>,
}

impl<A: SyncIOAddress, D: DeterministicState> ConnectionWorker<A, D>
where
    D: MessageEncoding,
    D::Action: MessageEncoding,
    D::AuthorityAction: MessageEncoding,
{
    async fn run<I: SyncIO<Address = A>>(mut self, io: Arc<I>, settings: NetIoSettings) {
        let mut repeat_failures = 0;
        let mut retry_wait = CONNECT_RETRY_DELAY;

        let connection = loop {
            /* connect gives no timing guarantee; bound it so a hanging
             * transport surfaces as a normal connect failure */
            let connect_result = match tokio::time::timeout(settings.message_timeout, io.connect(&self.remote_addr)).await
            {
                Ok(result) => result,
                Err(_) => Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "timed out connecting to peer",
                )),
            };

            match connect_result {
                Ok(connection) => break connection,
                Err(error) => {
                    lock_link(&self.link).connect_failed(&error, Instant::now());
                    repeat_failures += 1;

                    if repeat_failures > CONNECT_RETRY_LIMIT {
                        /* set the hold before the queue closes, so a caller
                         * that sees it closed does not dial again at once */
                        lock_link(&self.link).hold_until = Some(Instant::now() + CONNECT_FAIL_HOLD_DELAY);
                        self.state.mark_peer_failed_to_connect(self.remote_addr).await;
                        self.drain_with_error(PeerRpcError::FailedToConnectToPeer).await;
                        return;
                    }

                    tokio::time::sleep(retry_wait).await;
                    retry_wait += CONNECT_RETRY_DELAY;
                }
            }
        };

        let (_remote, write, mut read) = connection.client_channels::<D>(settings.clone());

        if let Err(error) = self.handshake(&write, &mut read, settings.message_timeout).await {
            lock_link(&self.link).connect_failed(&error, Instant::now());
            self.state.mark_peer_not_connected(self.remote_addr).await;
            self.drain_with_error(error).await;
            return;
        }

        lock_link(&self.link).connected(Instant::now());
        self.state.mark_peer_connected(self.remote_addr).await;

        let (response_tx, response_rx) = tokio::sync::mpsc::channel(RPC_QUEUE_CAPACITY);
        tokio::spawn(
            ResponseReader::<A, D> {
                responses: read,
                response_handlers: response_rx,
                timeout: settings.message_timeout,
                cancel: self.cancel.clone(),
            }
            .run(),
        );

        loop {
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => {
                    self.drain_with_error(PeerRpcError::FailedToReceiveResponse).await;
                    break;
                }
                msg = self.rx.recv() => {
                    let Some(msg) = msg else {
                        break;
                    };

                    if write.send(msg.request).await.is_err() {
                        msg.response.handle(Err(PeerRpcError::FailedToSendRequest));
                        self.drain_with_error(PeerRpcError::FailedToSendRequest).await;
                        break;
                    }

                    if let Err(error) = response_tx.send(msg.response).await {
                        error.0.handle(Err(PeerRpcError::FailedToReceiveResponse));
                        self.drain_with_error(PeerRpcError::FailedToReceiveResponse).await;
                        break;
                    }
                }
            }
        }

        self.state.mark_peer_not_connected(self.remote_addr).await;
        self.cancel.cancel();
    }

    async fn handshake(
        &self,
        write: &Sender<SyncRequest<A, D>>,
        read: &mut Receiver<SyncResponse<A, D>>,
        timeout: Duration,
    ) -> Result<(), PeerRpcError> {
        write
            .send(SyncRequest::ProtocolVersion(PROTOCOL_VERSION))
            .await
            .map_err(|_| PeerRpcError::FailedToSendRequest)?;
        require_ok(read_response(read, timeout).await?)?;

        write
            .send(self.state.handshake_address())
            .await
            .map_err(|_| PeerRpcError::FailedToSendRequest)?;
        require_ok(read_response(read, timeout).await?)?;

        Ok(())
    }

    async fn drain_with_error(&mut self, error: PeerRpcError) {
        self.rx.close();
        while let Some(msg) = self.rx.recv().await {
            msg.response.handle(Err(error.clone()));
        }
    }
}

struct ResponseReader<A: SyncIOAddress, D: DeterministicState> {
    responses: Receiver<SyncResponse<A, D>>,
    response_handlers: Receiver<RpcResponseHandler<A, D>>,
    timeout: Duration,
    cancel: CancellationToken,
}

impl<A: SyncIOAddress, D: DeterministicState> ResponseReader<A, D> {
    async fn run(mut self) {
        while let Some(response_handler) = self.response_handlers.recv().await {
            let response = read_response(&mut self.responses, self.timeout).await;
            let fatal_error = response.as_ref().err().cloned();
            response_handler.handle(response);

            if let Some(error) = fatal_error {
                self.cancel.cancel();
                self.drain_with_error(error).await;
                return;
            }
        }
    }

    async fn drain_with_error(&mut self, error: PeerRpcError) {
        self.response_handlers.close();
        while let Some(response_handler) = self.response_handlers.recv().await {
            response_handler.handle(Err(error.clone()));
        }
    }
}

async fn read_response<A: SyncIOAddress, D: DeterministicState>(
    read: &mut Receiver<SyncResponse<A, D>>,
    timeout: Duration,
) -> Result<SyncResponse<A, D>, PeerRpcError> {
    match tokio::time::timeout(timeout, read.recv()).await {
        Ok(Some(response)) => Ok(response),
        Ok(None) => Err(PeerRpcError::FailedToReceiveResponse),
        Err(_) => Err(PeerRpcError::ResponseTimedOut),
    }
}

fn require_ok<A: SyncIOAddress, D: DeterministicState>(response: SyncResponse<A, D>) -> Result<(), PeerRpcError> {
    match response {
        SyncResponse::Ok => Ok(()),
        _ => Err(PeerRpcError::HandshakeRejected),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
        time::Duration,
    };

    use message_encoding::MessageEncoding;
    use sequenced_broadcast::SequencedBroadcastSettings;
    use tokio::{
        io::{duplex, split, DuplexStream, ReadHalf, WriteHalf},
        sync::{watch, Mutex, Notify, Semaphore},
    };

    use tracing::Level;

    use super::*;
    use crate::{
        cluster::node_state::SyncStatus,
        protocol::messages::{ElectionTerm, LeaderMode},
        state::{recoverable_state::RecoverableState, subscribable_state::SubscribableState},
        test_logs::CapturedLogs,
        transport::traits::SyncConnection,
    };

    #[derive(Clone, Debug)]
    struct TestState;

    impl DeterministicState for TestState {
        type Action = u64;
        type AuthorityAction = u64;

        fn accept_seq(&self) -> u64 {
            0
        }

        fn authority(&self, action: Self::Action) -> Self::AuthorityAction {
            action
        }

        fn update(&mut self, _action: &Self::AuthorityAction) {}
    }

    impl MessageEncoding for TestState {
        fn write_to<T: std::io::Write>(&self, _out: &mut T) -> std::io::Result<usize> {
            Ok(0)
        }

        fn read_from<T: std::io::Read>(_read: &mut T) -> std::io::Result<Self> {
            Ok(Self)
        }
    }

    struct DelayedResponseIo {
        actions_seen: Arc<AtomicUsize>,
        second_action_seen: Arc<Notify>,
        release_responses: Arc<Semaphore>,
    }

    impl DelayedResponseIo {
        fn new() -> Self {
            Self {
                actions_seen: Arc::new(AtomicUsize::new(0)),
                second_action_seen: Arc::new(Notify::new()),
                release_responses: Arc::new(Semaphore::new(0)),
            }
        }
    }

    impl SyncIO for DelayedResponseIo {
        type Address = u64;
        type Read = ReadHalf<DuplexStream>;
        type Write = WriteHalf<DuplexStream>;

        async fn connect(&self, remote: &u64) -> std::io::Result<SyncConnection<Self>> {
            let (client, server) = duplex(64 * 1024);
            let (client_read, client_write) = split(client);
            let (server_read, server_write) = split(server);

            let (_, write, read) = SyncConnection::<Self> {
                remote: *remote,
                read: server_read,
                write: server_write,
            }
            .server_channels::<TestState>(test_settings());

            tokio::spawn(serve_delayed_responses(
                write,
                read,
                self.actions_seen.clone(),
                self.second_action_seen.clone(),
                self.release_responses.clone(),
            ));

            Ok(SyncConnection {
                remote: *remote,
                read: client_read,
                write: client_write,
            })
        }
    }

    async fn serve_delayed_responses(
        write: Sender<SyncResponse<u64, TestState>>,
        mut read: Receiver<SyncRequest<u64, TestState>>,
        actions_seen: Arc<AtomicUsize>,
        second_action_seen: Arc<Notify>,
        release_responses: Arc<Semaphore>,
    ) {
        while let Some(request) = read.recv().await {
            match request {
                SyncRequest::ProtocolVersion(_) | SyncRequest::MyAddress(_) => {
                    if write.send(SyncResponse::Ok).await.is_err() {
                        return;
                    }
                }
                SyncRequest::Action { .. } => {
                    if actions_seen.fetch_add(1, Ordering::SeqCst) == 1 {
                        second_action_seen.notify_waiters();
                    }
                    let write = write.clone();
                    let release_responses = release_responses.clone();
                    tokio::spawn(async move {
                        let _permit = release_responses.acquire().await;
                        let _ = write.send(SyncResponse::Ok).await;
                    });
                }
                _ => {
                    let _ = write.send(SyncResponse::UnexpectedRequest).await;
                    return;
                }
            }
        }
    }

    fn test_settings() -> NetIoSettings {
        NetIoSettings {
            process_timeout: Duration::from_millis(100),
            message_timeout: Duration::from_secs(5),
        }
    }

    fn node_state() -> Arc<NodeState<u64, TestState>> {
        Arc::new(NodeState {
            my_address: 1,
            can_lead: true,
            accessible: true,
            voter_gateway: None,
            gateway_view: Mutex::new(None),
            peers: Mutex::new(HashMap::new()),
            state: SubscribableState::new(RecoverableState::new(1, TestState), SequencedBroadcastSettings::default())
                .unwrap(),
            leader_state: Mutex::new(LeaderState {
                term: ElectionTerm::from_term(0),
                mode: LeaderMode::Following { leader: 2 },
            }),
            sync_status: watch::Sender::new(SyncStatus::NotSynced),
        })
    }

    #[tokio::test]
    async fn enqueue_rpc_does_not_wait_for_previous_response() {
        let io = Arc::new(DelayedResponseIo::new());
        let connections = PeerConnections::new(io.clone(), test_settings(), node_state());

        let first = connections
            .enqueue_rpc(2, SyncRequest::Action { source: 1, action: 10 })
            .await
            .unwrap();
        let second = connections
            .enqueue_rpc(2, SyncRequest::Action { source: 1, action: 20 })
            .await
            .unwrap();

        tokio::time::timeout(Duration::from_secs(1), io.second_action_seen.notified())
            .await
            .expect("second action should be sent before the first response arrives");

        io.release_responses.add_permits(2);
        assert!(matches!(first.await.unwrap().unwrap(), SyncResponse::Ok));
        assert!(matches!(second.await.unwrap().unwrap(), SyncResponse::Ok));
    }

    /// A target that accepts requests but never answers fills the queue.
    /// Forwarding must then fail fast instead of waiting for room, because
    /// the caller is also the task reading the action feed.
    #[tokio::test]
    async fn forwarding_to_unresponsive_target_fails_fast_when_queue_is_full() {
        let io = Arc::new(DelayedResponseIo::new());
        let connections = PeerConnections::new(io.clone(), test_settings(), node_state());

        let outcome = tokio::time::timeout(Duration::from_secs(1), async {
            for action in 0..(8 * RPC_QUEUE_CAPACITY as u64) {
                match connections.try_enqueue_forwarded_action(2, 1, action).await {
                    Ok(()) => tokio::task::yield_now().await,
                    Err(error) => return Some(error),
                }
            }
            None
        })
        .await
        .expect("forwarding blocked on a full queue");

        assert_eq!(outcome, Some(PeerRpcError::QueueFull));
    }

    /// A peer that refuses its first `refused_dials` dials. The first
    /// connection it accepts never answers a forwarded action when
    /// `stall_first_connection` is set; every other request is answered.
    struct ScriptedPeerIo {
        refused_dials: usize,
        stall_first_connection: bool,
        dials: AtomicUsize,
        accepted: AtomicUsize,
        answered_actions: Arc<AtomicUsize>,
    }

    impl ScriptedPeerIo {
        fn new(refused_dials: usize, stall_first_connection: bool) -> Self {
            Self {
                refused_dials,
                stall_first_connection,
                dials: AtomicUsize::new(0),
                accepted: AtomicUsize::new(0),
                answered_actions: Arc::new(AtomicUsize::new(0)),
            }
        }

        fn dials(&self) -> usize {
            self.dials.load(Ordering::SeqCst)
        }

        fn answered_actions(&self) -> usize {
            self.answered_actions.load(Ordering::SeqCst)
        }
    }

    impl SyncIO for ScriptedPeerIo {
        type Address = u64;
        type Read = ReadHalf<DuplexStream>;
        type Write = WriteHalf<DuplexStream>;

        async fn connect(&self, remote: &u64) -> std::io::Result<SyncConnection<Self>> {
            if self.dials.fetch_add(1, Ordering::SeqCst) < self.refused_dials {
                return Err(std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "peer refuses"));
            }
            let stall_actions = self.stall_first_connection && self.accepted.fetch_add(1, Ordering::SeqCst) == 0;

            let (client, server) = duplex(64 * 1024);
            let (client_read, client_write) = split(client);
            let (server_read, server_write) = split(server);
            let (_, write, read) = SyncConnection::<Self> {
                remote: *remote,
                read: server_read,
                write: server_write,
            }
            .server_channels::<TestState>(test_settings());
            tokio::spawn(serve_scripted(write, read, stall_actions, self.answered_actions.clone()));

            Ok(SyncConnection {
                remote: *remote,
                read: client_read,
                write: client_write,
            })
        }
    }

    async fn serve_scripted(
        write: Sender<SyncResponse<u64, TestState>>,
        mut read: Receiver<SyncRequest<u64, TestState>>,
        stall_actions: bool,
        answered_actions: Arc<AtomicUsize>,
    ) {
        while let Some(request) = read.recv().await {
            let response = match request {
                SyncRequest::ProtocolVersion(_) | SyncRequest::MyAddress(_) | SyncRequest::MyInaccessibleAddress(_) => {
                    SyncResponse::Ok
                }
                SyncRequest::Action { .. } if stall_actions => continue,
                SyncRequest::Action { .. } => {
                    answered_actions.fetch_add(1, Ordering::SeqCst);
                    SyncResponse::Ok
                }
                SyncRequest::LeaderQuery => SyncResponse::LeaderState(LeaderState {
                    term: ElectionTerm::from_term(0),
                    mode: LeaderMode::Following { leader: 2 },
                }),
                _ => SyncResponse::UnexpectedRequest,
            };
            if write.send(response).await.is_err() {
                return;
            }
        }
    }

    async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
        for _ in 0..100 {
            if done() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timed out waiting until {what}");
    }

    struct StalledForwarding {
        /// Actions queued on the connection that stopped answering.
        queued: u64,
        /// Actions refused because that connection's queue was full.
        dropped: u64,
    }

    /// Forwards to peer 2 while its first connection does not answer, until
    /// well past the point where the queue is full, then waits out the
    /// response timeout that tears that connection down.
    async fn forward_through_a_stalled_connection(
        connections: &PeerConnections<ScriptedPeerIo, TestState>,
    ) -> StalledForwarding {
        let mut stalled = StalledForwarding { queued: 0, dropped: 0 };
        for action in 0..(8 * RPC_QUEUE_CAPACITY as u64) {
            match connections.try_enqueue_forwarded_action(2, 1, action).await {
                Ok(()) => {
                    assert_eq!(stalled.dropped, 0, "a queue nobody drains took an action after it was full");
                    stalled.queued += 1;
                }
                Err(PeerRpcError::QueueFull) => stalled.dropped += 1,
                Err(error) => panic!("unexpected forwarding error {error:?}"),
            }
            tokio::task::yield_now().await;
        }
        assert!(0 < stalled.dropped, "the stalled connection never filled its queue");

        tokio::time::sleep(test_settings().message_timeout * 2).await;
        stalled
    }

    /// The stall test in `forwarding_to_unresponsive_target_fails_fast_when_queue_is_full`
    /// shows the queue fills. This shows it does not stay full: the response
    /// timeout tears the stalled connection down and the next action goes
    /// over a new one.
    #[tokio::test(start_paused = true)]
    async fn forwarding_resumes_after_stalled_connection_times_out() {
        let io = Arc::new(ScriptedPeerIo::new(0, true));
        let connections = PeerConnections::new(io.clone(), test_settings(), node_state());

        forward_through_a_stalled_connection(&connections).await;

        connections
            .try_enqueue_forwarded_action(2, 1, u64::MAX)
            .await
            .expect("a new connection must take the action once the stalled one times out");
        wait_until("the peer answers the forwarded action", || 0 < io.answered_actions()).await;
    }

    #[tokio::test(start_paused = true)]
    async fn forwarding_stall_logs_one_warning_and_one_recovery() {
        let (logs, _guard) = CapturedLogs::start();
        let io = Arc::new(ScriptedPeerIo::new(0, true));
        let connections = PeerConnections::new(io.clone(), test_settings(), node_state());

        let stalled = forward_through_a_stalled_connection(&connections).await;
        connections.try_enqueue_forwarded_action(2, 1, u64::MAX).await.unwrap();
        wait_until("the peer answers the forwarded action", || 0 < io.answered_actions()).await;
        tokio::task::yield_now().await;

        assert_eq!(
            logs.count(Level::WARN, "failed to forward action to sync target"),
            1,
            "{} queued actions failed and {} were dropped in one stall",
            stalled.queued,
            stalled.dropped,
        );
        wait_until("forwarding logs its recovery", || {
            logs.count(Level::INFO, "forwarded actions reach sync target again") == 1
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn forwarding_stall_counts_every_dropped_and_undelivered_action() {
        let io = Arc::new(ScriptedPeerIo::new(0, true));
        let connections = PeerConnections::new(io.clone(), test_settings(), node_state());

        let stalled = forward_through_a_stalled_connection(&connections).await;

        assert_eq!(
            connections.link_stats(),
            vec![(
                2,
                PeerLinkStats {
                    connect_failures: 0,
                    forwarded_actions_dropped: stalled.dropped,
                    forwarded_actions_failed: stalled.queued,
                }
            )]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn failed_dials_hold_rpc_requests_before_redialing() {
        let io = Arc::new(ScriptedPeerIo::new(usize::MAX, false));
        let connections = PeerConnections::new(io.clone(), test_settings(), node_state());

        let started = tokio::time::Instant::now();
        while started.elapsed() < CONNECT_FAIL_HOLD_DELAY {
            assert!(connections.query_leader(2).await.is_err());
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(
            io.dials(),
            CONNECT_RETRY_LIMIT as usize + 1,
            "requests during the hold must fail without dialing again"
        );

        tokio::time::sleep(CONNECT_FAIL_HOLD_DELAY).await;
        assert!(connections.query_leader(2).await.is_err());
        assert_eq!(io.dials(), 2 * (CONNECT_RETRY_LIMIT as usize + 1), "a request after the hold dials again");
    }

    /// Two rounds of refused dials, then the peer accepts.
    async fn query_through_refused_dials(connections: &PeerConnections<ScriptedPeerIo, TestState>) {
        for _ in 0..2 {
            assert!(connections.query_leader(2).await.is_err());
            tokio::time::sleep(CONNECT_FAIL_HOLD_DELAY).await;
        }
        connections
            .query_leader(2)
            .await
            .expect("the peer accepts after its refusals");
    }

    #[tokio::test(start_paused = true)]
    async fn failed_dials_log_once_until_peer_connects() {
        let (logs, _guard) = CapturedLogs::start();
        let io = Arc::new(ScriptedPeerIo::new(2 * (CONNECT_RETRY_LIMIT as usize + 1), false));
        let connections = PeerConnections::new(io.clone(), test_settings(), node_state());

        query_through_refused_dials(&connections).await;

        assert_eq!(logs.count(Level::ERROR, "failed to connect to peer"), 1);
        assert_eq!(logs.count(Level::INFO, "connected to peer after failures"), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn every_failed_dial_is_counted() {
        let refused_dials = 2 * (CONNECT_RETRY_LIMIT as usize + 1);
        let io = Arc::new(ScriptedPeerIo::new(refused_dials, false));
        let connections = PeerConnections::new(io.clone(), test_settings(), node_state());

        query_through_refused_dials(&connections).await;

        assert_eq!(
            connections.link_stats(),
            vec![(
                2,
                PeerLinkStats {
                    connect_failures: refused_dials as u64,
                    ..PeerLinkStats::default()
                }
            )]
        );
    }
}
