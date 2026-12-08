use std::{
    sync::{Arc, Mutex as StdMutex},
    time::Duration,
};

use message_encoding::MessageEncoding;
use sequenced_broadcast::SequencedReceiver;
use tokio::{
    sync::{
        mpsc::{error::TrySendError, Receiver, Sender},
        watch,
    },
    task::JoinHandle,
    time::Instant,
};

use crate::{
    cluster::{
        failure_log::{FailureEpisode, FailureLog},
        node_state::{NodeState, SyncStatus},
    },
    protocol::messages::{SyncRequest, SyncResponse, PROTOCOL_VERSION},
    state::{
        deterministic_state::DeterministicState,
        recoverable_state::{RecoverableState, RecoverableStateAction},
    },
    transport::{
        channels::NetIoSettings,
        traits::{SyncConnection, SyncIO, SyncIOAddress, SyncIOListener},
    },
};

const ACCEPT_RETRY_DELAY_MIN: Duration = Duration::from_millis(10);
const ACCEPT_RETRY_DELAY_MAX: Duration = Duration::from_secs(1);

pub struct RpcServer<A: SyncIOAddress, D: DeterministicState> {
    state: Arc<NodeState<A, D>>,
    actions_tx: Sender<(A, D::Action)>,
    rejected_actions: StdMutex<RejectedActions>,
}

/// Forwarded actions refused because the local action queue was full.
#[derive(Default)]
struct RejectedActions {
    total: u64,
    episode: FailureEpisode,
}

impl<A: SyncIOAddress, D: DeterministicState> RpcServer<A, D> {
    pub fn new(state: Arc<NodeState<A, D>>, actions_tx: Sender<(A, D::Action)>) -> Self {
        RpcServer {
            state,
            actions_tx,
            rejected_actions: StdMutex::new(RejectedActions::default()),
        }
    }

    /// Forwarded actions refused since the node started because the local
    /// action queue was full.
    pub fn rejected_forwarded_actions(&self) -> u64 {
        self.rejected_actions
            .lock()
            .expect("rejected actions lock poisoned")
            .total
    }

    /// Queues a forwarded action without waiting for room. The action queue
    /// is read only while this node leads or streams from a sync source, so
    /// it stays full while the node resyncs. Waiting there would stall every
    /// other request on the client's connection until the client times out,
    /// and leave this task blocked after the client reconnects. A full queue
    /// rejects the action instead, which the client counts as a failed
    /// forward.
    fn queue_forwarded_action(&self, peer_addr: A, source: A, action: D::Action) -> SyncResponse<A, D> {
        let error = match self.actions_tx.try_send((source, action)) {
            Ok(()) => {
                let recovered = self
                    .rejected_actions
                    .lock()
                    .expect("rejected actions lock poisoned")
                    .episode
                    .succeed(Instant::now());
                if let Some(recovered) = recovered {
                    tracing::info!(
                        rejected = recovered.failures,
                        rejecting_ms = recovered.failing_for.as_millis() as u64,
                        "action queue accepting forwarded actions again"
                    );
                }
                return SyncResponse::Ok;
            }
            Err(TrySendError::Full(_)) => "queue full",
            Err(TrySendError::Closed(_)) => "queue closed",
        };

        let mut rejected = self.rejected_actions.lock().expect("rejected actions lock poisoned");
        rejected.total += 1;
        match rejected.episode.fail(Instant::now()) {
            FailureLog::Started => {
                tracing::warn!(?peer_addr, error, "rejecting forwarded actions, action queue cannot take them");
            }
            FailureLog::StillFailing { failures, failing_for } => {
                tracing::warn!(
                    ?peer_addr,
                    error,
                    rejected = failures,
                    rejecting_ms = failing_for.as_millis() as u64,
                    "rejecting forwarded actions, action queue cannot take them"
                );
            }
            FailureLog::Quiet { .. } => {}
        }
        SyncResponse::FailedToQueueAction { source }
    }

    /// Handles one request from `peer_addr`. A client that is not
    /// `peer_accessible` said so in the handshake: it must never enter the
    /// peer map, since anything there is gossiped, dialed, and tried as a
    /// relay.
    pub async fn handle(
        &self,
        peer_addr: A,
        peer_accessible: bool,
        request: SyncRequest<A, D>,
    ) -> ResponseOrFeed<A, D> {
        if peer_accessible && !self.state.note_known_peer_activity(peer_addr).await {
            tracing::debug!(?peer_addr, "learned about new peer from inbound connection");
        }

        let resp = match request {
            SyncRequest::ProtocolVersion(_) => SyncResponse::UnexpectedRequest,
            SyncRequest::MyAddress(_) => SyncResponse::UnexpectedRequest,
            SyncRequest::MyInaccessibleAddress(_) => SyncResponse::UnexpectedRequest,

            SyncRequest::Action { source, action } => self.queue_forwarded_action(peer_addr, source, action),
            SyncRequest::LeaderInformation(info) => {
                if peer_accessible {
                    self.state.record_leader_info(peer_addr, info).await;
                }
                SyncResponse::Ok
            }
            SyncRequest::SubscribeRecovery(details) => match self.live_source(peer_addr) {
                Some(source) => match self.state.state.subscribe(details).await {
                    Ok(feed) => return ResponseOrFeed::Subscription { feed, source },
                    Err(error) => {
                        tracing::warn!(?error, "client recovery failed");
                        SyncResponse::RecoveryFailed
                    }
                },
                None => SyncResponse::NotSynced,
            },
            SyncRequest::SubscribeFresh => match self.live_source(peer_addr) {
                Some(source) => {
                    let (state, feed) = self.state.state.subscribe_fresh().await;
                    return ResponseOrFeed::FreshState { state, feed, source };
                }
                None => SyncResponse::NotSynced,
            },
            SyncRequest::LeaderQuery => {
                let leader_state = self.state.leader_state.lock().await.clone();
                SyncResponse::LeaderState(leader_state)
            }
            SyncRequest::LeaderInfoQuery => SyncResponse::LeaderInformation(self.state.leader_info().await),
            SyncRequest::SharePeers(shared_peers) => {
                self.state.merge_peer_details(shared_peers).await;
                let share_peer_details = self.state.known_peer_details().await;
                SyncResponse::Peers(share_peer_details)
            }
        };

        ResponseOrFeed::Response(resp)
    }

    /// A watch on our sync status, only if we are currently a live source
    /// (leading or fed directly by the leader). Subscribing before checking
    /// means a status change right after the check still shows up as a
    /// change on the returned watch. An inaccessible node is never a source,
    /// even for a client that dialed it anyway.
    fn live_source(&self, peer_addr: A) -> Option<watch::Receiver<SyncStatus<A>>> {
        if !self.state.accessible {
            tracing::info!(?peer_addr, "refusing subscription, this node is not accessible");
            return None;
        }
        let source = self.state.sync_status.subscribe();
        let status = *source.borrow();
        if status.can_relay() {
            Some(source)
        } else {
            tracing::info!(?peer_addr, ?status, "refusing subscription, not a live source for the state");
            None
        }
    }
}

impl<A, D> RpcServer<A, D>
where
    A: SyncIOAddress,
    D: DeterministicState + MessageEncoding,
    D::Action: MessageEncoding,
    D::AuthorityAction: MessageEncoding,
{
    pub fn start_listener<I>(self: Arc<Self>, io: Arc<I>, settings: NetIoSettings) -> JoinHandle<()>
    where
        I: SyncIOListener<Address = A>,
    {
        tokio::spawn(async move {
            let mut retry_delay = ACCEPT_RETRY_DELAY_MIN;
            loop {
                match io.next_client().await {
                    Ok(conn) => {
                        retry_delay = ACCEPT_RETRY_DELAY_MIN;
                        let server = self.clone();
                        let settings = settings.clone();
                        tokio::spawn(async move {
                            server.handle_client(conn, settings).await;
                        });
                    }
                    Err(error) => {
                        /* keep listening through transient failures like fd
                         * exhaustion, but back off so a listener that is
                         * gone for good doesn't spin and flood the logs */
                        tracing::warn!(?error, retry_delay_ms = retry_delay.as_millis(), "failed to accept client");
                        tokio::time::sleep(retry_delay).await;
                        retry_delay = (retry_delay * 2).min(ACCEPT_RETRY_DELAY_MAX);
                    }
                }
            }
        })
    }

    pub async fn handle_client<I>(self: Arc<Self>, conn: SyncConnection<I>, settings: NetIoSettings)
    where
        I: SyncIO<Address = A>,
    {
        let (transport_addr, write, mut read) = conn.server_channels::<D>(settings.clone());
        let Some((peer_addr, peer_accessible)) = handshake_client(&write, &mut read, settings.message_timeout).await
        else {
            tracing::debug!(?transport_addr, "rpc client handshake failed");
            return;
        };

        while let Some(request) = read.recv().await {
            match self.handle(peer_addr, peer_accessible, request).await {
                ResponseOrFeed::Response(response) => {
                    if write.send(response).await.is_err() {
                        break;
                    }
                }
                ResponseOrFeed::FreshState { state, feed, source } => {
                    if write.send(SyncResponse::FreshState(state)).await.is_err() {
                        break;
                    }
                    stream_feed(peer_addr, write, &mut read, feed, source).await;
                    break;
                }
                ResponseOrFeed::Subscription { feed, source } => {
                    if write.send(SyncResponse::Accepted(feed.next_seq())).await.is_err() {
                        break;
                    }
                    stream_feed(peer_addr, write, &mut read, feed, source).await;
                    break;
                }
            }
        }
    }
}

async fn handshake_client<A, D>(
    write: &Sender<SyncResponse<A, D>>,
    read: &mut Receiver<SyncRequest<A, D>>,
    timeout: std::time::Duration,
) -> Option<(A, bool)>
where
    A: SyncIOAddress,
    D: DeterministicState,
{
    let version = tokio::time::timeout(timeout, read.recv()).await.ok().flatten()?;
    match version {
        SyncRequest::ProtocolVersion(PROTOCOL_VERSION) => {
            write.send(SyncResponse::Ok).await.ok()?;
        }
        _ => {
            let _ = write.send(SyncResponse::UnexpectedRequest).await;
            return None;
        }
    }

    let address = tokio::time::timeout(timeout, read.recv()).await.ok().flatten()?;
    match address {
        SyncRequest::MyAddress(address) => {
            write.send(SyncResponse::Ok).await.ok()?;
            Some((address, true))
        }
        SyncRequest::MyInaccessibleAddress(address) => {
            write.send(SyncResponse::Ok).await.ok()?;
            Some((address, false))
        }
        _ => {
            let _ = write.send(SyncResponse::UnexpectedRequest).await;
            None
        }
    }
}

/// Streams the action feed to a subscriber until the feed closes, the
/// subscriber goes away, or this node stops being a live source. The last
/// case matters for relayed subscribers: once our own upstream is gone they
/// would otherwise sit on a silent feed instead of finding a live source.
async fn stream_feed<A, D>(
    peer_addr: A,
    write: Sender<SyncResponse<A, D>>,
    read: &mut Receiver<SyncRequest<A, D>>,
    mut feed: SequencedReceiver<RecoverableStateAction<D::AuthorityAction>>,
    mut source: watch::Receiver<SyncStatus<A>>,
) where
    A: SyncIOAddress,
    D: DeterministicState,
{
    loop {
        tokio::select! {
            received = feed.recv() => match received {
                Ok((seq, action)) => {
                    if write.send(SyncResponse::AuthorityAction(seq, action)).await.is_err() {
                        break;
                    }
                }
                Err(error) => {
                    tracing::debug!(?peer_addr, ?error, "rpc subscription feed closed");
                    let _ = write.send(SyncResponse::ActionStreamClosed).await;
                    break;
                }
            },
            changed = source.changed() => {
                let status = changed.map(|()| *source.borrow_and_update());
                match status {
                    Ok(status) if status.can_relay() => continue,
                    Ok(status) => {
                        tracing::info!(?peer_addr, ?status, "no longer a live source, closing subscription");
                    }
                    Err(_) => {
                        tracing::info!(?peer_addr, "sync status watch closed, closing subscription");
                    }
                }
                let _ = write.send(SyncResponse::ActionStreamClosed).await;
                break;
            }
            request = read.recv() => match request {
                Some(request) => {
                    tracing::debug!(?peer_addr, ?request, "ignoring request on subscription stream");
                }
                None => {
                    tracing::debug!(?peer_addr, "subscriber connection closed");
                    break;
                }
            },
        }
    }
}

pub enum ResponseOrFeed<A: SyncIOAddress, D: DeterministicState> {
    Response(SyncResponse<A, D>),
    FreshState {
        state: RecoverableState<D>,
        feed: SequencedReceiver<RecoverableStateAction<D::AuthorityAction>>,
        source: watch::Receiver<SyncStatus<A>>,
    },
    Subscription {
        feed: SequencedReceiver<RecoverableStateAction<D::AuthorityAction>>,
        source: watch::Receiver<SyncStatus<A>>,
    },
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, time::Duration};

    use sequenced_broadcast::SequencedBroadcastSettings;
    use tokio::sync::{mpsc, Mutex};

    use tracing::Level;

    use super::*;
    use crate::{
        protocol::messages::{ElectionTerm, LeaderMode, LeaderState},
        state::{recoverable_state::RecoverableStateDetails, subscribable_state::SubscribableState},
        test_logs::CapturedLogs,
    };

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct TestState(u64);

    impl DeterministicState for TestState {
        type Action = u64;
        type AuthorityAction = u64;

        fn accept_seq(&self) -> u64 {
            self.0
        }

        fn authority(&self, action: Self::Action) -> Self::AuthorityAction {
            action
        }

        fn update(&mut self, _action: &Self::AuthorityAction) {
            self.0 += 1;
        }
    }

    fn server(status: SyncStatus<u64>) -> (RpcServer<u64, TestState>, Arc<NodeState<u64, TestState>>) {
        let state = Arc::new(NodeState {
            my_address: 1,
            can_lead: true,
            accessible: true,
            voter_gateway: None,
            gateway_view: Mutex::new(None),
            peers: Mutex::new(HashMap::new()),
            state: SubscribableState::new(
                RecoverableState::new(1, TestState(0)),
                SequencedBroadcastSettings::default(),
            )
            .unwrap(),
            leader_state: Mutex::new(LeaderState {
                term: ElectionTerm::from_term(0),
                mode: LeaderMode::Leading,
            }),
            sync_status: watch::Sender::new(status),
        });
        let (actions_tx, _actions_rx) = mpsc::channel(4);
        let actions_tx: Sender<(u64, u64)> = actions_tx;
        (RpcServer::new(state.clone(), actions_tx), state)
    }

    fn matching_details(state: &NodeState<u64, TestState>) -> RecoverableStateDetails {
        state.state.create_handle().recover_details()
    }

    #[tokio::test]
    async fn subscriptions_are_refused_unless_the_node_is_a_live_source() {
        for status in [
            SyncStatus::NotSynced,
            SyncStatus::Relayed { relay: 2, leader: 3 },
        ] {
            let (server, state) = server(status);

            let response = server.handle(9, true, SyncRequest::SubscribeRecovery(matching_details(&state))).await;
            assert!(
                matches!(response, ResponseOrFeed::Response(SyncResponse::NotSynced)),
                "recovery subscription must be refused while {status:?}"
            );

            let response = server.handle(9, true, SyncRequest::SubscribeFresh).await;
            assert!(
                matches!(response, ResponseOrFeed::Response(SyncResponse::NotSynced)),
                "fresh subscription must be refused while {status:?}"
            );
        }

        for status in [
            SyncStatus::Leading,
            SyncStatus::Direct { leader: 3 },
            SyncStatus::Gateway { gateway: 3 },
        ] {
            let (server, state) = server(status);

            let response = server.handle(9, true, SyncRequest::SubscribeRecovery(matching_details(&state))).await;
            assert!(
                matches!(response, ResponseOrFeed::Subscription { .. }),
                "recovery subscription must be served while {status:?}"
            );

            let response = server.handle(9, true, SyncRequest::SubscribeFresh).await;
            assert!(
                matches!(response, ResponseOrFeed::FreshState { .. }),
                "fresh subscription must be served while {status:?}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn feed_closes_when_the_node_stops_being_a_live_source() {
        let (server, state) = server(SyncStatus::Direct { leader: 3 });

        let ResponseOrFeed::Subscription { feed, source } = server
            .handle(9, true, SyncRequest::SubscribeRecovery(matching_details(&state)))
            .await
        else {
            panic!("expected a subscription");
        };

        let (write, mut subscriber) = mpsc::channel(8);
        let (_requests, mut read) = mpsc::channel::<SyncRequest<u64, TestState>>(1);
        let streaming = tokio::spawn(async move { stream_feed(9, write, &mut read, feed, source).await });

        state
            .state
            .update(std::iter::once(RecoverableStateAction::StateAction { action: 5 }))
            .await;
        assert!(matches!(
            subscriber.recv().await,
            Some(SyncResponse::AuthorityAction(1, RecoverableStateAction::StateAction { action: 5 }))
        ));

        /* staying a live source (now leading) keeps the feed open */
        state.sync_status.send_replace(SyncStatus::Leading);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!streaming.is_finished(), "feed must stay open across live-source transitions");

        /* losing the upstream must close the feed rather than leave the
         * subscriber on a silent stream */
        state.sync_status.send_replace(SyncStatus::NotSynced);
        assert!(matches!(subscriber.recv().await, Some(SyncResponse::ActionStreamClosed)));
        tokio::time::timeout(Duration::from_secs(1), streaming)
            .await
            .expect("stream task must finish after closing the feed")
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn feed_ends_when_the_subscriber_disconnects() {
        let (server, _state) = server(SyncStatus::Leading);

        let ResponseOrFeed::FreshState { feed, source, .. } = server.handle(9, true, SyncRequest::SubscribeFresh).await
        else {
            panic!("expected a fresh subscription");
        };

        let (write, _subscriber) = mpsc::channel(8);
        let (requests, mut read) = mpsc::channel::<SyncRequest<u64, TestState>>(1);
        let streaming = tokio::spawn(async move { stream_feed(9, write, &mut read, feed, source).await });

        /* nothing flows on an idle feed; only the subscriber's read side
         * closing tells us it went away */
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(!streaming.is_finished());

        drop(requests);
        tokio::time::timeout(Duration::from_secs(1), streaming)
            .await
            .expect("stream task must finish once the subscriber disconnects")
            .unwrap();
    }

    /// A server whose action queue holds one action and is read only by
    /// the test.
    fn server_with_action_queue(status: SyncStatus<u64>) -> (RpcServer<u64, TestState>, mpsc::Receiver<(u64, u64)>) {
        let (_, state) = server(status);
        let (actions_tx, actions_rx) = mpsc::channel(1);
        (RpcServer::new(state, actions_tx), actions_rx)
    }

    /// While the node resyncs nothing reads its action queue. A forwarded
    /// action must then be refused at once, so the client's other requests
    /// on the same connection are still answered.
    #[tokio::test(start_paused = true)]
    async fn forwarded_action_is_rejected_at_once_while_action_queue_is_full() {
        let (server, _actions_rx) = server_with_action_queue(SyncStatus::NotSynced);

        let first = server
            .handle(9, true, SyncRequest::Action { source: 9, action: 1 })
            .await;
        assert!(matches!(first, ResponseOrFeed::Response(SyncResponse::Ok)));

        let second = tokio::time::timeout(
            Duration::from_secs(1),
            server.handle(9, true, SyncRequest::Action { source: 9, action: 2 }),
        )
        .await
        .expect("a full action queue must not hold up the connection");
        assert!(matches!(second, ResponseOrFeed::Response(SyncResponse::FailedToQueueAction { source: 9 })));
    }

    #[tokio::test(start_paused = true)]
    async fn full_action_queue_counts_each_rejection_and_warns_once() {
        let (logs, _guard) = CapturedLogs::start();
        let (server, mut actions_rx) = server_with_action_queue(SyncStatus::NotSynced);

        for action in 0..10 {
            let _ = server.handle(9, true, SyncRequest::Action { source: 9, action }).await;
        }
        assert_eq!(server.rejected_forwarded_actions(), 9);
        assert_eq!(logs.count(Level::WARN, "rejecting forwarded actions"), 1);

        actions_rx.recv().await.unwrap();
        let accepted = server
            .handle(9, true, SyncRequest::Action { source: 9, action: 10 })
            .await;
        assert!(matches!(accepted, ResponseOrFeed::Response(SyncResponse::Ok)));
        assert_eq!(logs.count(Level::INFO, "action queue accepting forwarded actions again"), 1);
    }
}
