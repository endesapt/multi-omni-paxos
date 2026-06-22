use crate::multipaxos::{AcceptRequest, CommitRequest, MultiPaxos, PrepareRequest};
use crate::paxos_log::Log;
use crate::peer_transport::{Message, MessageType, TcpLink};
use common::{
    framed_bincode_read, framed_bincode_write, ClientRequest, ClientResponse, Command, CommandId,
    NodeId,
};
use futures::{SinkExt, StreamExt};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, Mutex as TokioMutex};

/// Manages TCP connections from actual clients.
#[derive(Clone)]
pub struct ClientManager {
    inner: Arc<ClientManagerInner>,
}

struct ClientManagerInner {
    next_id: AtomicI64,
    num_peers: i64,
    clients: Mutex<HashMap<i64, ()>>,
    pending_reads: Mutex<HashMap<(i64, CommandId), oneshot::Sender<ClientResponse>>>,
}

impl ClientManagerInner {
    fn new(id: i64, num_peers: i64) -> Self {
        Self {
            next_id: AtomicI64::new(id),
            num_peers,
            clients: Mutex::new(HashMap::new()),
            pending_reads: Mutex::new(HashMap::new()),
        }
    }

    fn next_client_id(&self) -> i64 {
        self.next_id.fetch_add(self.num_peers, Ordering::Relaxed)
    }

    fn register(&self, id: i64) {
        self.clients.lock().insert(id, ());
    }

    fn unregister(&self, id: i64) {
        self.clients.lock().remove(&id);
        self.pending_reads.lock().retain(|(cid, _), _| *cid != id);
    }

    fn register_pending_read(
        &self,
        client_id: i64,
        command_id: CommandId,
        tx: oneshot::Sender<ClientResponse>,
    ) {
        self.pending_reads.lock().insert((client_id, command_id), tx);
    }

    fn resolve_pending_read(
        &self,
        client_id: i64,
        command_id: CommandId,
        response: ClientResponse,
    ) {
        if let Some(tx) = self.pending_reads.lock().remove(&(client_id, command_id)) {
            let _ = tx.send(response);
        }
    }
}

impl ClientManager {
    pub fn new(id: i64, num_peers: i64) -> Self {
        Self {
            inner: Arc::new(ClientManagerInner::new(id, num_peers)),
        }
    }

    pub fn start_client(&self, stream: TcpStream, multi_paxos: Arc<MultiPaxos>) {
        stream.set_nodelay(true).ok();
        let id = self.inner.next_client_id();
        self.inner.register(id);

        let inner = self.inner.clone();
        tokio::spawn(async move {
            let (read_half, write_half) = stream.into_split();
            let mut reader = framed_bincode_read::<ClientRequest, _>(read_half);
            let mut writer = framed_bincode_write::<ClientResponse, _>(write_half);

            while let Some(result) = reader.next().await {
                match result {
                    Ok(request) => {
                        let response = handle_client_request(&multi_paxos, &inner, id, request).await;
                        if let Err(e) = writer.send(response).await {
                            log::warn!("client {} write error: {}", id, e);
                            break;
                        }
                    }
                    Err(e) => {
                        log::warn!("client {} read error: {}", id, e);
                        break;
                    }
                }
            }

            inner.unregister(id);
        });
    }

    pub fn start_executor(&self, log: Arc<Log>) {
        let inner = self.inner.clone();
        tokio::spawn(async move {
            loop {
                if let Some((client_id, command_id, result)) = log.execute().await {
                    match result {
                        Ok(Some(value)) => {
                            inner.resolve_pending_read(
                                client_id,
                                command_id,
                                ClientResponse::Value {
                                    id: command_id,
                                    value: Some(value),
                                },
                            );
                        }
                        Ok(None) => {
                            inner.resolve_pending_read(
                                client_id,
                                command_id,
                                ClientResponse::Value {
                                    id: command_id,
                                    value: None,
                                },
                            );
                        }
                        Err(e) => {
                            log::warn!("execute error for client {}: {}", client_id, e);
                            inner.resolve_pending_read(
                                client_id,
                                command_id,
                                ClientResponse::BadCommand {
                                    id: command_id,
                                    reason: e.to_string(),
                                },
                            );
                        }
                    }
                } else {
                    break;
                }
            }
        });
    }
}

async fn handle_client_request(
    multi_paxos: &MultiPaxos,
    inner: &ClientManagerInner,
    client_id: i64,
    request: ClientRequest,
) -> ClientResponse {
    match request {
        ClientRequest::Ping => ClientResponse::Pong,
        ClientRequest::Command { id, cmd } => {
            match multi_paxos.replicate(&cmd, client_id, id).await {
                crate::multipaxos::ResultType::Ok => match cmd {
                    Command::Get { .. } => {
                        let (tx, rx) = oneshot::channel();
                        inner.register_pending_read(client_id, id, tx);
                        wait_for_read_result(id, rx).await
                    }
                    _ => ClientResponse::Ok { id },
                },
                crate::multipaxos::ResultType::Retry => ClientResponse::BadCommand {
                    id,
                    reason: "retry".to_string(),
                },
                crate::multipaxos::ResultType::SomeoneElseLeader(leader_id) => {
                    ClientResponse::NotLeader {
                        leader_id: leader_id as NodeId,
                        leader_addr: String::new(),
                    }
                }
            }
        }
    }
}

async fn wait_for_read_result(
    command_id: CommandId,
    rx: oneshot::Receiver<ClientResponse>,
) -> ClientResponse {
    match rx.await {
        Ok(response) => response,
        Err(_) => ClientResponse::BadCommand {
            id: command_id,
            reason: "read timeout".to_string(),
        },
    }
}

/// Handles incoming peer RPC connections.
#[derive(Clone)]
pub struct PeerManager {
    multi_paxos: Arc<MultiPaxos>,
    channels: Arc<TokioMutex<HashMap<u64, mpsc::Sender<String>>>>,
    request_tx: mpsc::UnboundedSender<Message>,
}

impl PeerManager {
    pub fn new(
        multi_paxos: Arc<MultiPaxos>,
        channels: Arc<TokioMutex<HashMap<u64, mpsc::Sender<String>>>>,
        request_tx: mpsc::UnboundedSender<Message>,
    ) -> Self {
        Self {
            multi_paxos,
            channels,
            request_tx,
        }
    }

    /// Start a task that handles peer RPC requests arriving from any link.
    pub fn spawn_request_handler(&self, mut request_rx: mpsc::UnboundedReceiver<Message>) {
        let multi_paxos = self.multi_paxos.clone();
        tokio::spawn(async move {
            while let Some(request) = request_rx.recv().await {
                let peer_id = request.sender;
                let response = Self::handle_peer_request(&multi_paxos, request).await;
                if let Some((msg_type, channel_id, msg)) = response {
                    multi_paxos.send_to_peer(peer_id, msg_type, channel_id, msg);
                }
            }
        });
    }

    /// Accepts an incoming peer connection. The first message identifies the
    /// peer; after that all requests are forwarded to the global handler.
    pub fn start(&self, stream: TcpStream) {
        stream.set_nodelay(true).ok();
        let multi_paxos = self.multi_paxos.clone();
        let channels = self.channels.clone();
        let request_tx = self.request_tx.clone();

        tokio::spawn(async move {
            let (local_tx, mut local_rx) = mpsc::unbounded_channel::<Message>();
            let link = Arc::new(TcpLink::new(stream, channels, local_tx));

            let mut peer_id: Option<i64> = None;
            while let Some(request) = local_rx.recv().await {
                if peer_id.is_none() {
                    peer_id = Some(request.sender);
                    log::info!("accepted peer connection from {}", request.sender);
                    multi_paxos.add_peer(request.sender, link.clone());
                }
                if let Err(e) = request_tx.send(request) {
                    log::warn!("peer request forwarding failed: {}", e);
                    break;
                }
            }
        });
    }

    async fn handle_peer_request(
        multi_paxos: &MultiPaxos,
        request: Message,
    ) -> Option<(MessageType, u64, String)> {
        log::debug!(
            "handling peer request type={} channel_id={} sender={}",
            request.r#type,
            request.channel_id,
            request.sender
        );
        let response = match request.r#type {
            t if t == MessageType::PrepareRequest as u8 => {
                let req: PrepareRequest = serde_json::from_str(&request.msg).unwrap();
                let resp = multi_paxos.prepare(req).await;
                Some((
                    MessageType::PrepareResponse,
                    request.channel_id,
                    serde_json::to_string(&resp).unwrap(),
                ))
            }
            t if t == MessageType::AcceptRequest as u8 => {
                let req: AcceptRequest = serde_json::from_str(&request.msg).unwrap();
                let resp = multi_paxos.accept(req).await;
                Some((
                    MessageType::AcceptResponse,
                    request.channel_id,
                    serde_json::to_string(&resp).unwrap(),
                ))
            }
            t if t == MessageType::CommitRequest as u8 => {
                let req: CommitRequest = serde_json::from_str(&request.msg).unwrap();
                let resp = multi_paxos.commit(req).await;
                Some((
                    MessageType::CommitResponse,
                    request.channel_id,
                    serde_json::to_string(&resp).unwrap(),
                ))
            }
            _ => None,
        };
        if let Some((msg_type, channel_id, _)) = &response {
            log::debug!(
                "sending peer response type={:?} channel_id={}",
                msg_type,
                channel_id
            );
        }
        response
    }
}
