use clap::Parser;
use common::{
    framed_bincode, framed_bincode_read, framed_bincode_write, ClientId, ClientRequest,
    ClientResponse, Command, CommandId, KVStore, MemKVStore, NodeId, ServerConfig,
};
use futures::{SinkExt, StreamExt};
use log::{debug, error, info, warn};
use omnipaxos::{
    macros::Entry,
    messages::Message,
    util::LogEntry,
    ClusterConfig, OmniPaxos, OmniPaxosConfig, ServerConfig as OmniServerConfig,
};
use omnipaxos_storage::memory_storage::MemoryStorage;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::atomic::{AtomicUsize, Ordering},
    sync::{Arc, Mutex as StdMutex},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, Mutex as TokioMutex},
    time::interval,
};

use common::transport::FramedBincode;

const ELECTION_TICK_MS: u64 = 100;

#[derive(Clone, Debug, Serialize, Deserialize, Entry)]
pub struct OmniPaxosCommand {
    pub client_id: ClientId,
    pub command_id: CommandId,
    pub cmd: Command,
}

impl OmniPaxosCommand {
    pub fn new(client_id: ClientId, command_id: CommandId, cmd: Command) -> Self {
        Self {
            client_id,
            command_id,
            cmd,
        }
    }
}

struct PeerConnection {
    tx: mpsc::Sender<Message<OmniPaxosCommand>>,
}

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[arg(short, long)]
    config: String,
}

struct OmniPaxosServer {
    id: NodeId,
    config: ServerConfig,
    omnipaxos: TokioMutex<OmniPaxos<OmniPaxosCommand, MemoryStorage<OmniPaxosCommand>>>,
    db: TokioMutex<MemKVStore>,
    next_client_id: StdMutex<u64>,
    peers: StdMutex<HashMap<NodeId, PeerConnection>>,
    /// Index of the next log entry to apply to the in-memory database.
    last_applied_idx: AtomicUsize,
    /// Results of commands that have been decided and applied, keyed by the
    /// client command identity. This lets client handlers wait without polling
    /// the OmniPaxos log on every request.
    pending_results: TokioMutex<HashMap<(ClientId, CommandId), Option<String>>>,
    /// Woken by the background applier whenever new results are inserted.
    decided_notify: Arc<tokio::sync::Notify>,
    /// Woken whenever an OmniPaxos message is generated and should be sent.
    outgoing_notify: Arc<tokio::sync::Notify>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    env_logger::init();
    let args = Args::parse();
    let config = ServerConfig::from_file(args.config)?;
    let server = OmniPaxosServer::new(config).await;
    server.run().await;
    Ok(())
}

impl OmniPaxosServer {
    async fn new(config: ServerConfig) -> Arc<Self> {
        // OmniPaxos requires pids to be >= 1, while the external config uses 0-based ids.
        let id = config.id + 1;
        let cluster_config = ClusterConfig {
            configuration_id: 1,
            nodes: (1..=config.peers.len() as u64).collect(),
            flexible_quorum: None,
        };
        let server_config = OmniServerConfig {
            pid: id,
            ..Default::default()
        };
        let omnipaxos_config = OmniPaxosConfig {
            cluster_config,
            server_config,
        };
        let storage = MemoryStorage::default();
        let omnipaxos = omnipaxos_config.build(storage).expect("valid OmniPaxos config");

        Arc::new(Self {
            id,
            config,
            omnipaxos: TokioMutex::new(omnipaxos),
            db: TokioMutex::new(MemKVStore::new()),
            next_client_id: StdMutex::new(1),
            peers: StdMutex::new(HashMap::new()),
            last_applied_idx: AtomicUsize::new(0),
            pending_results: TokioMutex::new(HashMap::new()),
            decided_notify: Arc::new(tokio::sync::Notify::new()),
            outgoing_notify: Arc::new(tokio::sync::Notify::new()),
        })
    }

    async fn run(self: Arc<Self>) {
        let peer_addr = self.config.peer_addr().expect("valid peer address");
        let client_addr = self.config.client_addr().expect("valid client address");

        info!("{}: listening for peers on {}", self.id, peer_addr);
        info!("{}: listening for clients on {}", self.id, client_addr);

        let peer_listener = TcpListener::bind(peer_addr).await.unwrap();
        let client_listener = TcpListener::bind(client_addr).await.unwrap();

        self.spawn_peer_connectors();

        // Peer accept loop.
        let server = self.clone();
        tokio::spawn(async move {
            loop {
                match peer_listener.accept().await {
                    Ok((stream, addr)) => {
                        info!("{}: incoming peer connection from {}", server.id, addr);
                        stream.set_nodelay(true).ok();
                        server.clone().start_peer_task(stream, None);
                    }
                    Err(e) => error!("peer accept error: {}", e),
                }
            }
        });

        // Client accept loop.
        let server = self.clone();
        tokio::spawn(async move {
            loop {
                match client_listener.accept().await {
                    Ok((stream, addr)) => {
                        info!("{}: incoming client connection from {}", server.id, addr);
                        stream.set_nodelay(true).ok();
                        server.clone().handle_client(stream);
                    }
                    Err(e) => error!("client accept error: {}", e),
                }
            }
        });

        // Health-check listener.
        if let Some(health_addr) = self.config.health_addr().expect("valid health address") {
            tokio::spawn(async move {
                let listener = TcpListener::bind(health_addr).await.unwrap();
                info!("healthcheck listening on {}", health_addr);
                loop {
                    match listener.accept().await {
                        Ok((stream, _)) => {
                            tokio::spawn(async move {
                                let mut framed = framed_bincode::<String, _>(stream);
                                let _ = framed.send("ok".to_string()).await;
                            });
                        }
                        Err(e) => warn!("health accept error: {}", e),
                    }
                }
            });
        }

        // Background task: apply newly decided log entries to the database and
        // store the results so client handlers can return responses promptly.
        let server = self.clone();
        tokio::spawn(async move {
            loop {
                let last = server.last_applied_idx.load(Ordering::Relaxed);
                let entries = {
                    let op = server.omnipaxos.lock().await;
                    op.read_decided_suffix(last).unwrap_or_default()
                };
                if entries.is_empty() {
                    // Wait until a client signals a new append, but poll
                    // periodically in case notifications are lost.
                    tokio::select! {
                        _ = server.decided_notify.notified() => {}
                        _ = tokio::time::sleep(Duration::from_micros(100)) => {}
                    }
                    continue;
                }
                let mut db = server.db.lock().await;
                let mut results = server.pending_results.lock().await;
                for (offset, entry) in entries.into_iter().enumerate() {
                    if let LogEntry::Decided(decided_cmd) = entry {
                        let result = db.execute(&decided_cmd.cmd).ok().unwrap_or(None);
                        results.insert((decided_cmd.client_id, decided_cmd.command_id), result);
                    }
                    server.last_applied_idx.store(last + offset + 1, Ordering::Relaxed);
                }
                // Wake any client handlers that may be waiting for these results.
                drop(results);
                drop(db);
                server.decided_notify.notify_waiters();
            }
        });

        // Background task: forward outgoing OmniPaxos messages as soon as
        // they are generated. Running in a dedicated task avoids deadlocking
        // the peer reader tasks on their own outbound channels.
        let server = self.clone();
        tokio::spawn(async move {
            loop {
                server.send_outgoing().await;
                // Wait for a signal that new messages are available, but also
                // poll periodically so heartbeats/election traffic is flushed.
                tokio::select! {
                    _ = server.outgoing_notify.notified() => {}
                    _ = tokio::time::sleep(Duration::from_micros(500)) => {}
                }
            }
        });

        // Main loop: drive OmniPaxos election/timeout logic.
        let mut tick = interval(Duration::from_millis(ELECTION_TICK_MS));
        loop {
            tick.tick().await;
            self.omnipaxos.lock().await.tick();
        }
    }

    /// Take all pending outgoing OmniPaxos messages and forward them to peers.
    async fn send_outgoing(&self) {
        let mut msg_buffer: Vec<Message<OmniPaxosCommand>> = Vec::new();
        self.omnipaxos.lock().await.take_outgoing_messages(&mut msg_buffer);
        for msg in msg_buffer.drain(..) {
            let to = msg.get_receiver();
            let tx = {
                let peers = self.peers.lock().unwrap();
                peers.get(&to).map(|p| p.tx.clone())
            };
            if let Some(tx) = tx {
                let _ = tx.send(msg).await;
            } else {
                warn!("{}: no connection to peer {}", self.id, to);
            }
        }
    }

    fn spawn_peer_connectors(self: &Arc<Self>) {
        let my_id = self.id;
        for (idx, addr_str) in self.config.peers.iter().enumerate() {
            // External config is 0-based; OmniPaxos internal ids are 1-based.
            let peer_id = idx as NodeId + 1;
            if peer_id <= my_id {
                continue;
            }
            let addr = addr_str.clone();
            let server = self.clone();
            tokio::spawn(async move {
                loop {
                    match TcpStream::connect(&addr).await {
                        Ok(stream) => {
                            info!("{}: connected to peer {} at {}", my_id, peer_id, addr);
                            stream.set_nodelay(true).ok();
                            server.start_peer_task(stream, Some(peer_id));
                            break;
                        }
                        Err(e) => {
                            warn!("{}: connect to peer {} failed: {}", my_id, peer_id, e);
                            tokio::time::sleep(Duration::from_millis(500)).await;
                        }
                    }
                }
            });
        }
    }

    fn start_peer_task(self: Arc<Self>, stream: TcpStream, known_id: Option<NodeId>) {
        let server = self.clone();
        tokio::spawn(async move {
            let mut framed: FramedBincode<Message<OmniPaxosCommand>, TcpStream> =
                framed_bincode(stream);
            let (tx, mut rx) = mpsc::channel::<Message<OmniPaxosCommand>>(1024);
            let mut peer_id: Option<NodeId> = known_id;

            if let Some(pid) = peer_id {
                server
                    .peers
                    .lock()
                    .unwrap()
                    .insert(pid, PeerConnection { tx: tx.clone() });
            }

            loop {
                tokio::select! {
                    result = framed.next() => {
                        match result {
                            Some(Ok(msg)) => {
                                let from = msg.get_sender();
                                if peer_id.is_none() {
                                    peer_id = Some(from);
                                    server.peers.lock().unwrap().insert(
                                        from,
                                        PeerConnection { tx: tx.clone() },
                                    );
                                }
                                server.omnipaxos.lock().await.handle_incoming(msg);
                                // Wake the dedicated outgoing forwarder; do not
                                // call send_outgoing() here to avoid blocking on
                                // our own outbound channel.
                                server.outgoing_notify.notify_waiters();
                            }
                            Some(Err(e)) => {
                                warn!("{}: peer read error: {}", server.id, e);
                                break;
                            }
                            None => break,
                        }
                    }
                    msg = rx.recv() => {
                        match msg {
                            Some(msg) => {
                                if let Err(e) = framed.send(msg).await {
                                    warn!("{}: peer write error: {}", server.id, e);
                                    break;
                                }
                            }
                            None => break,
                        }
                    }
                }
            }

            if let Some(pid) = peer_id {
                server.peers.lock().unwrap().remove(&pid);
                info!("{}: peer {} disconnected", server.id, pid);
            }
        });
    }

    fn handle_client(self: Arc<Self>, stream: TcpStream) {
        let client_id = {
            let mut next = self.next_client_id.lock().unwrap();
            let id = *next;
            *next += 1;
            id
        };
        tokio::spawn(async move {
            let (read_half, write_half) = stream.into_split();
            let mut reader = framed_bincode_read::<ClientRequest, _>(read_half);
            let mut writer = framed_bincode_write::<ClientResponse, _>(write_half);

            while let Some(result) = reader.next().await {
                match result {
                    Ok(request) => {
                        let response = self.handle_client_request(client_id, request).await;
                        if let Err(e) = writer.send(response).await {
                            warn!("{}: client {} send error: {}", self.id, client_id, e);
                            break;
                        }
                    }
                    Err(e) => {
                        warn!("{}: client {} read error: {}", self.id, client_id, e);
                        break;
                    }
                }
            }
            debug!("{}: client {} disconnected", self.id, client_id);
        });
    }

    async fn handle_client_request(
        &self,
        client_id: ClientId,
        request: ClientRequest,
    ) -> ClientResponse {
        match request {
            ClientRequest::Ping => ClientResponse::Pong,
            ClientRequest::Command { id: command_id, cmd } => {
                let op = OmniPaxosCommand::new(client_id, command_id, cmd.clone());
                let mut omnipaxos = self.omnipaxos.lock().await;
                match omnipaxos.get_current_leader() {
                    Some((leader_id, true)) if leader_id == self.id => {
                        if let Err(e) = omnipaxos.append(op) {
                            return ClientResponse::BadCommand {
                                id: command_id,
                                reason: format!("append failed: {:?}", e),
                            };
                        }
                        drop(omnipaxos);
                        // Wake the background applier and the outgoing
                        // forwarder so the command is replicated immediately.
                        self.decided_notify.notify_waiters();
                        self.outgoing_notify.notify_waiters();
                        self.wait_for_decision(client_id, command_id, cmd).await
                    }
                    Some((leader_id, _)) => {
                        let external_leader_id = leader_id.saturating_sub(1);
                        let leader_addr = self
                            .config
                            .peers
                            .get(external_leader_id as usize)
                            .cloned()
                            .unwrap_or_default();
                        ClientResponse::NotLeader {
                            leader_id: external_leader_id,
                            leader_addr,
                        }
                    }
                    None => ClientResponse::NotLeader {
                        leader_id: 0,
                        leader_addr: String::new(),
                    },
                }
            }
        }
    }

    async fn wait_for_decision(
        &self,
        client_id: ClientId,
        command_id: CommandId,
        cmd: Command,
    ) -> ClientResponse {
        loop {
            {
                let mut results = self.pending_results.lock().await;
                if let Some(result) = results.remove(&(client_id, command_id)) {
                    return match cmd {
                        Command::Get { .. } => ClientResponse::Value {
                            id: command_id,
                            value: result,
                        },
                        _ => ClientResponse::Ok { id: command_id },
                    };
                }
            }
            // Wait until the background applier signals new results, with a
            // short timeout to avoid missing a signal delivered before we
            // started waiting.
            tokio::select! {
                _ = self.decided_notify.notified() => {}
                _ = tokio::time::sleep(Duration::from_micros(100)) => {}
            }
        }
    }
}
