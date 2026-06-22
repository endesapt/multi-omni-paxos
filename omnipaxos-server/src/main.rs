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
    net::SocketAddr,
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
const OUTGOING_INTERVAL_MS: u64 = 10;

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

        // Main loop: tick, forward outgoing messages.
        let mut tick = interval(Duration::from_millis(ELECTION_TICK_MS));
        let mut outgoing = interval(Duration::from_millis(OUTGOING_INTERVAL_MS));
        let mut msg_buffer: Vec<Message<OmniPaxosCommand>> = Vec::new();

        loop {
            tokio::select! {
                _ = tick.tick() => {
                    self.omnipaxos.lock().await.tick();
                }
                _ = outgoing.tick() => {
                    self.omnipaxos.lock().await.take_outgoing_messages(&mut msg_buffer);
                    for msg in msg_buffer.drain(..) {
                        let to = msg.get_receiver();
                        let peers = self.peers.lock().unwrap();
                        if let Some(peer) = peers.get(&to) {
                            let _ = peer.tx.send(msg).await;
                        } else {
                            warn!("{}: no connection to peer {}", self.id, to);
                        }
                    }
                }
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
                let socket_addr: SocketAddr = addr.parse().unwrap();
                loop {
                    match TcpStream::connect(socket_addr).await {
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
        _cmd: Command,
    ) -> ClientResponse {
        loop {
            let decided = self.omnipaxos.lock().await.get_decided_idx();
            let entries = self
                .omnipaxos
                .lock()
                .await
                .read_decided_suffix(0)
                .unwrap_or_default();
            for entry in entries {
                if let LogEntry::Decided(decided_cmd) = entry {
                    if decided_cmd.client_id == client_id
                        && decided_cmd.command_id == command_id
                    {
                        let result = self
                            .db
                            .lock()
                            .await
                            .execute(&decided_cmd.cmd)
                            .ok()
                            .unwrap_or(None);
                        return match decided_cmd.cmd {
                            Command::Get { .. } => ClientResponse::Value {
                                id: command_id,
                                value: result,
                            },
                            _ => ClientResponse::Ok { id: command_id },
                        };
                    }
                }
            }
            // Safety: avoid busy-wait if the log is empty.
            if decided == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            } else {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    }
}
