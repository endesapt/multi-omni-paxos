mod client_manager;
mod multipaxos;
mod paxos_log;
mod peer_transport;

use clap::Parser;
use client_manager::{ClientManager, PeerManager};
use common::{framed_bincode, MemKVStore, ServerConfig};
use futures::SinkExt;
use log::{error, info, warn};
use multipaxos::MultiPaxos;
use peer_transport::{Message, TcpLink};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Mutex as TokioMutex};

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[arg(short, long)]
    config: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    env_logger::init();
    let args = Args::parse();
    let server_config = ServerConfig::from_file(args.config)?;

    let peer_addr = server_config.peer_addr()?;
    let client_addr = server_config.client_addr()?;

    info!("{}: listening for peers on {}", server_config.id, peer_addr);
    info!(
        "{}: listening for clients on {}",
        server_config.id, client_addr
    );

    let peer_listener = TcpListener::bind(peer_addr).await?;
    let client_listener = TcpListener::bind(client_addr).await?;

    let log = paxos_log::Log::new(Box::new(MemKVStore::new()));

    // Build a JSON config blob compatible with the original MultiPaxos implementation.
    let mut config_json = serde_json::Map::new();
    config_json.insert("id".to_string(), serde_json::json!(server_config.id as i64));
    config_json.insert("commit_interval".to_string(), serde_json::json!(300));
    config_json.insert(
        "peers".to_string(),
        serde_json::json!(server_config.peers.clone()),
    );
    config_json.insert(
        "num_peers".to_string(),
        serde_json::json!(server_config.peers.len() as i64),
    );
    let config_value = serde_json::Value::Object(config_json);

    let channels = Arc::new(TokioMutex::new(HashMap::<u64, mpsc::Sender<String>>::new()));
    let multi_paxos = Arc::new(MultiPaxos::new(
        log.clone(),
        &config_value,
        Vec::new(),
        channels.clone(),
    ));
    let mp_handle = multi_paxos.start();

    let client_manager = ClientManager::new(
        server_config.id as i64,
        server_config.peers.len() as i64,
    );

    client_manager.start_executor(log.clone());

    // Global request channel for peer RPC requests received on any link.
    let (request_tx, request_rx) = mpsc::unbounded_channel::<Message>();

    let peer_manager = PeerManager::new(multi_paxos.clone(), channels.clone(), request_tx.clone());
    peer_manager.spawn_request_handler(request_rx);

    // Start accepting incoming peer/client connections immediately.
    let peer_manager_clone = peer_manager.clone();
    tokio::spawn(async move {
        loop {
            match peer_listener.accept().await {
                Ok((stream, addr)) => {
                    info!("incoming peer connection from {}", addr);
                    peer_manager_clone.start(stream);
                }
                Err(e) => error!("peer accept error: {}", e),
            }
        }
    });

    let client_manager_clone = client_manager.clone();
    let multi_paxos_for_clients = multi_paxos.clone();
    tokio::spawn(async move {
        loop {
            match client_listener.accept().await {
                Ok((stream, addr)) => {
                    info!("incoming client connection from {}", addr);
                    client_manager_clone.start_client(stream, multi_paxos_for_clients.clone());
                }
                Err(e) => error!("client accept error: {}", e),
            }
        }
    });

    // Connect only to peers with a lower id. Higher-id peers will connect to us.
    let my_id = server_config.id as i64;
    for (idx, addr) in server_config.peers.iter().enumerate() {
        let peer_id = idx as i64;
        if peer_id == my_id || peer_id > my_id {
            continue;
        }
        let addr = addr.clone();
        let channels = channels.clone();
        let request_tx = request_tx.clone();
        let multi_paxos = multi_paxos.clone();
        tokio::spawn(async move {
            let link = connect_peer_link(&addr, channels, request_tx).await;
            multi_paxos.add_peer(peer_id, Arc::new(link));
        });
    }

    // Health-check stub.
    if let Some(health_addr) = server_config.health_addr()? {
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

    tokio::signal::ctrl_c().await?;
    paxos_log::Log::stop(&log);
    multi_paxos.stop(mp_handle).await;
    Ok(())
}

async fn connect_peer_link(
    addr: &str,
    channels: Arc<TokioMutex<HashMap<u64, mpsc::Sender<String>>>>,
    request_tx: mpsc::UnboundedSender<Message>,
) -> TcpLink {
    loop {
        match TcpStream::connect(addr).await {
            Ok(stream) => {
                stream.set_nodelay(true).ok();
                return TcpLink::new(stream, channels, request_tx);
            }
            Err(e) => {
                warn!("connect to peer {} failed: {}", addr, e);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
}
