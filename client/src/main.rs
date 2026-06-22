use clap::{Parser, Subcommand};
use common::{
    framed_bincode_read, framed_bincode_write, ClientConfig, ClientRequest, ClientResponse,
    Command,
};
use futures::{SinkExt, StreamExt};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::TcpStream;

const MAX_REDIRECTS: usize = 5;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[arg(short, long)]
    config: String,

    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand, Debug)]
enum Cmd {
    Ping,
    Get { key: String },
    Put { key: String, value: String },
    Del { key: String },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    env_logger::init();
    let args = Args::parse();
    let cfg = ClientConfig::from_file(args.config)?;

    let request = match args.command {
        Cmd::Ping => ClientRequest::Ping,
        Cmd::Get { key } => ClientRequest::Command {
            id: 0,
            cmd: Command::get(key),
        },
        Cmd::Put { key, value } => ClientRequest::Command {
            id: 0,
            cmd: Command::put(key, value),
        },
        Cmd::Del { key } => ClientRequest::Command {
            id: 0,
            cmd: Command::del(key),
        },
    };

    let mut server_idx = 0;
    for _ in 0..MAX_REDIRECTS {
        let addr: SocketAddr = cfg.servers[server_idx].parse()?;
        match send_request(addr, request.clone()).await {
            Ok(ClientResponse::NotLeader { leader_id, .. }) => {
                let new_idx = leader_id as usize;
                if new_idx >= cfg.servers.len() {
                    anyhow::bail!("server returned invalid leader id {}", leader_id);
                }
                if new_idx == server_idx {
                    anyhow::bail!("redirect loop to same server");
                }
                server_idx = new_idx;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok(response) => {
                print_response(&response);
                return Ok(());
            }
            Err(e) => {
                eprintln!("error contacting {}: {}", cfg.servers[server_idx], e);
                server_idx = (server_idx + 1) % cfg.servers.len();
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }

    anyhow::bail!("too many redirects / retries")
}

async fn send_request(addr: SocketAddr, request: ClientRequest) -> anyhow::Result<ClientResponse> {
    let stream = TcpStream::connect(addr).await?;
    stream.set_nodelay(true)?;
    let (read_half, write_half) = stream.into_split();
    let mut reader = framed_bincode_read::<ClientResponse, _>(read_half);
    let mut writer = framed_bincode_write::<ClientRequest, _>(write_half);

    writer.send(request).await?;
    match reader.next().await {
        Some(Ok(response)) => Ok(response),
        Some(Err(e)) => Err(anyhow::anyhow!("decode error: {}", e)),
        None => Err(anyhow::anyhow!("connection closed")),
    }
}

fn print_response(response: &ClientResponse) {
    match response {
        ClientResponse::Pong => println!("pong"),
        ClientResponse::Ok { .. } => println!("ok"),
        ClientResponse::Value { value, .. } => match value {
            Some(v) => println!("{}", v),
            None => println!("(not found)"),
        },
        ClientResponse::NotLeader { leader_id, leader_addr } => {
            eprintln!("not leader, redirect to {} at {}", leader_id, leader_addr);
        }
        ClientResponse::BadCommand { reason, .. } => {
            eprintln!("bad command: {}", reason);
        }
    }
}
