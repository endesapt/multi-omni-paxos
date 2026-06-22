use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::path::Path;

/// Identifier of a cluster node.
pub type NodeId = u64;

/// Identifier of a client connection/session.
pub type ClientId = u64;

/// Health-check / observability settings.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HealthConfig {
    /// Whether to enable a simple TCP health-check listener.
    pub enabled: bool,
    /// Port offset (relative to the peer port) for the health-check endpoint.
    pub port_offset: u16,
}

impl Default for HealthConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            port_offset: 200,
        }
    }
}

/// Configuration shared by all server implementations.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ServerConfig {
    pub id: NodeId,
    pub peers: Vec<String>,
    /// Port offset added to the peer port to obtain the client-facing port.
    pub client_port_offset: u16,
    pub health: HealthConfig,
}

impl ServerConfig {
    pub fn from_file<P: AsRef<Path>>(path: P) -> anyhow::Result<Self> {
        let contents = std::fs::read_to_string(path)?;
        let cfg: Self = serde_json::from_str(&contents)?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn peer_addr(&self) -> anyhow::Result<SocketAddr> {
        Ok(self.peers[self.id as usize].parse()?)
    }

    pub fn client_addr(&self) -> anyhow::Result<SocketAddr> {
        let peer: SocketAddr = self.peer_addr()?;
        let port = peer.port().checked_add(self.client_port_offset)
            .ok_or_else(|| anyhow::anyhow!("client port overflow"))?;
        let mut addr = peer;
        addr.set_port(port);
        Ok(addr)
    }

    pub fn health_addr(&self) -> anyhow::Result<Option<SocketAddr>> {
        if !self.health.enabled {
            return Ok(None);
        }
        let peer: SocketAddr = self.peer_addr()?;
        let port = peer.port().checked_add(self.health.port_offset)
            .ok_or_else(|| anyhow::anyhow!("health port overflow"))?;
        let mut addr = peer;
        addr.set_port(port);
        Ok(Some(addr))
    }

    fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            (self.id as usize) < self.peers.len(),
            "server id {} out of range for {} peers",
            self.id,
            self.peers.len()
        );
        for (i, p) in self.peers.iter().enumerate() {
            let _: SocketAddr = p.parse()
                .map_err(|e| anyhow::anyhow!("invalid peer address #{} '{}': {}", i, p, e))?;
        }
        Ok(())
    }
}

/// Configuration used by the CLI client.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ClientConfig {
    pub servers: Vec<String>,
}

impl ClientConfig {
    pub fn from_file<P: AsRef<Path>>(path: P) -> anyhow::Result<Self> {
        let contents = std::fs::read_to_string(path)?;
        let cfg: Self = serde_json::from_str(&contents)?;
        Ok(cfg)
    }
}
