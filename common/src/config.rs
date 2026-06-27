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

    /// Parse a peer address of the form `host:port` and return the port.
    /// The host may be an IP address or a DNS name.
    fn parse_peer_addr(s: &str) -> anyhow::Result<u16> {
        let Some((_, port_str)) = s.rsplit_once(':') else {
            anyhow::bail!("invalid peer address '{}': missing port", s);
        };
        // Support IPv6 literals by trimming brackets from the port side.
        let port_str = port_str.split(']').next().unwrap_or(port_str);
        let port: u16 = port_str
            .parse()
            .map_err(|e| anyhow::anyhow!("invalid port in peer address '{}': {}", s, e))?;
        Ok(port)
    }

    /// Address this server should bind to for peer, client, and health ports.
    /// Always binds on 0.0.0.0 using the port extracted from `peers[id]`.
    pub fn peer_addr(&self) -> anyhow::Result<SocketAddr> {
        let port = Self::parse_peer_addr(&self.peers[self.id as usize])?;
        Ok(format!("0.0.0.0:{}", port).parse()?)
    }

    pub fn client_addr(&self) -> anyhow::Result<SocketAddr> {
        let peer_port = Self::parse_peer_addr(&self.peers[self.id as usize])?;
        let port = peer_port
            .checked_add(self.client_port_offset)
            .ok_or_else(|| anyhow::anyhow!("client port overflow"))?;
        Ok(format!("0.0.0.0:{}", port).parse()?)
    }

    pub fn health_addr(&self) -> anyhow::Result<Option<SocketAddr>> {
        if !self.health.enabled {
            return Ok(None);
        }
        let peer_port = Self::parse_peer_addr(&self.peers[self.id as usize])?;
        let port = peer_port
            .checked_add(self.health.port_offset)
            .ok_or_else(|| anyhow::anyhow!("health port overflow"))?;
        Ok(Some(format!("0.0.0.0:{}", port).parse()?))
    }

    fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            (self.id as usize) < self.peers.len(),
            "server id {} out of range for {} peers",
            self.id,
            self.peers.len()
        );
        for (i, p) in self.peers.iter().enumerate() {
            Self::parse_peer_addr(p)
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
