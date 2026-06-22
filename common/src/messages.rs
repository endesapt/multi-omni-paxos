use crate::command::{Command, CommandId};
use crate::config::NodeId;
use serde::{Deserialize, Serialize};

/// Request sent by a client to a server.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ClientRequest {
    /// Simple health / liveness check.
    Ping,
    /// Replicated state-machine command.
    Command { id: CommandId, cmd: Command },
}

/// Response sent by a server to a client.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ClientResponse {
    /// Pong reply to a ping.
    Pong,
    /// Write command (put/del) was replicated and executed.
    Ok { id: CommandId },
    /// Result of a read command.
    Value { id: CommandId, value: Option<String> },
    /// This server is not the leader; client should retry at the given leader.
    NotLeader {
        leader_id: NodeId,
        leader_addr: String,
    },
    /// The request was malformed or could not be parsed.
    BadCommand { id: CommandId, reason: String },
}
