use common::transport::{framed_bincode, FramedBincode};
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::mpsc;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum MessageType {
    PrepareRequest = 1,
    PrepareResponse,
    AcceptRequest,
    AcceptResponse,
    CommitRequest,
    CommitResponse,
}

/// Envelope used for all peer RPC messages.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Message {
    pub r#type: u8,
    pub channel_id: u64,
    pub sender: i64,
    pub msg: String,
}

/// A bidirectional link to a peer. It sends requests/responses over a single
/// framed stream and routes incoming messages either to the response channel map
/// (if the channel_id is known) or to the request handler (for new requests).
#[derive(Clone)]
pub struct TcpLink {
    request_sender: mpsc::UnboundedSender<Message>,
}

impl TcpLink {
    pub fn new<IO>(
        stream: IO,
        channels: Arc<tokio::sync::Mutex<HashMap<u64, mpsc::Sender<String>>>>,
        request_tx: mpsc::UnboundedSender<Message>,
    ) -> Self
    where
        IO: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        let mut framed: FramedBincode<Message, IO> = framed_bincode(stream);
        let (request_sender, mut request_recv) = mpsc::unbounded_channel::<Message>();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    result = framed.next() => {
                        match result {
                            Some(Ok(message)) => {
                                let channels = channels.lock().await;
                                if let Some(response_send) = channels.get(&message.channel_id) {
                                    let _ = response_send.send(message.msg).await;
                                } else {
                                    let _ = request_tx.send(message);
                                }
                            }
                            Some(Err(e)) => {
                                log::warn!("peer read error: {}", e);
                                break;
                            }
                            None => break,
                        }
                    }
                    msg = request_recv.recv() => {
                        match msg {
                            Some(msg) => {
                                if let Err(e) = framed.send(msg).await {
                                    log::warn!("peer write error: {}", e);
                                    break;
                                }
                            }
                            None => break,
                        }
                    }
                }
            }
        });

        Self { request_sender }
    }

    pub fn send(&self, msg_type: MessageType, channel_id: u64, sender: i64, msg: String) {
        let request = Message {
            r#type: msg_type as u8,
            channel_id,
            sender,
            msg,
        };
        self.request_sender
            .send(request)
            .expect("cannot send request via channel");
    }
}
