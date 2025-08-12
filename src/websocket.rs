use crate::database::TradeData;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{accept_async, tungstenite::Error};
use rocksdb::DB;
use log::{info, error};
use std::fmt;

pub type Users = Arc<RwLock<HashMap<String, mpsc::UnboundedSender<Message>>>>;

#[derive(Serialize, Deserialize, Debug)]
struct WebSocketMessage {
    r#type: String,
    data: Option<TradeData>,
}

#[derive(Debug)]
pub enum WebsocketError {
    IoError(std::io::Error),
    WebsocketError(Error),
    JsonError(serde_json::Error),
    ChannelError(String),
}

impl fmt::Display for WebsocketError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            WebsocketError::IoError(e) => write!(f, "IO error: {}", e),
            WebsocketError::WebsocketError(e) => write!(f, "WebSocket error: {}", e),
            WebsocketError::JsonError(e) => write!(f, "JSON error: {}", e),
            WebsocketError::ChannelError(e) => write!(f, "Channel error: {}", e),
        }
    }
}

impl std::error::Error for WebsocketError {}

impl From<std::io::Error> for WebsocketError {
    fn from(err: std::io::Error) -> WebsocketError {
        WebsocketError::IoError(err)
    }
}

impl From<Error> for WebsocketError {
    fn from(err: Error) -> WebsocketError {
        WebsocketError::WebsocketError(err)
    }
}

impl From<serde_json::Error> for WebsocketError {
    fn from(err: serde_json::Error) -> WebsocketError {
        WebsocketError::JsonError(err)
    }
}

pub async fn start_websocket_server(
    addr: String,
    _db: Arc<DB>,
    _whitelist: HashSet<String>,
    users: Users,
) -> Result<(), WebsocketError> {
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    info!("WebSocket server listening on: {}", addr);
    
    loop {
        let (stream, _) = listener.accept().await?;
        let users_clone = users.clone();
        
        tokio::spawn(async move {
            if let Err(e) = handle_connection(stream, users_clone).await {
                error!("Error handling WebSocket connection: {}", e);
            }
        });
    }
}

async fn handle_connection(
    stream: tokio::net::TcpStream,
    users: Users,
) -> Result<(), WebsocketError> {
    let ws_stream = accept_async(stream).await?;
    let (mut ws_sender, mut ws_receiver) = ws_stream.split();
    
    // Create a channel for sending messages to this client
    let (tx, mut rx) = mpsc::unbounded_channel();
    
    // For simplicity, we'll use a placeholder user ID
    // In a real implementation, you'd authenticate the user
    let user_id = "anonymous".to_string();
    
    // Add this user to the users map
    users.write().await.insert(user_id.clone(), tx.clone());
    
    // Clone tx for the receiver task
    let tx_clone = tx.clone();
    
    // Task to send messages to the client
    let send_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if let Err(e) = ws_sender.send(msg).await {
                error!("Error sending message: {}", e);
                break;
            }
        }
    });
    
    // Task to receive messages from the client
    let recv_task = tokio::spawn(async move {
        while let Some(msg) = ws_receiver.next().await {
            match msg {
                Ok(Message::Text(text)) => {
                    // Handle text messages (e.g., subscription requests)
                    info!("Received text message: {}", text);
                    
                    // For now, just echo back
                    if let Err(e) = tx_clone.send(Message::Text(text)) {
                        error!("Error sending message back: {}", e);
                        break;
                    }
                }
                Ok(Message::Close(_)) => {
                    info!("WebSocket connection closed");
                    break;
                }
                Ok(_) => {
                    // Ignore other message types
                }
                Err(Error::ConnectionClosed) => {
                    info!("WebSocket connection closed");
                    break;
                }
                Err(e) => {
                    error!("Error receiving message: {}", e);
                    break;
                }
            }
        }
    });
    
    // Wait for either task to complete
    tokio::select! {
        _ = send_task => {
            info!("Send task completed");
        }
        _ = recv_task => {
            info!("Receive task completed");
        }
    }
    
    // Remove user from the users map
    users.write().await.remove(&user_id);
    
    Ok(())
}

// Function to broadcast trade data to all connected clients
pub async fn broadcast_trade_data(
    users: Users,
    trade_data: TradeData,
) -> Result<(), WebsocketError> {
    let message = WebSocketMessage {
        r#type: "trade".to_string(),
        data: Some(trade_data),
    };
    
    let json_message = serde_json::to_string(&message)?;
    
    let users_read = users.read().await;
    for (_, tx) in users_read.iter() {
        if let Err(e) = tx.send(Message::Text(json_message.clone())) {
            error!("Error broadcasting message: {}", e);
        }
    }
    
    Ok(())
}