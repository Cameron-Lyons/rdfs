use anyhow::Result;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::RwLock;
use tokio::net::TcpSocket;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Channel, Endpoint};

/// Binds a TCP listener for a gRPC server and returns it with the bound
/// address. Port 0 requests an ephemeral port, and the returned address
/// contains the assigned port. Sets `SO_REUSEADDR` so a restarted node can
/// rebind its address while connections from its previous run drain.
pub fn bind_server(addr: &str) -> Result<(TcpIncoming, String)> {
    let addr: SocketAddr = addr.parse()?;
    let socket = if addr.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    socket.set_reuseaddr(true)?;
    socket.bind(addr)?;
    let listener = socket.listen(1024)?;
    let local_addr = listener.local_addr()?.to_string();
    let incoming = TcpIncoming::from(listener).with_nodelay(Some(true));
    Ok((incoming, local_addr))
}

/// Cache of lazily connected gRPC channels keyed by `host:port`.
///
/// A tonic [`Channel`] multiplexes concurrent requests over one HTTP/2
/// connection and reconnects after transport failures. Caching one channel
/// per peer avoids a TCP and HTTP/2 handshake on every RPC. Channels connect
/// lazily, so dialing failures return `UNAVAILABLE` on the request that
/// triggers them, and the next request retries the connection.
#[derive(Default)]
pub struct ChannelCache {
    channels: RwLock<HashMap<String, Channel>>,
}

impl ChannelCache {
    pub fn get(&self, addr: &str) -> Result<Channel> {
        {
            let channels = self.channels.read().expect("channel cache lock poisoned");
            if let Some(channel) = channels.get(addr) {
                return Ok(channel.clone());
            }
        }
        let endpoint = Endpoint::from_shared(format!("http://{addr}"))?;
        let mut channels = self.channels.write().expect("channel cache lock poisoned");
        Ok(channels
            .entry(addr.to_string())
            .or_insert_with(|| endpoint.connect_lazy())
            .clone())
    }
}

pub(crate) fn status_leader_hint(status: &tonic::Status) -> Option<String> {
    status
        .message()
        .strip_prefix("leader=")
        .map(str::trim)
        .filter(|msg| !msg.is_empty())
        .map(str::to_string)
}
