#![allow(
    dead_code,
    reason = "Shared by opt-in wire acceptance and the transport benchmark"
)]

use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

type Capture = Arc<Mutex<Option<Vec<u8>>>>;

/// A single-connection TCP relay. Counting includes TLS/TDS framing, not TCP/IP
/// headers. Client capture is disabled at login so credentials are never saved.
pub struct Traffic {
    pub port: u16,
    sent: Arc<AtomicU64>,
    requests: Capture,
    replies: Capture,
    task: JoinHandle<io::Result<()>>,
}

impl Traffic {
    pub async fn start(host: String, port: u16) -> io::Result<Self> {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let local_port = listener.local_addr()?.port();
        let sent = Arc::new(AtomicU64::new(0));
        let requests: Capture = Arc::new(Mutex::new(None));
        let replies: Capture = Arc::new(Mutex::new(None));
        let counter = sent.clone();
        let outgoing = requests.clone();
        let incoming = replies.clone();
        let task = tokio::spawn(async move {
            let (client, _) = listener.accept().await?;
            let server = TcpStream::connect((host.as_str(), port)).await?;
            client.set_nodelay(true)?;
            server.set_nodelay(true)?;
            let (client_read, client_write) = client.into_split();
            let (server_read, server_write) = server.into_split();
            tokio::try_join!(
                forward(client_read, server_write, Some(counter), outgoing),
                forward(server_read, client_write, None, incoming),
            )?;
            Ok(())
        });
        Ok(Self {
            port: local_port,
            sent,
            requests,
            replies,
            task,
        })
    }

    pub fn bytes_sent(&self) -> u64 {
        self.sent.load(Ordering::SeqCst)
    }

    pub fn start_capture(&self) {
        *self.requests.lock().expect("capture lock") = Some(Vec::new());
        *self.replies.lock().expect("capture lock") = Some(Vec::new());
    }

    pub fn finish_capture(&self) -> (Vec<u8>, Vec<u8>) {
        (
            self.requests
                .lock()
                .expect("capture lock")
                .take()
                .expect("capture started"),
            self.replies
                .lock()
                .expect("capture lock")
                .take()
                .expect("capture started"),
        )
    }

    pub async fn finish(self) -> io::Result<()> {
        self.task.abort();
        match self.task.await {
            Err(error) if error.is_cancelled() => Ok(()),
            Err(error) => Err(io::Error::other(error)),
            Ok(result) => result,
        }
    }
}

async fn forward(
    mut reader: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin,
    counter: Option<Arc<AtomicU64>>,
    capture: Capture,
) -> io::Result<()> {
    let mut buffer = [0_u8; 16384];
    loop {
        let count = reader.read(&mut buffer).await?;
        if count == 0 {
            return writer.shutdown().await;
        }
        let chunk = buffer
            .get(..count)
            .expect("read cannot exceed buffer capacity");
        if let Some(counter) = &counter {
            counter.fetch_add(count as u64, Ordering::SeqCst);
        }
        {
            let mut capture = capture
                .lock()
                .map_err(|error| io::Error::other(error.to_string()))?;
            if let Some(bytes) = capture.as_mut() {
                if bytes.len() + count > 2 * 1024 * 1024 {
                    return Err(io::Error::other("test traffic capture exceeds 2 MiB"));
                }
                bytes.extend_from_slice(chunk);
            }
        }
        writer.write_all(chunk).await?;
    }
}

pub fn tds_messages(wire: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let mut messages = Vec::new();
    let mut current = Vec::new();
    let mut offset = 0;
    while offset < wire.len() {
        let header: &[u8; 8] = wire
            .get(offset..offset + 8)
            .expect("complete TDS header")
            .try_into()
            .expect("eight-byte header");
        assert!(
            matches!(header[0], 1 | 3 | 4 | 7),
            "capture is not plaintext TDS: {header:02x?}"
        );
        let length = usize::from(u16::from_be_bytes([header[2], header[3]]));
        assert!(length >= 8);
        current.extend_from_slice(
            wire.get(offset + 8..offset + length)
                .expect("complete TDS packet"),
        );
        if header[1] & 1 != 0 {
            messages.push((header[0], std::mem::take(&mut current)));
        }
        offset += length;
    }
    assert!(current.is_empty(), "incomplete TDS message");
    messages
}
