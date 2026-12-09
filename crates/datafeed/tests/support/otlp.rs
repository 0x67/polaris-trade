//! A local OTLP/HTTP collector that keeps the path and body of every request.

use std::{
    io::{BufRead, BufReader, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{Arc, Mutex, PoisonError},
    thread,
};

/// The path a request was sent to, and its body.
type Request = (String, Vec<u8>);

/// Listens on `127.0.0.1` and answers every request with an empty 200. The
/// listener thread runs until the test process exits.
pub struct Collector {
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<Request>>>,
}

impl Collector {
    pub fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind collector");
        let addr = listener.local_addr().expect("collector address");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let kept = Arc::clone(&requests);
        thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let kept = Arc::clone(&kept);
                thread::spawn(move || serve(stream, &kept));
            }
        });
        Self { addr, requests }
    }

    /// Base URL for an OTLP/HTTP exporter, which appends the signal path.
    pub fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// Bodies of the requests sent to `path`, in arrival order.
    pub fn bodies(&self, path: &str) -> Vec<Vec<u8>> {
        self.requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|(sent_to, _)| sent_to == path)
            .map(|(_, body)| body.clone())
            .collect()
    }
}

/// Whether `body` holds `text` anywhere. Protobuf stores strings as raw bytes,
/// so a metric name or log message shows up unchanged.
pub fn holds(body: &[u8], text: &str) -> bool {
    body.windows(text.len())
        .any(|window| window == text.as_bytes())
}

// HTTP/1.1 keeps the connection open, so requests follow one another on it
// until the exporter closes it
fn serve(stream: TcpStream, kept: &Mutex<Vec<Request>>) {
    let mut reader = BufReader::new(stream.try_clone().expect("clone collector stream"));
    let mut writer = stream;
    while let Some(request) = read_request(&mut reader) {
        kept.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request);
        let answered = writer.write_all(
            b"HTTP/1.1 200 OK\r\ncontent-type: application/x-protobuf\r\ncontent-length: 0\r\n\r\n",
        );
        if answered.is_err() {
            return;
        }
    }
}

/// One request off the connection, or `None` once the client has closed it.
fn read_request(reader: &mut impl BufRead) -> Option<Request> {
    let mut line = String::new();
    if reader.read_line(&mut line).ok()? == 0 {
        return None;
    }
    let path = line.split_whitespace().nth(1)?.to_owned();

    let mut length = 0;
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header).ok()? == 0 {
            return None;
        }
        let header = header.trim_end();
        if header.is_empty() {
            break;
        }
        if let Some((name, value)) = header.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().ok()?;
        }
    }

    let mut body = vec![0; length];
    reader.read_exact(&mut body).ok()?;
    Some((path, body))
}
