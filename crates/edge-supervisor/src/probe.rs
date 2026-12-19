//! A minimal HTTP health probe for the supervised children; no HTTP client
//! dependency, the children answer a plain GET with 200.

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Where and what to probe.
#[derive(Debug, Clone)]
pub struct HealthProbe {
    pub host: String,
    pub port: u16,
    pub path: String,
}

impl HealthProbe {
    pub fn loopback(port: u16, path: impl Into<String>) -> HealthProbe {
        HealthProbe {
            host: "127.0.0.1".to_string(),
            port,
            path: path.into(),
        }
    }

    /// One probe run, bounded by `timeout`.
    pub async fn check(&self, timeout: Duration) -> Result<(), String> {
        let fut = self.check_once();
        match tokio::time::timeout(timeout, fut).await {
            Ok(result) => result,
            Err(_) => Err(format!(
                "health probe to {}:{} timed out",
                self.host, self.port
            )),
        }
    }

    async fn check_once(&self) -> Result<(), String> {
        let mut stream = TcpStream::connect((self.host.as_str(), self.port))
            .await
            .map_err(|e| format!("health probe connect to {}:{} failed: {e}", self.host, self.port))?;
        let request = format!(
            "GET {} HTTP/1.1\r\nHost: {}:{}\r\nConnection: close\r\n\r\n",
            self.path, self.host, self.port
        );
        stream
            .write_all(request.as_bytes())
            .await
            .map_err(|e| format!("health probe write failed: {e}"))?;
        let mut buf = [0u8; 256];
        let n = stream
            .read(&mut buf)
            .await
            .map_err(|e| format!("health probe read failed: {e}"))?;
        let head = String::from_utf8_lossy(&buf[..n]);
        let status = head
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse::<u16>().ok())
            .ok_or_else(|| format!("health probe got an unparseable status line: {head:?}"))?;
        if status == 200 {
            Ok(())
        } else {
            Err(format!("health probe answered {status}, expected 200"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_200_answer_passes_and_other_codes_fail() {
        let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (mut sock, _) = match server.accept().await {
                    Ok(v) => v,
                    Err(_) => return,
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 512];
                    let _ = sock.read(&mut buf).await;
                    let request = String::from_utf8_lossy(&buf);
                    let status = if request.starts_with("GET /healthz ") {
                        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"
                    } else {
                        "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n"
                    };
                    let _ = sock.write_all(status.as_bytes()).await;
                });
            }
        });

        let ok = HealthProbe::loopback(addr.port(), "/healthz");
        assert!(ok.check(Duration::from_secs(2)).await.is_ok());

        let bad = HealthProbe::loopback(addr.port(), "/other");
        assert!(bad.check(Duration::from_secs(2)).await.is_err());
    }

    #[tokio::test]
    async fn a_closed_port_times_out_as_a_failure() {
        let probe = HealthProbe::loopback(1, "/healthz");
        assert!(probe.check(Duration::from_millis(300)).await.is_err());
    }
}
