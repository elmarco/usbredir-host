use std::env;
use std::process;

use nusb::MaybeFuture;
use tokio::net::TcpListener;

use usbredir_host::{HostConfig, UsbredirHost};

#[tokio::main]
async fn main() {
    let args: Vec<String> = env::args().collect();

    if args.len() < 3 {
        eprintln!("Usage: {} <vendor_id>:<product_id> <port>", args[0]);
        eprintln!("Example: {} 1234:5678 4000", args[0]);
        process::exit(1);
    }

    let (vid, pid) = parse_vid_pid(&args[1]).unwrap_or_else(|| {
        eprintln!("Invalid vendor:product format: {}", args[1]);
        process::exit(1);
    });

    let port: u16 = args[2].parse().unwrap_or_else(|_| {
        eprintln!("Invalid port: {}", args[2]);
        process::exit(1);
    });

    let device_info = nusb::list_devices()
        .wait()
        .expect("failed to list USB devices")
        .find(|d| d.vendor_id() == vid && d.product_id() == pid)
        .unwrap_or_else(|| {
            eprintln!("Device {:04x}:{:04x} not found", vid, pid);
            process::exit(1);
        });

    eprintln!(
        "Found device: {:04x}:{:04x} {}",
        device_info.vendor_id(),
        device_info.product_id(),
        device_info
            .product_string()
            .unwrap_or("(unknown product)")
    );

    let speed = device_info.speed();

    let device = device_info.open().wait().unwrap_or_else(|e| {
        eprintln!("Failed to open device: {e}");
        process::exit(1);
    });

    let listener = TcpListener::bind(format!("127.0.0.1:{port}"))
        .await
        .unwrap_or_else(|e| {
            eprintln!("Failed to bind to port {port}: {e}");
            process::exit(1);
        });

    eprintln!("Listening on port {port}, waiting for connection...");

    let (stream, addr) = listener.accept().await.unwrap_or_else(|e| {
        eprintln!("Failed to accept connection: {e}");
        process::exit(1);
    });

    eprintln!("Connection from {addr}");

    let host = UsbredirHost::new(device, speed);
    let config = HostConfig::default();

    if let Err(e) = host.run_on_transport(stream, config).await {
        eprintln!("Host error: {e}");
        process::exit(1);
    }

    eprintln!("Session ended.");
}

fn parse_vid_pid(s: &str) -> Option<(u16, u16)> {
    let parts: Vec<&str> = s.split(':').collect();
    if parts.len() != 2 {
        return None;
    }
    let vid = u16::from_str_radix(parts[0], 16).ok()?;
    let pid = u16::from_str_radix(parts[1], 16).ok()?;
    Some((vid, pid))
}
