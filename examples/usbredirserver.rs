use std::env;
use std::process;

use nusb::MaybeFuture;
use tokio::net::TcpListener;

use usbredir_host::{HostConfig, UsbredirHost};

#[zbus::proxy(
    interface = "org.freedesktop.usbredir1",
    default_service = "org.freedesktop.usbredir1",
    default_path = "/org/freedesktop/usbredir1"
)]
trait Usbredir {
    fn open_bus_dev(&self, bus: u8, dev: u8) -> zbus::Result<zbus::zvariant::OwnedFd>;
}

enum DeviceArg {
    VidPid(u16, u16),
    BusDev(u8, u8),
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = env::args().collect();

    if args.len() < 3 {
        eprintln!("Usage: {} <vendor_id:product_id | bus.dev> <port>", args[0]);
        eprintln!("Examples:");
        eprintln!("  {} 1234:5678 4000     # by vendor:product ID", args[0]);
        eprintln!("  {} 1.42 4000          # by bus.device (via D-Bus helper)", args[0]);
        process::exit(1);
    }

    let dev_arg = parse_device_arg(&args[1]).unwrap_or_else(|| {
        eprintln!("Invalid device format: {}", args[1]);
        eprintln!("Use vendor_id:product_id (hex) or bus.dev (decimal)");
        process::exit(1);
    });

    let port: u16 = args[2].parse().unwrap_or_else(|_| {
        eprintln!("Invalid port: {}", args[2]);
        process::exit(1);
    });

    let (device, speed) = match dev_arg {
        DeviceArg::VidPid(vid, pid) => open_by_vid_pid(vid, pid),
        DeviceArg::BusDev(bus, dev) => open_by_bus_dev(bus, dev).await,
    };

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

fn open_by_vid_pid(vid: u16, pid: u16) -> (nusb::Device, Option<nusb::Speed>) {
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

    (device, speed)
}

async fn open_by_bus_dev(bus: u8, dev: u8) -> (nusb::Device, Option<nusb::Speed>) {
    // Look up speed from sysfs before opening via D-Bus
    let speed = nusb::list_devices()
        .wait()
        .ok()
        .and_then(|mut devs| {
            devs.find(|d| d.busnum() == bus && d.device_address() == dev)
                .and_then(|d| d.speed())
        });

    eprintln!("Opening device {bus}.{dev} via D-Bus helper...");

    let connection = zbus::Connection::system()
        .await
        .unwrap_or_else(|e| {
            eprintln!("Failed to connect to system bus: {e}");
            process::exit(1);
        });

    let proxy = UsbredirProxy::new(&connection)
        .await
        .unwrap_or_else(|e| {
            eprintln!("Failed to create D-Bus proxy: {e}");
            process::exit(1);
        });

    let fd = proxy.open_bus_dev(bus, dev).await.unwrap_or_else(|e| {
        eprintln!("Failed to open device via D-Bus: {e}");
        process::exit(1);
    });

    eprintln!("Got authorized fd for device {bus}.{dev}");

    let device = nusb::Device::from_fd(fd.into()).wait().unwrap_or_else(|e| {
        eprintln!("Failed to create device from fd: {e}");
        process::exit(1);
    });

    (device, speed)
}

fn parse_device_arg(s: &str) -> Option<DeviceArg> {
    // Try bus.dev format first (decimal)
    if let Some((bus_s, dev_s)) = s.split_once('.') {
        if let (Ok(bus), Ok(dev)) = (bus_s.parse::<u8>(), dev_s.parse::<u8>()) {
            return Some(DeviceArg::BusDev(bus, dev));
        }
    }

    // Try vid:pid format (hex)
    if let Some((vid_s, pid_s)) = s.split_once(':') {
        if let (Ok(vid), Ok(pid)) = (
            u16::from_str_radix(vid_s, 16),
            u16::from_str_radix(pid_s, 16),
        ) {
            return Some(DeviceArg::VidPid(vid, pid));
        }
    }

    None
}
