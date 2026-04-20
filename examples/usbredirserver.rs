use std::env;
use std::io::stdout;
use std::process;

use crossterm::event::{self, Event, KeyCode, KeyEventKind};
use crossterm::terminal::{disable_raw_mode, enable_raw_mode};
use nusb::{DeviceInfo, MaybeFuture};
use ratatui::prelude::*;
use ratatui::widgets::*;
use ratatui::{TerminalOptions, Viewport};
use tokio::net::TcpListener;

use usbredir_host::{HostConfig, HostStats, UsbredirHost};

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
    Pick,
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();

    let args: Vec<String> = env::args().collect();

    // Check for -k flag (keep listening after client disconnects)
    let keep_listening = args.iter().any(|a| a == "-k");
    let args: Vec<&String> = args.iter().filter(|a| a.as_str() != "-k").collect();

    let (dev_arg, port) = match args.len() {
        // No args or just port: interactive picker
        1 => (DeviceArg::Pick, 4000u16),
        2 => {
            if let Ok(p) = args[1].parse::<u16>() {
                (DeviceArg::Pick, p)
            } else {
                eprintln!("Usage: {} [-k] [device] [port]", args[0]);
                eprintln!("  -k:     keep listening after client disconnects");
                eprintln!("  device: vendor_id:product_id (hex), bus.dev (decimal), or omit for picker");
                eprintln!("  port:   TCP port (default: 4000)");
                eprintln!("Examples:");
                eprintln!("  {}                    # interactive picker, port 4000", args[0]);
                eprintln!("  {} 4000               # interactive picker, port 4000", args[0]);
                eprintln!("  {} 1234:5678 4000      # by vendor:product ID", args[0]);
                eprintln!("  {} 1.42 4000           # by bus.device (via D-Bus helper)", args[0]);
                eprintln!("  {} -k 1234:5678 4000   # keep listening", args[0]);
                process::exit(1);
            }
        }
        _ => {
            let dev = parse_device_arg(args[1]).unwrap_or_else(|| {
                eprintln!("Invalid device format: {}", args[1]);
                eprintln!("Use vendor_id:product_id (hex) or bus.dev (decimal)");
                process::exit(1);
            });
            let port: u16 = args[2].parse().unwrap_or_else(|_| {
                eprintln!("Invalid port: {}", args[2]);
                process::exit(1);
            });
            (dev, port)
        }
    };

    // Resolve the device once (for picker or bus.dev via D-Bus)
    let (bus, addr) = match &dev_arg {
        DeviceArg::VidPid(vid, pid) => {
            let info = nusb::list_devices()
                .wait()
                .expect("failed to list USB devices")
                .find(|d| d.vendor_id() == *vid && d.product_id() == *pid)
                .unwrap_or_else(|| {
                    eprintln!("Device {:04x}:{:04x} not found", vid, pid);
                    process::exit(1);
                });
            (info.busnum(), info.device_address())
        }
        DeviceArg::BusDev(bus, dev) => (*bus, *dev),
        DeviceArg::Pick => {
            let info = pick_device();
            (info.busnum(), info.device_address())
        }
    };

    let listener = TcpListener::bind(format!("127.0.0.1:{port}"))
        .await
        .unwrap_or_else(|e| {
            eprintln!("Failed to bind to port {port}: {e}");
            process::exit(1);
        });

    loop {
        eprintln!("Listening on port {port}, waiting for connection...");

        let (stream, client_addr) = listener.accept().await.unwrap_or_else(|e| {
            eprintln!("Failed to accept connection: {e}");
            process::exit(1);
        });

        eprintln!("Connection from {client_addr}");

        let (device, speed) = open_by_bus_dev(bus, addr).await;
        let host = UsbredirHost::new(device, speed);
        let stats = host.stats();
        let config = HostConfig::default();

        let stats_task = tokio::spawn(print_stats_loop(stats));

        if let Err(e) = host.run_on_transport(stream, config).await {
            eprintln!("Host error: {e}");
            if !keep_listening {
                stats_task.abort();
                process::exit(1);
            }
        }

        stats_task.abort();

        eprintln!("Session ended.");

        if !keep_listening {
            break;
        }
    }
}

// ── Stats printer ─────────────────────────────────────────────────────

async fn print_stats_loop(stats: HostStats) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
    interval.tick().await; // skip first immediate tick
    loop {
        interval.tick().await;
        let s = stats.take();
        if s.pkts_in == 0 && s.pkts_out == 0 {
            continue;
        }
        let kb_in = s.bytes_in as f64 / 1024.0;
        let kb_out = s.bytes_out as f64 / 1024.0;
        eprint!(
            "\r\x1b[K  in: {:.1} KB/s {:5} pkt/s | out: {:.1} KB/s {:5} pkt/s",
            kb_in, s.pkts_in, kb_out, s.pkts_out,
        );
        if s.iso_drops > 0 {
            eprint!(" | drops: {}", s.iso_drops);
        }
        eprintln!();
    }
}

// ── TUI device picker ──────────────────────────────────────────────────

struct DeviceEntry {
    info: DeviceInfo,
    label: String,
    detail: String,
}

fn list_usb_devices() -> Vec<DeviceEntry> {
    let mut entries: Vec<DeviceEntry> = nusb::list_devices()
        .wait()
        .expect("failed to list USB devices")
        .map(|d| {
            let product = d.product_string().unwrap_or("Unknown device");
            let manufacturer = d.manufacturer_string().unwrap_or("");
            let label = if manufacturer.is_empty() {
                format!(
                    "{:04x}:{:04x}  {}",
                    d.vendor_id(),
                    d.product_id(),
                    product
                )
            } else {
                format!(
                    "{:04x}:{:04x}  {} - {}",
                    d.vendor_id(),
                    d.product_id(),
                    manufacturer,
                    product
                )
            };

            let speed_str = d
                .speed()
                .map(|s| format!("{s:?}"))
                .unwrap_or_else(|| "?".into());

            let serial = d.serial_number().unwrap_or("");
            let detail = if serial.is_empty() {
                format!(
                    "Bus {:03} Dev {:03}  Class {:02x}:{:02x}:{:02x}  Speed: {}",
                    d.busnum(),
                    d.device_address(),
                    d.class(),
                    d.subclass(),
                    d.protocol(),
                    speed_str
                )
            } else {
                format!(
                    "Bus {:03} Dev {:03}  Class {:02x}:{:02x}:{:02x}  Speed: {}  S/N: {}",
                    d.busnum(),
                    d.device_address(),
                    d.class(),
                    d.subclass(),
                    d.protocol(),
                    speed_str,
                    serial
                )
            };

            DeviceEntry {
                info: d,
                label,
                detail,
            }
        })
        .collect();

    entries.sort_by(|a, b| {
        a.info
            .busnum()
            .cmp(&b.info.busnum())
            .then(a.info.device_address().cmp(&b.info.device_address()))
    });
    entries
}

fn pick_device() -> DeviceInfo {
    let devices = list_usb_devices();
    if devices.is_empty() {
        eprintln!("No USB devices found.");
        process::exit(1);
    }

    let mut selected: usize = 0;
    let mut scroll_offset: usize = 0;

    // 2 lines per device + 2 border lines for the list + 3 title + 3 help, capped at 20
    let inline_height = (devices.len() * 2 + 8).min(20) as u16;

    enable_raw_mode().unwrap();
    let backend = CrosstermBackend::new(stdout());
    let mut terminal =
        Terminal::with_options(backend, TerminalOptions {
            viewport: Viewport::Inline(inline_height),
        })
        .unwrap();

    let result = loop {
        terminal
            .draw(|frame| {
                draw_picker(frame, &devices, selected, &mut scroll_offset);
            })
            .unwrap();

        if let Ok(Event::Key(key)) = event::read() {
            if key.kind != KeyEventKind::Press {
                continue;
            }
            match key.code {
                KeyCode::Up | KeyCode::Char('k') => {
                    selected = selected.saturating_sub(1);
                }
                KeyCode::Down | KeyCode::Char('j') => {
                    if selected + 1 < devices.len() {
                        selected += 1;
                    }
                }
                KeyCode::Home => selected = 0,
                KeyCode::End => selected = devices.len().saturating_sub(1),
                KeyCode::PageUp => selected = selected.saturating_sub(10),
                KeyCode::PageDown => selected = (selected + 10).min(devices.len().saturating_sub(1)),
                KeyCode::Enter => break Some(selected),
                KeyCode::Esc | KeyCode::Char('q') => break None,
                _ => {}
            }
        }
    };

    disable_raw_mode().unwrap();
    // Move cursor past the inline viewport
    eprintln!();

    match result {
        Some(idx) => {
            let entry = &devices[idx];
            eprintln!("Selected: {}", entry.label);
            let d = &devices[idx].info;
            let bus = d.busnum();
            let addr = d.device_address();
            nusb::list_devices()
                .wait()
                .expect("failed to list USB devices")
                .find(|d| d.busnum() == bus && d.device_address() == addr)
                .unwrap_or_else(|| {
                    eprintln!("Device disappeared");
                    process::exit(1);
                })
        }
        None => {
            eprintln!("Cancelled.");
            process::exit(0);
        }
    }
}

fn draw_picker(
    frame: &mut Frame,
    devices: &[DeviceEntry],
    selected: usize,
    scroll_offset: &mut usize,
) {
    let area = frame.area();

    // Layout: title bar + device list + help bar
    let chunks = Layout::vertical([
        Constraint::Length(3),
        Constraint::Min(5),
        Constraint::Length(3),
    ])
    .split(area);

    // Title
    let title = Paragraph::new(Line::from(vec![
        Span::styled(" USB Device Picker ", Style::new().bold().fg(Color::Cyan)),
        Span::styled(
            format!("  ({} devices)", devices.len()),
            Style::new().fg(Color::DarkGray),
        ),
    ]))
    .block(
        Block::bordered()
            .border_type(BorderType::Rounded)
            .border_style(Style::new().fg(Color::Cyan)),
    );
    frame.render_widget(title, chunks[0]);

    // Device list — 2 lines per device (label + detail)
    let visible_height = chunks[1].height.saturating_sub(2) as usize; // minus borders
    let items_visible = visible_height / 2;

    // Adjust scroll
    if selected < *scroll_offset {
        *scroll_offset = selected;
    } else if selected >= *scroll_offset + items_visible {
        *scroll_offset = selected - items_visible + 1;
    }

    let items: Vec<ListItem> = devices
        .iter()
        .enumerate()
        .map(|(i, entry)| {
            let is_selected = i == selected;
            let marker = if is_selected { "▸ " } else { "  " };

            let label_style = if is_selected {
                Style::new().fg(Color::White).bold()
            } else {
                Style::new().fg(Color::White)
            };
            let detail_style = if is_selected {
                Style::new().fg(Color::Gray)
            } else {
                Style::new().fg(Color::DarkGray)
            };

            ListItem::new(vec![
                Line::from(Span::styled(format!("{marker}{}", entry.label), label_style)),
                Line::from(Span::styled(format!("   {}", entry.detail), detail_style)),
            ])
        })
        .collect();

    let list = List::new(items)
        .block(
            Block::bordered()
                .title(" Select a device ")
                .border_type(BorderType::Rounded)
                .border_style(Style::new().fg(Color::Blue)),
        )
        .highlight_style(Style::new().bg(Color::DarkGray));

    let mut list_state = ListState::default().with_selected(Some(selected));
    frame.render_stateful_widget(list, chunks[1], &mut list_state);

    // Help bar
    let help = Paragraph::new(Line::from(vec![
        Span::styled(" ↑/↓ ", Style::new().bold().fg(Color::Yellow)),
        Span::styled("navigate  ", Style::new().fg(Color::Gray)),
        Span::styled("Enter ", Style::new().bold().fg(Color::Green)),
        Span::styled("select  ", Style::new().fg(Color::Gray)),
        Span::styled("q/Esc ", Style::new().bold().fg(Color::Red)),
        Span::styled("quit", Style::new().fg(Color::Gray)),
    ]))
    .block(
        Block::bordered()
            .border_type(BorderType::Rounded)
            .border_style(Style::new().fg(Color::DarkGray)),
    );
    frame.render_widget(help, chunks[2]);
}

// ── Direct open helpers ────────────────────────────────────────────────

async fn open_by_bus_dev(bus: u8, dev: u8) -> (nusb::Device, Option<nusb::Speed>) {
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
    if let Some((bus_s, dev_s)) = s.split_once('.') {
        if let (Ok(bus), Ok(dev)) = (bus_s.parse::<u8>(), dev_s.parse::<u8>()) {
            return Some(DeviceArg::BusDev(bus, dev));
        }
    }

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
