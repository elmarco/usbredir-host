# usbredir-host

Async Rust implementation of a [usbredir](https://www.spice-space.org/usbredir.html)
host, built on [nusb](https://docs.rs/nusb) and
[usbredir-proto](https://crates.io/crates/usbredir-proto). It lets you expose a
local USB device over a network so that a remote guest (QEMU, Spice client, etc.)
can use it as if it were directly attached.

## Features

- All four USB transfer types: control, bulk, interrupt, and isochronous
- Async I/O via tokio — runs the protocol loop and per-endpoint stream tasks
  concurrently without threads
- ISO IN flow control with hysteresis-based backpressure to handle transport
  congestion without audio/video glitches
- ISO OUT buffering with lazy-start to build up a packet cushion before
  submitting URBs
- Automatic kernel driver detach, interface claiming, and stall recovery
- Capability negotiation, device filtering, and graceful disconnect with ack
- Lock-free traffic statistics (`HostStats`) for live monitoring
- Optional `tracing` instrumentation behind a feature flag

## Requirements

- Rust 1.82+
- Linux (usbfs backend via nusb)
- Appropriate permissions to access USB devices (e.g. udev rules or running as
  root)

## Quick start

Add the dependency (once published on crates.io):

```toml
[dependencies]
usbredir-host = "0.1"
```

Minimal usage:

```rust
use usbredir_host::{HostConfig, UsbredirHost};

// Open the device with nusb
let device = nusb::list_devices()
    .find(|d| d.vendor_id() == 0x1234 && d.product_id() == 0x5678)
    .expect("device not found")
    .open()
    .expect("cannot open device");

let speed = None; // auto-detect

let host = UsbredirHost::new(device, speed);
let config = HostConfig::default();

// `stream` is anything implementing AsyncRead + AsyncWrite (e.g. TcpStream)
host.run_on_transport(stream, config).await?;
```

### Configuration

`HostConfig` lets you tune:

| Field | Default | Description |
|-------|---------|-------------|
| `version` | `"usbredir-host-rs 0.1.0"` | Version string sent during Hello |
| `caps` | see source | Advertised usbredir capabilities |
| `control_timeout` | 5 s | Timeout for control transfers |
| `stream_queue_depth` | 4 | Number of in-flight transfers per stream |
| `channel_capacity` | 64 | Internal mpsc channel size |

### Monitoring

```rust
let stats = host.stats(); // clone this handle before run_on_transport()

// In another task, periodically:
let snap = stats.take(); // atomically reads and resets counters
println!("{} KB/s in, {} pkt/s out", snap.bytes_in / 1024, snap.pkts_out);
```

## Example: usbredirserver

A ready-to-use TCP server with an interactive TUI device picker:

```bash
cargo run --example usbredirserver --features tracing
```

```
Usage: usbredirserver [-k] [VVVV:PPPP | BUS.DEV] [PORT]

Options:
  -k    Keep listening after the client disconnects

  PORT defaults to 4000.
```

Connect from a guest with any usbredir client, for example QEMU:

```bash
qemu-system-x86_64 ... \
  -chardev socket,id=usbredir,host=HOST,port=4000 \
  -device usb-redir,chardev=usbredir
```

## Architecture

```
Guest (QEMU / Spice)
    |
    |  TCP + usbredir framing (UsbredirCodec)
    v
UsbredirHost::run()          tokio::select! main loop
    |          |
    |     usb_tx / usb_rx    mpsc channels
    |          |
    v          v
 spawn_*_stream()            per-endpoint async tasks
    |
    v
 nusb async transfers
    |
    v
 USB device (usbfs)
```

The main loop in `host.rs` handles protocol messages (hello, reset,
set-configuration, control transfers, etc.) and dispatches streaming endpoints
to independent tasks in `stream.rs`. Those tasks submit USB transfers in a
pipeline and send response packets back through a shared channel, where the main
loop batches and flushes them to the network.

## Crate ecosystem

| Crate | Role |
|-------|------|
| `usbredir-proto` | Sans-IO protocol codec and packet types |
| `usbredir-host` | Async host implementation (this crate) |
| `nusb` | Cross-platform async USB access |

## License

LGPL-2.1-or-later
