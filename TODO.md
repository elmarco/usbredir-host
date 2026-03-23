# Usbredir Host Improvement Roadmap

## Remaining gaps vs C usbredirhost reference

### ISO OUT persistent stream (was FIXME #3)

The C code pre-allocates a rotating pool of transfers for ISO OUT.
Incoming packets from the guest fill the next transfer buffer
packet-by-packet (`transfer->packet_idx`). The URB is submitted only
when all packets are filled. A lazy-start mechanism delays submission
until 50% of buffers are populated (avoids underruns).

The Rust code creates a fresh `iso_endpoint` handle for each OUT packet,
submits one transfer, waits for completion, then drops the handle.
This is extremely expensive and likely breaks real-time streaming.

**Fix**: maintain a persistent `IsoEndpoint<Out>` per active ISO OUT
endpoint, with rotating buffers and lazy start.

### ISO threshold / flow control (was FIXME #4)

The C code computes low/high watermarks and drops ISO packets when
pending output exceeds the high watermark. The Rust code uses a
bounded channel (configurable via `HostConfig::channel_capacity`)
which provides backpressure but doesn't drop packets. Full ISO flow
control should be implemented alongside the persistent ISO OUT stream.

---

## General improvements

### Asynchronous Integration Testing
Use `tokio-test::io::Builder` to mock a guest transport for protocol
state machine testing without requiring physical hardware.
