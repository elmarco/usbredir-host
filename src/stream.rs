use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use nusb::transfer::{Buffer, Bulk, In, Interrupt, Out, TransferError};
use nusb::Interface;
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use usbredir_proto::{Endpoint, Packet, Status};

/// Shared counter tracking bytes buffered in the output transport.
/// Updated by the main loop, read by ISO IN stream tasks to make drop decisions.
#[derive(Clone, Default)]
pub struct OutputBufferSize(Arc<AtomicU64>);

impl OutputBufferSize {
    pub fn new() -> Self {
        Self(Arc::new(AtomicU64::new(0)))
    }

    /// Add bytes that have been fed to the Sink but not yet flushed.
    pub fn add(&self, bytes: u64) {
        self.0.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Reset to zero after a successful flush.
    pub fn reset(&self) {
        self.0.store(0, Ordering::Relaxed);
    }

    /// Read the current buffered byte count.
    pub fn load(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// Shared statistics counters for monitoring host traffic.
/// All counters accumulate since last `take()` call.
#[derive(Clone, Default)]
pub struct HostStats {
    pub bytes_in: Arc<AtomicU64>,
    pub bytes_out: Arc<AtomicU64>,
    pub pkts_in: Arc<AtomicU64>,
    pub pkts_out: Arc<AtomicU64>,
    pub iso_drops: Arc<AtomicU64>,
}

impl HostStats {
    pub fn new() -> Self {
        Self::default()
    }

    /// Atomically read and reset all counters. Returns the accumulated values.
    pub fn take(&self) -> HostStatsSnapshot {
        HostStatsSnapshot {
            bytes_in: self.bytes_in.swap(0, Ordering::Relaxed),
            bytes_out: self.bytes_out.swap(0, Ordering::Relaxed),
            pkts_in: self.pkts_in.swap(0, Ordering::Relaxed),
            pkts_out: self.pkts_out.swap(0, Ordering::Relaxed),
            iso_drops: self.iso_drops.swap(0, Ordering::Relaxed),
        }
    }
}

/// Snapshot of stats counters from a single `take()` call.
pub struct HostStatsSnapshot {
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub pkts_in: u64,
    pub pkts_out: u64,
    pub iso_drops: u64,
}

use crate::endpoint::round_up_packet_size;
use crate::error::transfer_status;

pub struct StreamHandle {
    cancel: CancellationToken,
    join: Option<JoinHandle<()>>,
}

impl StreamHandle {
    pub async fn stop(&mut self) {
        self.cancel.cancel();
        if let Some(join) = self.join.take() {
            let _ = join.await;
        }
    }
}

impl Drop for StreamHandle {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

pub fn spawn_interrupt_stream(
    interface: Interface,
    ep_addr: u8,
    max_packet_size: u16,
    queue_depth: usize,
    tx: mpsc::Sender<Packet>,
    disconnect: Arc<Notify>,
) -> StreamHandle {
    let cancel = CancellationToken::new();
    let token = cancel.clone();

    let join = tokio::spawn(async move {
        let endpoint = Endpoint::new(ep_addr);
        let mut next_id: u64 = 0;
        let mut ep = match interface.endpoint::<Interrupt, In>(ep_addr) {
            Ok(ep) => ep,
            Err(_) => {
                let _ = tx
                    .send(Packet::interrupt_packet(
                        0,
                        endpoint,
                        usbredir_proto::Status::IoError,
                        0,
                        Bytes::new(),
                    ))
                    .await;
                return;
            }
        };

        let buf_size = round_up_packet_size(max_packet_size as usize, max_packet_size as usize);
        for _ in 0..queue_depth {
            ep.submit(Buffer::new(buf_size));
        }

        loop {
            tokio::select! {
                _ = token.cancelled() => {
                    ep.cancel_all();
                    while ep.pending() > 0 {
                        ep.next_complete().await;
                    }
                    return;
                }
                completion = ep.next_complete() => {
                    let status = transfer_status(&completion.status);
                    let len = completion.actual_len;
                    let data = if len > 0 {
                        Bytes::copy_from_slice(&completion.buffer[..len])
                    } else {
                        Bytes::new()
                    };

                    let pkt = Packet::interrupt_packet(
                        next_id,
                        endpoint,
                        status,
                        len as u16,
                        data,
                    );
                    next_id = next_id.wrapping_add(1);

                    if tx.send(pkt).await.is_err() {
                        return;
                    }

                    if status == usbredir_proto::Status::Success {
                        // Resubmit
                        let buf = Buffer::new(buf_size);
                        ep.submit(buf);
                    } else if matches!(completion.status, Err(TransferError::Stall)) {
                        // Stall recovery: cancel pending, clear halt, resubmit
                        ep.cancel_all();
                        while ep.pending() > 0 {
                            ep.next_complete().await;
                        }
                        if ep.clear_halt().await.is_ok() {
                            for _ in 0..queue_depth {
                                ep.submit(Buffer::new(buf_size));
                            }
                        } else {
                            return;
                        }
                    } else {
                        if matches!(completion.status, Err(TransferError::Disconnected)) {
                            disconnect.notify_one();
                        }
                        return;
                    }
                }
            }
        }
    });

    StreamHandle { cancel, join: Some(join) }
}

pub fn spawn_bulk_stream(
    interface: Interface,
    ep_addr: u8,
    bytes_per_transfer: u32,
    no_transfers: u8,
    stream_id: u32,
    max_packet_size: u16,
    queue_depth: usize,
    tx: mpsc::Sender<Packet>,
    disconnect: Arc<Notify>,
) -> StreamHandle {
    let cancel = CancellationToken::new();
    let token = cancel.clone();

    let join = tokio::spawn(async move {
        let endpoint = Endpoint::new(ep_addr);
        let mut next_id: u64 = 0;
        let mut ep = match interface.endpoint::<Bulk, In>(ep_addr) {
            Ok(ep) => ep,
            Err(_) => {
                let _ = tx
                    .send(Packet::buffered_bulk_packet(
                        0,
                        stream_id,
                        0,
                        endpoint,
                        usbredir_proto::Status::IoError,
                        Bytes::new(),
                    ))
                    .await;
                return;
            }
        };

        let buf_size = round_up_packet_size(bytes_per_transfer as usize, max_packet_size as usize);
        let depth = (no_transfers as usize).max(queue_depth);
        for _ in 0..depth {
            ep.submit(Buffer::new(buf_size));
        }

        loop {
            tokio::select! {
                _ = token.cancelled() => {
                    ep.cancel_all();
                    while ep.pending() > 0 {
                        ep.next_complete().await;
                    }
                    return;
                }
                completion = ep.next_complete() => {
                    let status = transfer_status(&completion.status);
                    let len = completion.actual_len;
                    let data = if len > 0 {
                        Bytes::copy_from_slice(&completion.buffer[..len])
                    } else {
                        Bytes::new()
                    };

                    let pkt = Packet::buffered_bulk_packet(
                        next_id,
                        stream_id,
                        len as u32,
                        endpoint,
                        status,
                        data,
                    );
                    next_id = next_id.wrapping_add(1);

                    if tx.send(pkt).await.is_err() {
                        return;
                    }

                    if status == usbredir_proto::Status::Success {
                        // Resubmit
                        let buf = Buffer::new(buf_size);
                        ep.submit(buf);
                    } else if matches!(completion.status, Err(TransferError::Stall)) {
                        // Stall recovery: cancel pending, clear halt, resubmit
                        ep.cancel_all();
                        while ep.pending() > 0 {
                            ep.next_complete().await;
                        }
                        if ep.clear_halt().await.is_ok() {
                            for _ in 0..depth {
                                ep.submit(Buffer::new(buf_size));
                            }
                        } else {
                            return;
                        }
                    } else {
                        if matches!(completion.status, Err(TransferError::Disconnected)) {
                            disconnect.notify_one();
                        }
                        return;
                    }
                }
            }
        }
    });

    StreamHandle { cancel, join: Some(join) }
}

pub fn spawn_iso_stream(
    interface: Interface,
    ep_addr: u8,
    pkts_per_urb: u8,
    no_urbs: u8,
    max_packet_size: u16,
    queue_depth: usize,
    tx: mpsc::Sender<Packet>,
    disconnect: Arc<Notify>,
    output_buffer_size: OutputBufferSize,
    stats: HostStats,
) -> StreamHandle {
    let cancel = CancellationToken::new();
    let token = cancel.clone();

    let join = tokio::spawn(async move {
        let endpoint = Endpoint::new(ep_addr);
        let mut next_id: u64 = 0;
        let num_packets = pkts_per_urb as usize;

        let mut ep = match interface.iso_endpoint::<In>(ep_addr, num_packets) {
            Ok(ep) => ep,
            Err(_) => {
                let _ = tx
                    .send(Packet::iso_packet(
                        0,
                        endpoint,
                        Status::IoError,
                        0,
                        Bytes::new(),
                    ))
                    .await;
                return;
            }
        };

        let pkt_size = max_packet_size as usize;
        let buf_size = num_packets * pkt_size;
        let depth = (no_urbs as usize).max(queue_depth);
        for _ in 0..depth {
            ep.submit(Buffer::new(buf_size), pkt_size);
        }

        // Hysteresis thresholds for backpressure (matches C usbredirhost_set_iso_threshold)
        let reference = pkts_per_urb as u64 * no_urbs as u64 * max_packet_size as u64;
        let higher_threshold = reference * 3;
        let lower_threshold = reference / 2;
        let mut dropping = false;

        loop {
            tokio::select! {
                _ = token.cancelled() => {
                    ep.cancel_all();
                    while ep.pending() > 0 {
                        ep.next_complete().await;
                    }
                    return;
                }
                completion = ep.next_complete() => {
                    // Send one usbredir iso_packet per USB iso sub-packet.
                    // The C reference does the same: each iso packet within
                    // a URB becomes a separate usbredir message.
                    for pkt_result in &completion.packets {
                        let (status, data) = if pkt_result.status == 0 && pkt_result.actual_length > 0 {
                            let slice = &completion.buffer[pkt_result.offset..pkt_result.offset + pkt_result.actual_length];
                            (Status::Success, Bytes::copy_from_slice(slice))
                        } else if pkt_result.status == 0 {
                            // Skip empty successful packets — no data to deliver.
                            // Reduces wire overhead for devices like webcams where
                            // most microframes are empty between data bursts.
                            next_id = next_id.wrapping_add(1);
                            continue;
                        } else if pkt_result.status == -75 {
                            // -EOVERFLOW: device sent more data than expected (babble)
                            (Status::Babble, Bytes::new())
                        } else {
                            (Status::IoError, Bytes::new())
                        };

                        // Hysteresis-based backpressure: drop ISO IN packets
                        // when the output transport is congested.
                        let buffered = output_buffer_size.load();
                        if buffered >= higher_threshold {
                            if !dropping {
                                #[cfg(feature = "tracing")]
                                tracing::debug!(
                                    ep = ep_addr,
                                    buffered,
                                    threshold = higher_threshold,
                                    "START dropping iso IN packets"
                                );
                                dropping = true;
                            }
                        } else if buffered < lower_threshold && dropping {
                            #[cfg(feature = "tracing")]
                            tracing::debug!(
                                ep = ep_addr,
                                buffered,
                                threshold = lower_threshold,
                                "STOP dropping iso IN packets"
                            );
                            dropping = false;
                        }

                        if dropping {
                            next_id = next_id.wrapping_add(1);
                            stats.iso_drops.fetch_add(1, Ordering::Relaxed);
                            continue;
                        }

                        let pkt = Packet::iso_packet(
                            next_id,
                            endpoint,
                            status,
                            data.len() as u16,
                            data,
                        );
                        next_id = next_id.wrapping_add(1);

                        // Non-blocking send: drop packet if channel is full
                        // rather than blocking and accumulating latency.
                        match tx.try_send(pkt) {
                            Ok(()) => {}
                            Err(mpsc::error::TrySendError::Full(_)) => {
                                stats.iso_drops.fetch_add(1, Ordering::Relaxed);
                                #[cfg(feature = "tracing")]
                                tracing::trace!(ep = ep_addr, "iso IN channel full, dropping packet");
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => return,
                        }
                    }

                    if matches!(completion.status, Err(TransferError::Disconnected)) {
                        disconnect.notify_one();
                        return;
                    }

                    // Resubmit even on partial errors — iso is best-effort
                    ep.submit(Buffer::new(buf_size), pkt_size);
                }
            }
        }
    });

    StreamHandle { cancel, join: Some(join) }
}

/// A single ISO packet from the guest, to be buffered into a multi-packet URB.
pub struct IsoOutPacket {
    pub id: u64,
    pub data: Bytes,
}

/// Spawn a buffered ISO OUT stream.
///
/// Receives individual ISO packets from the guest via `rx`, batches them into
/// multi-packet URBs (`pkts_per_urb` packets each), and keeps up to `no_urbs`
/// URBs in flight. The stream doesn't start submitting until half the buffer
/// space is pre-filled, matching the C usbredirhost behavior.
#[allow(clippy::too_many_arguments)]
pub fn spawn_iso_out_stream(
    interface: Interface,
    ep_addr: u8,
    pkts_per_urb: usize,
    no_urbs: usize,
    max_packet_size: u16,
    mut rx: mpsc::Receiver<IsoOutPacket>,
    disconnect: Arc<Notify>,
) -> StreamHandle {
    let cancel = CancellationToken::new();
    let token = cancel.clone();

    let join = tokio::spawn(async move {
        let endpoint = Endpoint::new(ep_addr);
        let pkt_size = max_packet_size as usize;

        let mut ep = match interface.iso_endpoint::<Out>(ep_addr, pkts_per_urb) {
            Ok(ep) => ep,
            Err(_) => {
                let _ = endpoint;
                return;
            }
        };

        let buf_size = pkts_per_urb * pkt_size;
        // Half-buffer threshold: don't start submitting until this many packets
        // are buffered. This primes the host controller for continuous playback.
        let half_buffer_pkts = (pkts_per_urb * no_urbs) / 2;

        let mut current_buf = vec![0u8; buf_size];
        let mut current_pkt_idx: usize = 0;
        let mut stream_started = false;
        let mut drop_packets: usize = 0;
        // Pre-start buffering: filled URBs waiting to be submitted
        let mut buffered_urbs: Vec<Buffer> = Vec::with_capacity(no_urbs);

        loop {
            let has_pending = ep.pending() > 0;

            tokio::select! {
                _ = token.cancelled() => {
                    ep.cancel_all();
                    while ep.pending() > 0 {
                        ep.next_complete().await;
                    }
                    return;
                }

                recv = rx.recv() => {
                    let Some(pkt) = recv else { return; };

                    if drop_packets > 0 {
                        drop_packets -= 1;
                        continue;
                    }

                    // Overflow: all URB slots are in-flight, nowhere to buffer
                    if stream_started && ep.pending() >= no_urbs {
                        #[cfg(feature = "tracing")]
                        tracing::debug!("iso out overflow on ep {ep_addr:#04x}, dropping packets");
                        drop_packets = half_buffer_pkts;
                        continue;
                    }

                    // Copy packet data into the current URB buffer
                    let offset = current_pkt_idx * pkt_size;
                    let len = pkt.data.len().min(pkt_size);
                    current_buf[offset..offset + len].copy_from_slice(&pkt.data[..len]);
                    if len < pkt_size {
                        current_buf[offset + len..offset + pkt_size].fill(0);
                    }
                    current_pkt_idx += 1;

                    if current_pkt_idx == pkts_per_urb {
                        // URB is full
                        let buf = Buffer::from(current_buf.clone());
                        current_pkt_idx = 0;

                        if stream_started {
                            ep.submit(buf, pkt_size);
                        } else {
                            buffered_urbs.push(buf);

                            let buffered_pkts = buffered_urbs.len() * pkts_per_urb;
                            if buffered_pkts >= half_buffer_pkts {
                                // Start stream: submit all buffered URBs
                                stream_started = true;
                                for urb in buffered_urbs.drain(..) {
                                    ep.submit(urb, pkt_size);
                                }
                            }
                        }
                    }
                }

                completion = ep.next_complete(), if has_pending => {
                    if matches!(completion.status, Err(TransferError::Disconnected)) {
                        disconnect.notify_one();
                        return;
                    }

                    // Check for underflow: no more URBs in flight
                    if ep.pending() == 0 && stream_started {
                        #[cfg(feature = "tracing")]
                        tracing::debug!("iso out underflow on ep {ep_addr:#04x}, resetting stream");
                        // Reset: wait for guest to re-fill buffers before submitting again
                        stream_started = false;
                        current_pkt_idx = 0;
                        drop_packets = 0;
                        buffered_urbs.clear();
                    }
                }
            }
        }
    });

    StreamHandle { cancel, join: Some(join) }
}
