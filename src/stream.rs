use std::sync::Arc;

use bytes::Bytes;
use nusb::transfer::{Buffer, Bulk, In, Interrupt, TransferError};
use nusb::Interface;
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use usbredir_proto::{Endpoint, Packet, Status};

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
                            (Status::Success, Bytes::new())
                        } else if pkt_result.status == -75 {
                            // -EOVERFLOW: device sent more data than expected (babble)
                            (Status::Babble, Bytes::new())
                        } else {
                            (Status::IoError, Bytes::new())
                        };

                        let pkt = Packet::iso_packet(
                            next_id,
                            endpoint,
                            status,
                            data.len() as u16,
                            data,
                        );
                        next_id = next_id.wrapping_add(1);

                        if tx.send(pkt).await.is_err() {
                            return;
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
