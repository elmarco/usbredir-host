use bytes::{Bytes, BytesMut};
use nusb::transfer::{Buffer, Bulk, In, Interrupt};
use nusb::Interface;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use usbredir_proto::{Endpoint, Packet, Status};

use crate::endpoint::round_up_packet_size;
use crate::error::transfer_status;

pub struct StreamHandle {
    pub cancel: CancellationToken,
    pub join: JoinHandle<()>,
}

impl StreamHandle {
    pub async fn stop(self) {
        self.cancel.cancel();
        let _ = self.join.await;
    }
}

const STREAM_QUEUE_DEPTH: usize = 4;

pub fn spawn_interrupt_stream(
    interface: Interface,
    ep_addr: u8,
    max_packet_size: u16,
    tx: mpsc::Sender<Packet>,
) -> StreamHandle {
    let cancel = CancellationToken::new();
    let token = cancel.clone();

    let join = tokio::spawn(async move {
        let endpoint = Endpoint::new(ep_addr);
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
        for _ in 0..STREAM_QUEUE_DEPTH {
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
                        0,
                        endpoint,
                        status,
                        len as u16,
                        data,
                    );

                    if tx.send(pkt).await.is_err() {
                        return;
                    }

                    if status == usbredir_proto::Status::Success {
                        // Resubmit
                        let buf = Buffer::new(buf_size);
                        ep.submit(buf);
                    } else {
                        return;
                    }
                }
            }
        }
    });

    StreamHandle { cancel, join }
}

pub fn spawn_bulk_stream(
    interface: Interface,
    ep_addr: u8,
    bytes_per_transfer: u32,
    no_transfers: u8,
    stream_id: u32,
    max_packet_size: u16,
    tx: mpsc::Sender<Packet>,
) -> StreamHandle {
    let cancel = CancellationToken::new();
    let token = cancel.clone();

    let join = tokio::spawn(async move {
        let endpoint = Endpoint::new(ep_addr);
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
        let depth = (no_transfers as usize).max(STREAM_QUEUE_DEPTH);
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
                        0,
                        stream_id,
                        len as u32,
                        endpoint,
                        status,
                        data,
                    );

                    if tx.send(pkt).await.is_err() {
                        return;
                    }

                    if status == usbredir_proto::Status::Success {
                        // Resubmit
                        let buf = Buffer::new(buf_size);
                        ep.submit(buf);
                    } else {
                        return;
                    }
                }
            }
        }
    });

    StreamHandle { cancel, join }
}

pub fn spawn_iso_stream(
    interface: Interface,
    ep_addr: u8,
    pkts_per_urb: u8,
    no_urbs: u8,
    max_packet_size: u16,
    tx: mpsc::Sender<Packet>,
) -> StreamHandle {
    let cancel = CancellationToken::new();
    let token = cancel.clone();

    let join = tokio::spawn(async move {
        let endpoint = Endpoint::new(ep_addr);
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
        let depth = (no_urbs as usize).max(STREAM_QUEUE_DEPTH);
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
                    let status = transfer_status(&completion.status);

                    // Concatenate data from all successful packets
                    let total_len = completion.total_actual_length();
                    let data = if total_len > 0 {
                        let mut buf = BytesMut::with_capacity(total_len);
                        for pkt in completion.successful_packets() {
                            if pkt.actual_length > 0 {
                                buf.extend_from_slice(
                                    &completion.buffer[pkt.offset..pkt.offset + pkt.actual_length],
                                );
                            }
                        }
                        buf.freeze()
                    } else {
                        Bytes::new()
                    };

                    let pkt = Packet::iso_packet(
                        0,
                        endpoint,
                        status,
                        data.len() as u16,
                        data,
                    );

                    if tx.send(pkt).await.is_err() {
                        return;
                    }

                    // Resubmit even on partial errors — iso is best-effort
                    ep.submit(Buffer::new(buf_size), pkt_size);
                }
            }
        }
    });

    StreamHandle { cancel, join }
}
