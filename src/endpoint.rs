use tokio::sync::mpsc;
use usbredir_proto::TransferType;

use crate::stream::{IsoOutPacket, StreamHandle};

/// Convert a USB endpoint address to the 32-slot index used by usbredir.
/// Matches the C macro: `((addr & 0x80) >> 3) | (addr & 0x0f)`
#[inline]
pub fn ep2i(addr: u8) -> usize {
    (((addr & 0x80) >> 3) | (addr & 0x0f)) as usize
}

pub struct EndpointState {
    pub ep_type: TransferType,
    pub interface: u8,
    pub interval: u8,
    pub max_packet_size: u16,
    pub max_streams: u32,
    pub stream: Option<StreamHandle>,
    /// Sender for ISO OUT buffered stream. Present only when an ISO OUT stream is active.
    pub iso_out_tx: Option<mpsc::Sender<IsoOutPacket>>,
}

impl Default for EndpointState {
    fn default() -> Self {
        Self {
            ep_type: TransferType::Invalid,
            interface: 0,
            interval: 0,
            max_packet_size: 0,
            max_streams: 0,
            stream: None,
            iso_out_tx: None,
        }
    }
}

pub type EndpointTable = [EndpointState; 32];

pub fn new_endpoint_table() -> EndpointTable {
    std::array::from_fn(|_| EndpointState::default())
}

/// Round up buffer size to a multiple of max_packet_size for IN transfers.
pub fn round_up_packet_size(size: usize, max_packet_size: usize) -> usize {
    if max_packet_size == 0 {
        return size.max(64);
    }
    let size = size.max(max_packet_size);
    size.div_ceil(max_packet_size) * max_packet_size
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ep2i_out_endpoints() {
        // OUT endpoints 0-15: addr 0x00-0x0F → index 0-15
        for n in 0..16u8 {
            assert_eq!(ep2i(n), n as usize);
        }
    }

    #[test]
    fn ep2i_in_endpoints() {
        // IN endpoints: addr 0x80-0x8F → index 16-31
        for n in 0..16u8 {
            assert_eq!(ep2i(0x80 | n), 16 + n as usize);
        }
    }

    #[test]
    fn ep2i_matches_c_macro() {
        // Verify against C: #define EP2I(ep) (((ep & 0x80) >> 3) | (ep & 0x0f))
        let c_ep2i = |ep: u8| -> usize { (((ep & 0x80) >> 3) | (ep & 0x0f)) as usize };
        for addr in 0..=255u8 {
            // Only valid endpoint addresses (bits 4-6 reserved)
            let masked = (addr & 0x80) | (addr & 0x0F);
            if masked == addr {
                assert_eq!(ep2i(addr), c_ep2i(addr), "mismatch for addr {addr:#04x}");
            }
        }
    }

    #[test]
    fn new_table_all_invalid() {
        let table = new_endpoint_table();
        for ep in &table {
            assert_eq!(ep.ep_type, TransferType::Invalid);
            assert_eq!(ep.max_packet_size, 0);
        }
    }
}
