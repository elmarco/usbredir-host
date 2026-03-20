use usbredir_proto::TransferType;

use crate::stream::StreamHandle;

/// Convert a USB endpoint address to the 32-slot index used by usbredir.
/// Matches the C macro: `((addr & 0x80) >> 3) | (addr & 0x0f)`
#[inline]
pub fn ep2i(addr: u8) -> usize {
    (((addr & 0x80) >> 3) | (addr & 0x0f)) as usize
}

/// Convert back from EP2I index to endpoint address.
#[inline]
pub fn i2ep(i: usize) -> u8 {
    ((i as u8 & 0x10) << 3) | (i as u8 & 0x0f)
}

pub struct EndpointState {
    pub ep_type: TransferType,
    pub interface: u8,
    pub interval: u8,
    pub max_packet_size: u16,
    pub max_streams: u32,
    pub stream: Option<StreamHandle>,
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
        }
    }
}

pub type EndpointTable = [EndpointState; 32];

pub fn new_endpoint_table() -> EndpointTable {
    std::array::from_fn(|_| EndpointState::default())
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
    fn i2ep_roundtrip() {
        for addr in [0x00, 0x01, 0x02, 0x0F, 0x80, 0x81, 0x82, 0x8F] {
            assert_eq!(i2ep(ep2i(addr)), addr);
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
