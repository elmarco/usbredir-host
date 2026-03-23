use nusb::descriptors::ConfigurationDescriptor;
use nusb::Device;
use usbredir_proto::{DeviceConnectInfo, EpInfoData, InterfaceInfoData, Speed, TransferType};

use crate::endpoint::ep2i;

pub fn nusb_speed(speed: Option<nusb::Speed>) -> Speed {
    match speed {
        Some(nusb::Speed::Low) => Speed::Low,
        Some(nusb::Speed::Full) => Speed::Full,
        Some(nusb::Speed::High) => Speed::High,
        Some(nusb::Speed::Super) => Speed::Super,
        Some(nusb::Speed::SuperPlus) => Speed::Super,
        None => Speed::Unknown,
        _ => Speed::Unknown,
    }
}

pub fn nusb_transfer_type(tt: nusb::descriptors::TransferType) -> TransferType {
    match tt {
        nusb::descriptors::TransferType::Control => TransferType::Control,
        nusb::descriptors::TransferType::Isochronous => TransferType::Iso,
        nusb::descriptors::TransferType::Bulk => TransferType::Bulk,
        nusb::descriptors::TransferType::Interrupt => TransferType::Interrupt,
    }
}

pub fn build_device_connect(device: &Device, speed: Option<nusb::Speed>) -> DeviceConnectInfo {
    let desc = device.device_descriptor();
    DeviceConnectInfo {
        speed: nusb_speed(speed),
        device_class: desc.class(),
        device_subclass: desc.subclass(),
        device_protocol: desc.protocol(),
        vendor_id: desc.vendor_id(),
        product_id: desc.product_id(),
        device_version_bcd: desc.device_version(),
    }
}

pub fn build_interface_info(
    config: &ConfigurationDescriptor,
    alt_settings: &[u8; 32],
) -> InterfaceInfoData {
    let mut info = InterfaceInfoData {
        interface_count: 0,
        interface: [0; 32],
        interface_class: [0; 32],
        interface_subclass: [0; 32],
        interface_protocol: [0; 32],
    };

    for iface_group in config.interfaces() {
        let iface_num = iface_group.interface_number();
        if iface_num as usize >= 32 {
            continue;
        }
        let alt = alt_settings[iface_num as usize];
        let desc = iface_group
            .alt_settings()
            .find(|d| d.alternate_setting() == alt)
            .unwrap_or_else(|| iface_group.first_alt_setting());

        let idx = info.interface_count as usize;
        if idx >= 32 {
            break;
        }
        info.interface[idx] = iface_num;
        info.interface_class[idx] = desc.class();
        info.interface_subclass[idx] = desc.subclass();
        info.interface_protocol[idx] = desc.protocol();
        info.interface_count += 1;
    }

    info
}

pub fn build_ep_info(
    config: &ConfigurationDescriptor,
    alt_settings: &[u8; 32],
) -> EpInfoData {
    let mut info = EpInfoData {
        ep_type: [TransferType::Invalid; 32],
        interval: [0; 32],
        interface: [0; 32],
        max_packet_size: [0; 32],
        max_streams: [0; 32],
    };

    for iface_group in config.interfaces() {
        let iface_num = iface_group.interface_number();
        if iface_num as usize >= 32 {
            continue;
        }
        let alt = alt_settings[iface_num as usize];
        let desc = iface_group
            .alt_settings()
            .find(|d| d.alternate_setting() == alt)
            .unwrap_or_else(|| iface_group.first_alt_setting());

        for ep in desc.endpoints() {
            let idx = ep2i(ep.address());
            info.ep_type[idx] = nusb_transfer_type(ep.transfer_type());
            info.interval[idx] = ep.interval();
            info.interface[idx] = iface_num;
            info.max_packet_size[idx] = ep.max_packet_size() as u16;
        }
    }

    info
}
