use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::{Sink, SinkExt, Stream, StreamExt};
use nusb::transfer::{
    Bulk, Buffer, ControlIn, ControlOut, ControlType, In, Interrupt, Out, Recipient,
    TransferError,
};
use nusb::{Device, Interface, MaybeFuture};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, Notify};
use tokio_util::codec::Framed;
use usbredir_proto::codec::UsbredirCodec;
use usbredir_proto::{
    Cap, Caps, DataKind, DataPacket, Endpoint, FilterResult, FilterRule, Host, Packet,
    ParserConfig, RequestKind, RequestPacket, Status, TransferType,
};

use crate::device::{build_device_connect, build_ep_info, build_interface_info, nusb_transfer_type};
use crate::endpoint::{ep2i, new_endpoint_table, round_up_packet_size, EndpointState, EndpointTable};
use crate::error::{transfer_status, HostError};
use crate::stream;

const DEFAULT_CONTROL_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_STREAM_QUEUE_DEPTH: usize = 4;
const DEFAULT_CHANNEL_CAPACITY: usize = 64;

// USB standard request constants
const USB_REQ_CLEAR_FEATURE: u8 = 0x01;
const USB_FEATURE_ENDPOINT_HALT: u16 = 0x00;
const USB_RECIP_ENDPOINT: u8 = 2;

pub struct HostConfig {
    pub version: String,
    pub caps: Caps,
    pub control_timeout: Duration,
    pub stream_queue_depth: usize,
    pub channel_capacity: usize,
}

impl Default for HostConfig {
    fn default() -> Self {
        Self {
            version: format!("usbredir-host-rs {}", env!("CARGO_PKG_VERSION")),
            caps: Caps::new()
                .with(Cap::ConnectDeviceVersion)
                .with(Cap::Filter)
                .with(Cap::DeviceDisconnectAck)
                .with(Cap::EpInfoMaxPacketSize)
                .with(Cap::Ids64Bits)
                .with(Cap::BulkLength32Bits)
                .with(Cap::BulkReceiving),
            control_timeout: DEFAULT_CONTROL_TIMEOUT,
            stream_queue_depth: DEFAULT_STREAM_QUEUE_DEPTH,
            channel_capacity: DEFAULT_CHANNEL_CAPACITY,
        }
    }
}

pub struct UsbredirHost {
    device: Device,
    speed: Option<nusb::Speed>,
    interfaces: Vec<Interface>,
    endpoints: EndpointTable,
    alt_settings: [u8; 32],
    active_config: u8,
    filter_rules: Option<Vec<FilterRule>>,
    peer_caps: Caps,
    reset: bool,
    disconnected: bool,
    wait_disconnect_ack: bool,
    disconnect_notify: Arc<Notify>,
    do_not_reset: bool,
    control_timeout: Duration,
    stream_queue_depth: usize,
    channel_capacity: usize,
    output_buffer_size: stream::OutputBufferSize,
    stats: stream::HostStats,
}

impl UsbredirHost {
    pub fn new(device: Device, speed: Option<nusb::Speed>) -> Self {
        let active_config = device
            .active_configuration()
            .map(|c| c.configuration_value())
            .unwrap_or(1);

        let desc = device.device_descriptor();
        let do_not_reset = Self::is_reset_blacklisted(desc.vendor_id(), desc.product_id());

        Self {
            device,
            speed,
            interfaces: Vec::new(),
            endpoints: new_endpoint_table(),
            alt_settings: [0; 32],
            active_config,
            filter_rules: None,
            peer_caps: Caps::new(),
            reset: false,
            disconnected: false,
            wait_disconnect_ack: false,
            disconnect_notify: Arc::new(Notify::new()),
            do_not_reset,
            control_timeout: DEFAULT_CONTROL_TIMEOUT,
            stream_queue_depth: DEFAULT_STREAM_QUEUE_DEPTH,
            channel_capacity: DEFAULT_CHANNEL_CAPACITY,
            output_buffer_size: stream::OutputBufferSize::new(),
            stats: stream::HostStats::new(),
        }
    }

    /// Returns a cloneable handle to the host's stats counters.
    pub fn stats(&self) -> stream::HostStats {
        self.stats.clone()
    }

    /// Devices that must not be reset (matches C usbredirhost_reset_blacklist).
    const RESET_BLACKLIST: &[(u16, u16)] = &[
        (0x1210, 0x001c),
        (0x2798, 0x0001),
    ];

    fn is_reset_blacklisted(vendor_id: u16, product_id: u16) -> bool {
        Self::RESET_BLACKLIST
            .iter()
            .any(|&(vid, pid)| vid == vendor_id && pid == product_id)
    }

    pub async fn run_on_transport<T: AsyncRead + AsyncWrite + Unpin>(
        mut self,
        transport: T,
        config: HostConfig,
    ) -> Result<(), HostError> {
        self.control_timeout = config.control_timeout;
        self.stream_queue_depth = config.stream_queue_depth;
        self.channel_capacity = config.channel_capacity;
        let parser_config = ParserConfig::new(&config.version).caps(config.caps);
        let codec = UsbredirCodec::<Host>::new(parser_config);
        let mut framed = Framed::new(transport, codec);

        // Flush the auto-queued Hello packet before splitting.
        // The Hello is in the parser's output buffer from Parser::new().
        // Drain it into a temp buffer, then copy to Framed's write buffer.
        let mut hello_bytes = bytes::BytesMut::new();
        let parser = framed.codec_mut().parser_mut();
        while let Some(chunk) = parser.drain() {
            hello_bytes.extend_from_slice(&chunk);
        }
        if !hello_bytes.is_empty() {
            framed.write_buffer_mut().extend_from_slice(&hello_bytes);
        }
        framed.flush().await.map_err(HostError::Protocol)?;

        let (sink, stream) = framed.split();
        self.run(stream, sink).await
    }

    pub async fn run<S, K>(
        mut self,
        mut rx: S,
        mut tx: K,
    ) -> Result<(), HostError>
    where
        S: Stream<Item = Result<Packet, usbredir_proto::Error>> + Unpin,
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        let (usb_tx, mut usb_rx) = mpsc::channel::<Packet>(self.channel_capacity);

        let result = loop {
            tokio::select! {
                item = rx.next() => {
                    match item {
                        Some(Ok(packet)) => {
                            self.stats.pkts_in.fetch_add(1, Ordering::Relaxed);
                            self.stats.bytes_in.fetch_add(
                                packet.data().map_or(0, |d| d.len()) as u64,
                                Ordering::Relaxed,
                            );
                            if let Err(e) = self.handle_guest_packet(packet, &usb_tx, &mut tx).await {
                                break Err(e);
                            }
                            if self.disconnected && !self.wait_disconnect_ack {
                                break Ok(());
                            }
                        }
                        Some(Err(e)) => {
                            #[cfg(feature = "tracing")]
                            tracing::warn!("protocol error: {e}");
                            break Err(HostError::Protocol(e));
                        }
                        None => {
                            // Guest disconnected
                            break Ok(());
                        }
                    }
                }
                Some(packet) = usb_rx.recv() => {
                    if self.disconnected {
                        continue;
                    }
                    let data_len = packet.data().map_or(0, |d| d.len()) as u64;
                    self.output_buffer_size.add(data_len);
                    self.stats.pkts_out.fetch_add(1, Ordering::Relaxed);
                    self.stats.bytes_out.fetch_add(data_len, Ordering::Relaxed);
                    if let Err(e) = tx.feed(packet).await {
                        break Err(HostError::Protocol(e));
                    }
                    // Drain any additional queued packets before flushing
                    while let Ok(packet) = usb_rx.try_recv() {
                        if !self.disconnected {
                            let data_len = packet.data().map_or(0, |d| d.len()) as u64;
                            self.output_buffer_size.add(data_len);
                            self.stats.pkts_out.fetch_add(1, Ordering::Relaxed);
                            self.stats.bytes_out.fetch_add(data_len, Ordering::Relaxed);
                            if tx.feed(packet).await.is_err() {
                                break;
                            }
                        }
                    }
                    if let Err(e) = tx.flush().await {
                        break Err(HostError::Protocol(e));
                    }
                    self.output_buffer_size.reset();
                }
                _ = self.disconnect_notify.notified(), if !self.disconnected => {
                    if let Err(e) = self.disconnect(&mut tx).await {
                        break Err(e);
                    }
                    if !self.wait_disconnect_ack {
                        break Ok(());
                    }
                }
            }
        };

        // Always clean up: cancel streams and release interfaces
        self.cancel_all_streams().await;
        self.interfaces.clear();
        result
    }

    async fn send<K>(
        tx: &mut K,
        packet: Packet,
    ) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        tx.send(packet).await.map_err(HostError::Protocol)
    }

    async fn handle_guest_packet<K>(
        &mut self,
        packet: Packet,
        usb_tx: &mpsc::Sender<Packet>,
        tx: &mut K,
    ) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        match packet {
            Packet::Hello { caps, .. } => {
                self.handle_hello(caps, usb_tx, tx).await?;
            }
            Packet::Request(req) => {
                self.handle_request(req, usb_tx, tx).await?;
            }
            Packet::Data(data) => {
                self.handle_data(data, tx).await?;
            }
            Packet::FilterReject => {
                return Err(HostError::FilterRejected);
            }
            Packet::FilterFilter { rules } => {
                self.handle_filter_filter(rules, tx).await?;
            }
            Packet::DeviceDisconnectAck => {
                self.wait_disconnect_ack = false;
            }
            _ => {
                #[cfg(feature = "tracing")]
                tracing::warn!("unexpected packet: {packet}");
            }
        }
        Ok(())
    }

    async fn handle_hello<K>(
        &mut self,
        peer_caps: Caps,
        usb_tx: &mpsc::Sender<Packet>,
        tx: &mut K,
    ) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        self.peer_caps = peer_caps;
        self.claim_interfaces().await?;
        self.send_device_info(tx).await?;
        let _ = usb_tx;
        Ok(())
    }

    async fn claim_interfaces(&mut self) -> Result<(), HostError> {
        self.interfaces.clear();

        let config = match self.device.active_configuration() {
            Ok(c) => c,
            Err(e) => return Err(HostError::Usb(e.into())),
        };

        let iface_numbers: Vec<u8> = config
            .interfaces()
            .map(|i| i.interface_number())
            .collect();

        for iface_num in iface_numbers {
            match self.device.detach_and_claim_interface(iface_num).wait() {
                Ok(iface) => {
                    #[cfg(feature = "tracing")]
                    tracing::debug!("claimed interface {iface_num}");
                    self.interfaces.push(iface);
                }
                Err(e) => {
                    #[cfg(feature = "tracing")]
                    tracing::warn!("failed to claim interface {iface_num}: {e}");
                    let _ = e;
                }
            }
        }

        self.update_endpoints();
        Ok(())
    }

    fn update_endpoints(&mut self) {
        // Reset all endpoints
        self.endpoints = new_endpoint_table();

        let config = match self.device.active_configuration() {
            Ok(c) => c,
            Err(_) => return,
        };

        for iface_group in config.interfaces() {
            let iface_num = iface_group.interface_number();
            if iface_num as usize >= self.alt_settings.len() {
                continue;
            }
            let alt = self.alt_settings[iface_num as usize];
            let desc = iface_group
                .alt_settings()
                .find(|d| d.alternate_setting() == alt)
                .unwrap_or_else(|| iface_group.first_alt_setting());

            for ep in desc.endpoints() {
                let idx = ep2i(ep.address());
                self.endpoints[idx] = EndpointState {
                    ep_type: nusb_transfer_type(ep.transfer_type()),
                    interface: iface_num,
                    interval: ep.interval(),
                    max_packet_size: ep.max_packet_size() as u16,
                    max_streams: 0,
                    stream: None,
                    iso_out_tx: None,
                };
            }
        }
    }

    async fn send_device_info<K>(&self, tx: &mut K) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        let config = match self.device.active_configuration() {
            Ok(c) => c,
            Err(e) => return Err(HostError::Usb(e.into())),
        };

        let iface_info = build_interface_info(&config, &self.alt_settings);
        let ep_info = build_ep_info(&config, &self.alt_settings);
        let dev_connect = build_device_connect(&self.device, self.speed);

        Self::send(tx, Packet::interface_info(iface_info)).await?;
        Self::send(tx, Packet::ep_info(ep_info)).await?;
        Self::send(tx, Packet::device_connect(dev_connect)).await?;

        Ok(())
    }

    async fn handle_request<K>(
        &mut self,
        req: RequestPacket,
        usb_tx: &mpsc::Sender<Packet>,
        tx: &mut K,
    ) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        if self.disconnected {
            return Ok(());
        }

        let id = req.id;
        match req.kind {
            RequestKind::Reset => {
                self.handle_reset().await;
            }
            RequestKind::SetConfiguration { configuration } => {
                self.handle_set_configuration(id, configuration, usb_tx, tx)
                    .await?;
            }
            RequestKind::GetConfiguration => {
                Self::send(
                    tx,
                    Packet::configuration_status(id, Status::Success, self.active_config),
                )
                .await?;
            }
            RequestKind::SetAltSetting { interface, alt } => {
                self.handle_set_alt_setting(id, interface, alt, usb_tx, tx)
                    .await?;
            }
            RequestKind::GetAltSetting { interface } => {
                if interface >= 32
                    || !self
                        .interfaces
                        .iter()
                        .any(|i| i.interface_number() == interface)
                {
                    Self::send(
                        tx,
                        Packet::alt_setting_status(id, Status::Inval, interface, 0),
                    )
                    .await?;
                } else {
                    let alt = self.alt_settings[interface as usize];
                    Self::send(
                        tx,
                        Packet::alt_setting_status(id, Status::Success, interface, alt),
                    )
                    .await?;
                }
            }
            RequestKind::StartIsoStream {
                endpoint,
                pkts_per_urb,
                no_urbs,
            } => {
                self.handle_start_iso_stream(id, endpoint, pkts_per_urb, no_urbs, usb_tx, tx)
                    .await?;
            }
            RequestKind::StopIsoStream { endpoint } => {
                self.handle_stop_iso_stream(id, endpoint, tx).await?;
            }
            RequestKind::StartInterruptReceiving { endpoint } => {
                self.handle_start_interrupt_receiving(id, endpoint, usb_tx, tx)
                    .await?;
            }
            RequestKind::StopInterruptReceiving { endpoint } => {
                self.handle_stop_interrupt_receiving(id, endpoint, tx)
                    .await?;
            }
            RequestKind::AllocBulkStreams {
                endpoints,
                no_streams,
            } => {
                // USB 3.0 bulk streams not supported by nusb
                Self::send(
                    tx,
                    Packet::bulk_streams_status(id, endpoints, no_streams, Status::IoError),
                )
                .await?;
            }
            RequestKind::FreeBulkStreams { endpoints } => {
                Self::send(
                    tx,
                    Packet::bulk_streams_status(id, endpoints, 0, Status::Success),
                )
                .await?;
            }
            RequestKind::CancelDataPacket => {
                // Cancel is best-effort; we don't track individual one-shot transfers
            }
            RequestKind::StartBulkReceiving {
                stream_id,
                bytes_per_transfer,
                endpoint,
                no_transfers,
            } => {
                self.handle_start_bulk_receiving(
                    id,
                    stream_id,
                    bytes_per_transfer,
                    endpoint,
                    no_transfers,
                    usb_tx,
                    tx,
                )
                .await?;
            }
            RequestKind::StopBulkReceiving {
                stream_id,
                endpoint,
            } => {
                self.handle_stop_bulk_receiving(id, stream_id, endpoint, tx)
                    .await?;
            }
            _ => {
                #[cfg(feature = "tracing")]
                tracing::warn!("unhandled request: {}", req.kind);
            }
        }
        Ok(())
    }

    #[cfg_attr(feature = "tracing", tracing::instrument(skip_all))]
    async fn handle_reset(&mut self) {
        // Reset is fire-and-forget in the usbredir protocol — no response is sent.
        if self.disconnected || self.reset || self.do_not_reset {
            return;
        }

        // Cancel pending streams and reset the device.
        self.cancel_all_streams().await;

        match self.device.reset().wait() {
            Ok(()) => {
                self.reset = true;

                // USBDEVFS_RESET causes the kernel to unbind usbfs from all interfaces
                // (because usbfs_driver has no pre_reset/post_reset methods) and then
                // rebind kernel drivers. We must re-claim interfaces immediately so that
                // subsequent control transfers targeting interfaces don't get EBUSY from
                // the kernel's auto-claim failing against the rebound kernel drivers.
                self.interfaces.clear();
                if let Err(_e) = self.claim_interfaces().await {
                    #[cfg(feature = "tracing")]
                    tracing::warn!("failed to re-claim interfaces after reset: {_e}");
                }
            }
            Err(_e) => {
                #[cfg(feature = "tracing")]
                tracing::warn!("device reset failed: {_e}");
            }
        }
    }

    #[cfg_attr(feature = "tracing", tracing::instrument(skip_all, fields(id, configuration)))]
    async fn handle_set_configuration<K>(
        &mut self,
        id: u64,
        configuration: u8,
        _usb_tx: &mpsc::Sender<Packet>,
        tx: &mut K,
    ) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        self.reset = false;

        // Same config — no-op, just return success
        if configuration == self.active_config {
            return Self::send(
                tx,
                Packet::configuration_status(id, Status::Success, self.active_config),
            )
            .await;
        }

        // Cancel all streams and release interfaces before changing configuration
        self.cancel_all_streams().await;

        // Detach kernel drivers from all interfaces before releasing our claims.
        // This prevents the race where kernel drivers rebind between
        // interface release and set_configuration, causing EBUSY.
        if let Ok(config) = self.device.active_configuration() {
            for iface in config.interfaces() {
                let _ = self.device.detach_kernel_driver(iface.interface_number());
            }
        }

        self.interfaces.clear();

        let status = match self.device.set_configuration(configuration).wait() {
            Ok(()) => {
                #[cfg(feature = "tracing")]
                tracing::debug!("set configuration {configuration}");
                self.active_config = configuration;
                Status::Success
            }
            Err(_) => Status::IoError,
        };

        // Always re-claim interfaces (old config is already released)
        self.alt_settings = [0; 32];
        if let Err(e) = self.claim_interfaces().await {
            #[cfg(feature = "tracing")]
            tracing::warn!("failed to re-claim interfaces: {e}");
            let _ = e;
        }

        // Send updated info
        if status == Status::Success {
            self.send_device_info_without_connect(tx).await?;
        }

        Self::send(tx, Packet::configuration_status(id, status, self.active_config)).await
    }

    async fn send_device_info_without_connect<K>(&self, tx: &mut K) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        let config = match self.device.active_configuration() {
            Ok(c) => c,
            Err(_) => return Ok(()),
        };

        let iface_info = build_interface_info(&config, &self.alt_settings);
        let ep_info = build_ep_info(&config, &self.alt_settings);

        Self::send(tx, Packet::interface_info(iface_info)).await?;
        Self::send(tx, Packet::ep_info(ep_info)).await?;
        Ok(())
    }

    #[cfg_attr(feature = "tracing", tracing::instrument(skip_all, fields(id, interface, alt)))]
    async fn handle_set_alt_setting<K>(
        &mut self,
        id: u64,
        interface: u8,
        alt: u8,
        _usb_tx: &mpsc::Sender<Packet>,
        tx: &mut K,
    ) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        self.reset = false;

        // Cancel streams on endpoints belonging to this interface
        self.cancel_interface_streams(interface).await;

        if interface as usize >= self.alt_settings.len() {
            return Self::send(
                tx,
                Packet::alt_setting_status(id, Status::Inval, interface, alt),
            )
            .await;
        }

        let status = if let Some(iface) = self
            .interfaces
            .iter()
            .find(|i| i.interface_number() == interface)
        {
            // Always call set_alt_setting (even if same) to reset data toggles
            match iface.set_alt_setting(alt).wait() {
                Ok(()) => {
                    #[cfg(feature = "tracing")]
                    tracing::debug!("set alt setting: iface={interface} alt={alt}");
                    self.alt_settings[interface as usize] = alt;
                    self.update_endpoints();
                    Status::Success
                }
                Err(_) => Status::IoError,
            }
        } else {
            Status::IoError
        };

        if status == Status::Success {
            self.send_device_info_without_connect(tx).await?;
        }

        Self::send(tx, Packet::alt_setting_status(id, status, interface, alt)).await
    }

    async fn handle_data<K>(
        &mut self,
        data: DataPacket,
        tx: &mut K,
    ) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        if self.disconnected {
            return Ok(());
        }

        match &data.kind {
            DataKind::Control { .. } => {
                self.handle_control_packet(data, tx).await?;
            }
            DataKind::Bulk { .. } => {
                self.handle_bulk_packet(data, tx).await?;
            }
            DataKind::Interrupt { .. } => {
                self.handle_interrupt_packet(data, tx).await?;
            }
            DataKind::Iso { .. } => {
                self.handle_iso_packet(data, tx).await?;
            }
            _ => {
                #[cfg(feature = "tracing")]
                tracing::warn!("unhandled data packet: {data}");
            }
        }
        Ok(())
    }

    #[cfg_attr(feature = "tracing", tracing::instrument(skip_all, fields(id = data.id, ep = %data.endpoint)))]
    async fn handle_control_packet<K>(
        &mut self,
        data: DataPacket,
        tx: &mut K,
    ) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        let DataKind::Control {
            request,
            requesttype,
            value,
            index,
            length,
        } = data.kind
        else {
            return Ok(());
        };

        self.reset = false;

        let ep = data.endpoint;
        let id = data.id;

        // Decode bmRequestType fields
        let control_type = match (requesttype >> 5) & 0x03 {
            0 => ControlType::Standard,
            1 => ControlType::Class,
            2 => ControlType::Vendor,
            _ => ControlType::Vendor,
        };
        let recipient = match requesttype & 0x0f {
            0 => Recipient::Device,
            1 => Recipient::Interface,
            2 => Recipient::Endpoint,
            _ => Recipient::Other,
        };

        // Intercept CLEAR_FEATURE(ENDPOINT_HALT) and use clear_halt
        if recipient == Recipient::Endpoint
            && request == USB_REQ_CLEAR_FEATURE
            && value == USB_FEATURE_ENDPOINT_HALT
            && !ep.is_input()
        {
            let ep_addr = (index & 0xff) as u8;
            let status = self.clear_halt(ep_addr);
            return Self::send(
                tx,
                Packet::control_packet(
                    id,
                    ep,
                    request,
                    requesttype,
                    status,
                    value,
                    index,
                    0,
                    Bytes::new(),
                ),
            )
            .await;
        }

        // Find the interface to use for the control transfer
        let iface = self.find_interface_for_control(requesttype, index);

        if ep.is_input() {
            // Control IN: device-to-host
            let result = if let Some(iface) = iface {
                iface
                    .control_in(
                        ControlIn {
                            control_type,
                            recipient,
                            request,
                            value,
                            index,
                            length,
                        },
                        self.control_timeout,
                    )
                    .await
            } else {
                Err(TransferError::InvalidArgument)
            };

            let (status, resp_data) = match result {
                Ok(buf) => (Status::Success, Bytes::from(buf)),
                Err(e) => (transfer_status(&Err(e)), Bytes::new()),
            };

            debug_assert!(resp_data.len() <= u16::MAX as usize, "control response data exceeds u16::MAX");
            Self::send(
                tx,
                Packet::control_packet(
                    id,
                    ep,
                    request,
                    requesttype,
                    status,
                    value,
                    index,
                    resp_data.len() as u16,
                    resp_data,
                ),
            )
            .await?;
        } else {
            // Control OUT: host-to-device
            let result = if let Some(iface) = iface {
                iface
                    .control_out(
                        ControlOut {
                            control_type,
                            recipient,
                            request,
                            value,
                            index,
                            data: &data.data,
                        },
                        self.control_timeout,
                    )
                    .await
            } else {
                Err(TransferError::InvalidArgument)
            };

            let status = transfer_status(&result);

            Self::send(
                tx,
                Packet::control_packet(id, ep, request, requesttype, status, value, index, 0, Bytes::new()),
            )
            .await?;
        }

        Ok(())
    }

    fn clear_halt(&self, ep_addr: u8) -> Status {
        let idx = ep2i(ep_addr);
        let iface_num = self.endpoints[idx].interface;
        let iface = match self
            .interfaces
            .iter()
            .find(|i| i.interface_number() == iface_num)
        {
            Some(i) => i,
            None => return Status::IoError,
        };

        let is_in = ep_addr & 0x80 != 0;
        let ep_type = self.endpoints[idx].ep_type;

        let result = match (ep_type, is_in) {
            (TransferType::Bulk, true) => iface
                .endpoint::<Bulk, In>(ep_addr)
                .and_then(|mut e| e.clear_halt().wait()),
            (TransferType::Bulk, false) => iface
                .endpoint::<Bulk, Out>(ep_addr)
                .and_then(|mut e| e.clear_halt().wait()),
            (TransferType::Interrupt, true) => iface
                .endpoint::<Interrupt, In>(ep_addr)
                .and_then(|mut e| e.clear_halt().wait()),
            (TransferType::Interrupt, false) => iface
                .endpoint::<Interrupt, Out>(ep_addr)
                .and_then(|mut e| e.clear_halt().wait()),
            _ => return Status::IoError,
        };

        match result {
            Ok(()) => Status::Success,
            Err(_) => Status::IoError,
        }
    }

    fn find_interface_for_control(&self, requesttype: u8, index: u16) -> Option<&Interface> {
        let recipient = requesttype & 0x0f;
        match recipient {
            // Interface recipient: index is the interface number
            1 => {
                let iface_num = (index & 0xff) as u8;
                self.interfaces
                    .iter()
                    .find(|i| i.interface_number() == iface_num)
            }
            // Endpoint recipient: find by endpoint's interface
            USB_RECIP_ENDPOINT => {
                let ep_addr = (index & 0xff) as u8;
                let idx = ep2i(ep_addr);
                let iface_num = self.endpoints[idx].interface;
                self.interfaces
                    .iter()
                    .find(|i| i.interface_number() == iface_num)
            }
            // Device recipient or other: use first interface
            _ => self.interfaces.first(),
        }
    }

    #[cfg_attr(feature = "tracing", tracing::instrument(skip_all, fields(id = data.id, ep = %data.endpoint)))]
    async fn handle_bulk_packet<K>(
        &mut self,
        data: DataPacket,
        tx: &mut K,
    ) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        let DataKind::Bulk {
            length, stream_id, ..
        } = data.kind
        else {
            return Ok(());
        };

        self.reset = false;

        let ep = data.endpoint;
        let id = data.id;
        let ep_addr = ep.raw();
        let idx = ep2i(ep_addr);
        let iface_num = self.endpoints[idx].interface;
        let max_pkt = self.endpoints[idx].max_packet_size;

        let iface = match self
            .interfaces
            .iter()
            .find(|i| i.interface_number() == iface_num)
        {
            Some(i) => i,
            None => {
                Self::send(
                    tx,
                    Packet::bulk_packet(id, ep, Status::IoError, 0, stream_id, Bytes::new()),
                )
                .await?;
                return Ok(());
            }
        };

        if ep.is_input() {
            // Bulk IN
            let mut ep_handle = match iface.endpoint::<Bulk, In>(ep_addr) {
                Ok(e) => e,
                Err(_) => {
                    Self::send(
                        tx,
                        Packet::bulk_packet(id, ep, Status::IoError, 0, stream_id, Bytes::new()),
                    )
                    .await?;
                    return Ok(());
                }
            };

            let buf_size = round_up_packet_size(length as usize, max_pkt as usize);
            ep_handle.submit(Buffer::new(buf_size));
            let completion = ep_handle.next_complete().await;
            let status = transfer_status(&completion.status);
            let actual = completion.actual_len;
            let resp_data = if actual > 0 {
                Bytes::copy_from_slice(&completion.buffer[..actual])
            } else {
                Bytes::new()
            };

            Self::send(
                tx,
                Packet::bulk_packet(id, ep, status, actual as u32, stream_id, resp_data),
            )
            .await?;
        } else {
            // Bulk OUT
            let mut ep_handle = match iface.endpoint::<Bulk, Out>(ep_addr) {
                Ok(e) => e,
                Err(_) => {
                    Self::send(
                        tx,
                        Packet::bulk_packet(id, ep, Status::IoError, 0, stream_id, Bytes::new()),
                    )
                    .await?;
                    return Ok(());
                }
            };

            let buf = Buffer::from(data.data.to_vec());
            ep_handle.submit(buf);
            let completion = ep_handle.next_complete().await;
            let status = transfer_status(&completion.status);

            Self::send(
                tx,
                Packet::bulk_packet(id, ep, status, completion.actual_len as u32, stream_id, Bytes::new()),
            )
            .await?;
        }

        Ok(())
    }

    #[cfg_attr(feature = "tracing", tracing::instrument(skip_all, fields(id = data.id, ep = %data.endpoint)))]
    async fn handle_interrupt_packet<K>(
        &mut self,
        data: DataPacket,
        tx: &mut K,
    ) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        let DataKind::Interrupt { length: _ } = data.kind else {
            return Ok(());
        };

        self.reset = false;

        let ep = data.endpoint;
        let id = data.id;
        let ep_addr = ep.raw();
        let idx = ep2i(ep_addr);
        let iface_num = self.endpoints[idx].interface;
        let iface = match self
            .interfaces
            .iter()
            .find(|i| i.interface_number() == iface_num)
        {
            Some(i) => i,
            None => {
                Self::send(
                    tx,
                    Packet::interrupt_packet(id, ep, Status::IoError, 0, Bytes::new()),
                )
                .await?;
                return Ok(());
            }
        };

        // Interrupt OUT only (IN is handled via streaming)
        if ep.is_output() {
            let mut ep_handle = match iface.endpoint::<Interrupt, Out>(ep_addr) {
                Ok(e) => e,
                Err(_) => {
                    Self::send(
                        tx,
                        Packet::interrupt_packet(id, ep, Status::IoError, 0, Bytes::new()),
                    )
                    .await?;
                    return Ok(());
                }
            };

            let buf = Buffer::from(data.data.to_vec());
            ep_handle.submit(buf);
            let completion = ep_handle.next_complete().await;
            let status = transfer_status(&completion.status);

            Self::send(
                tx,
                Packet::interrupt_packet(id, ep, status, 0, Bytes::new()),
            )
            .await?;
        }

        Ok(())
    }

    async fn handle_start_interrupt_receiving<K>(
        &mut self,
        id: u64,
        endpoint: Endpoint,
        usb_tx: &mpsc::Sender<Packet>,
        tx: &mut K,
    ) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        let ep_addr = endpoint.raw();
        let idx = ep2i(ep_addr);

        // Stop any existing stream
        if let Some(mut handle) = self.endpoints[idx].stream.take() {
            handle.stop().await;
        }

        let iface_num = self.endpoints[idx].interface;
        let max_pkt = self.endpoints[idx].max_packet_size;

        let status = if let Some(iface) = self
            .interfaces
            .iter()
            .find(|i| i.interface_number() == iface_num)
        {
            let handle = stream::spawn_interrupt_stream(
                iface.clone(),
                ep_addr,
                max_pkt,
                self.stream_queue_depth,
                usb_tx.clone(),
                self.disconnect_notify.clone(),
            );
            self.endpoints[idx].stream = Some(handle);
            Status::Success
        } else {
            Status::IoError
        };

        Self::send(
            tx,
            Packet::interrupt_receiving_status(id, status, endpoint),
        )
        .await
    }

    async fn handle_stop_interrupt_receiving<K>(
        &mut self,
        id: u64,
        endpoint: Endpoint,
        tx: &mut K,
    ) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        let idx = ep2i(endpoint.raw());
        if let Some(mut handle) = self.endpoints[idx].stream.take() {
            handle.stop().await;
        }

        Self::send(
            tx,
            Packet::interrupt_receiving_status(id, Status::Success, endpoint),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_start_iso_stream<K>(
        &mut self,
        id: u64,
        endpoint: Endpoint,
        pkts_per_urb: u8,
        no_urbs: u8,
        usb_tx: &mpsc::Sender<Packet>,
        tx: &mut K,
    ) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        let ep_addr = endpoint.raw();
        let idx = ep2i(ep_addr);

        // Stop any existing stream
        if let Some(mut handle) = self.endpoints[idx].stream.take() {
            handle.stop().await;
        }
        self.endpoints[idx].iso_out_tx = None;

        let iface_num = self.endpoints[idx].interface;
        let max_pkt = self.endpoints[idx].max_packet_size;

        let status = if let Some(iface) = self
            .interfaces
            .iter()
            .find(|i| i.interface_number() == iface_num)
        {
            if endpoint.is_input() {
                // ISO IN: spawn reader stream that sends data to guest
                let handle = stream::spawn_iso_stream(
                    iface.clone(),
                    ep_addr,
                    pkts_per_urb,
                    no_urbs,
                    max_pkt,
                    self.stream_queue_depth,
                    usb_tx.clone(),
                    self.disconnect_notify.clone(),
                    self.output_buffer_size.clone(),
                    self.stats.clone(),
                );
                self.endpoints[idx].stream = Some(handle);
            } else {
                // ISO OUT: spawn buffered writer stream that receives data from guest
                let (iso_tx, iso_rx) = mpsc::channel(
                    pkts_per_urb as usize * no_urbs as usize,
                );
                let handle = stream::spawn_iso_out_stream(
                    iface.clone(),
                    ep_addr,
                    pkts_per_urb as usize,
                    no_urbs as usize,
                    max_pkt,
                    iso_rx,
                    self.disconnect_notify.clone(),
                );
                self.endpoints[idx].stream = Some(handle);
                self.endpoints[idx].iso_out_tx = Some(iso_tx);
            }
            Status::Success
        } else {
            Status::IoError
        };

        Self::send(tx, Packet::iso_stream_status(id, status, endpoint)).await
    }

    async fn handle_stop_iso_stream<K>(
        &mut self,
        id: u64,
        endpoint: Endpoint,
        tx: &mut K,
    ) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        let idx = ep2i(endpoint.raw());
        self.endpoints[idx].iso_out_tx = None;
        if let Some(mut handle) = self.endpoints[idx].stream.take() {
            handle.stop().await;
        }

        Self::send(tx, Packet::iso_stream_status(id, Status::Success, endpoint)).await
    }

    #[cfg_attr(feature = "tracing", tracing::instrument(skip_all, fields(id = data.id, ep = %data.endpoint)))]
    async fn handle_iso_packet<K>(
        &mut self,
        data: DataPacket,
        tx: &mut K,
    ) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        let DataKind::Iso { length: _ } = data.kind else {
            return Ok(());
        };

        let ep = data.endpoint;
        let id = data.id;
        let ep_addr = ep.raw();
        let idx = ep2i(ep_addr);

        // ISO OUT: send data to the buffered stream task
        if ep.is_output() {
            if let Some(iso_tx) = &self.endpoints[idx].iso_out_tx {
                let pkt = stream::IsoOutPacket {
                    id,
                    data: data.data,
                };
                if iso_tx.try_send(pkt).is_err() {
                    #[cfg(feature = "tracing")]
                    tracing::warn!("iso out channel full or closed on ep {ep_addr:#04x}");
                }
            } else {
                #[cfg(feature = "tracing")]
                tracing::warn!("iso out packet for ep {ep_addr:#04x} without active stream");
                Self::send(
                    tx,
                    Packet::iso_packet(id, ep, Status::Inval, 0, Bytes::new()),
                )
                .await?;
            }
        }

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_start_bulk_receiving<K>(
        &mut self,
        id: u64,
        stream_id: u32,
        bytes_per_transfer: u32,
        endpoint: Endpoint,
        no_transfers: u8,
        usb_tx: &mpsc::Sender<Packet>,
        tx: &mut K,
    ) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        let ep_addr = endpoint.raw();
        let idx = ep2i(ep_addr);

        // Stop any existing stream
        if let Some(mut handle) = self.endpoints[idx].stream.take() {
            handle.stop().await;
        }

        let iface_num = self.endpoints[idx].interface;
        let max_pkt = self.endpoints[idx].max_packet_size;

        let status = if let Some(iface) = self
            .interfaces
            .iter()
            .find(|i| i.interface_number() == iface_num)
        {
            let handle = stream::spawn_bulk_stream(
                iface.clone(),
                ep_addr,
                bytes_per_transfer,
                no_transfers,
                stream_id,
                max_pkt,
                self.stream_queue_depth,
                usb_tx.clone(),
                self.disconnect_notify.clone(),
            );
            self.endpoints[idx].stream = Some(handle);
            Status::Success
        } else {
            Status::IoError
        };

        Self::send(
            tx,
            Packet::bulk_receiving_status(id, stream_id, endpoint, status),
        )
        .await
    }

    async fn handle_stop_bulk_receiving<K>(
        &mut self,
        id: u64,
        stream_id: u32,
        endpoint: Endpoint,
        tx: &mut K,
    ) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        let idx = ep2i(endpoint.raw());
        if let Some(mut handle) = self.endpoints[idx].stream.take() {
            handle.stop().await;
        }

        Self::send(
            tx,
            Packet::bulk_receiving_status(id, stream_id, endpoint, Status::Success),
        )
        .await
    }

    async fn handle_filter_filter<K>(
        &mut self,
        rules: Vec<FilterRule>,
        tx: &mut K,
    ) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        // Check device against filter before storing
        let desc = self.device.device_descriptor();
        let config = self.device.active_configuration().ok();
        let iface_classes: Vec<(u8, u8, u8)> = config
            .iter()
            .flat_map(|c| {
                c.interfaces().map(|iface_group| {
                    let iface_num = iface_group.interface_number();
                    let alt = if (iface_num as usize) < self.alt_settings.len() {
                        self.alt_settings[iface_num as usize]
                    } else {
                        0
                    };
                    let desc = iface_group
                        .alt_settings()
                        .find(|d| d.alternate_setting() == alt)
                        .unwrap_or_else(|| iface_group.first_alt_setting());
                    (desc.class(), desc.subclass(), desc.protocol())
                })
            })
            .collect();

        let dev_info = usbredir_proto::DeviceInfo {
            device_class: desc.class(),
            vendor_id: desc.vendor_id(),
            product_id: desc.product_id(),
            device_version_bcd: desc.device_version(),
            interfaces: &iface_classes,
        };

        let should_disconnect = matches!(
            usbredir_proto::filter::check(
                &rules,
                &dev_info,
                usbredir_proto::CheckFlags::empty(),
            ),
            Ok(FilterResult::Deny)
        );

        self.filter_rules = Some(rules);

        if should_disconnect {
            self.disconnect(tx).await?;
        }

        Ok(())
    }

    #[cfg_attr(feature = "tracing", tracing::instrument(skip_all))]
    async fn disconnect<K>(&mut self, tx: &mut K) -> Result<(), HostError>
    where
        K: Sink<Packet, Error = usbredir_proto::Error> + Unpin,
    {
        #[cfg(feature = "tracing")]
        tracing::info!("device disconnected");
        self.cancel_all_streams().await;
        self.interfaces.clear();
        self.disconnected = true;
        Self::send(tx, Packet::DeviceDisconnect).await?;
        self.wait_disconnect_ack = true;
        Ok(())
    }

    async fn cancel_all_streams(&mut self) {
        for ep_state in self.endpoints.iter_mut() {
            ep_state.iso_out_tx = None;
            if let Some(mut handle) = ep_state.stream.take() {
                handle.stop().await;
            }
        }
    }

    async fn cancel_interface_streams(&mut self, interface: u8) {
        for ep_state in self.endpoints.iter_mut() {
            if ep_state.interface == interface {
                ep_state.iso_out_tx = None;
                if let Some(mut handle) = ep_state.stream.take() {
                    handle.stop().await;
                }
            }
        }
    }
}
