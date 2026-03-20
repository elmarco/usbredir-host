use nusb::transfer::TransferError;
use usbredir_proto::Status;

#[derive(Debug, thiserror::Error)]
pub enum HostError {
    #[error("USB error: {0}")]
    Usb(#[from] nusb::Error),

    #[error("protocol error: {0}")]
    Protocol(#[from] usbredir_proto::Error),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("device disconnected")]
    Disconnected,

    #[error("device rejected by filter")]
    FilterRejected,

    #[error("sink closed")]
    SinkClosed,
}

pub fn transfer_status(result: &Result<(), TransferError>) -> Status {
    match result {
        Ok(()) => Status::Success,
        Err(TransferError::Cancelled) => Status::Cancelled,
        Err(TransferError::Stall) => Status::Stall,
        Err(TransferError::Disconnected) => Status::IoError,
        Err(TransferError::Fault) => Status::IoError,
        Err(TransferError::InvalidArgument) => Status::Inval,
        Err(TransferError::Unknown(_)) => Status::IoError,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn success_maps_correctly() {
        assert_eq!(transfer_status(&Ok(())), Status::Success);
    }

    #[test]
    fn error_mappings() {
        assert_eq!(
            transfer_status(&Err(TransferError::Cancelled)),
            Status::Cancelled
        );
        assert_eq!(
            transfer_status(&Err(TransferError::Stall)),
            Status::Stall
        );
        assert_eq!(
            transfer_status(&Err(TransferError::Disconnected)),
            Status::IoError
        );
        assert_eq!(
            transfer_status(&Err(TransferError::Fault)),
            Status::IoError
        );
        assert_eq!(
            transfer_status(&Err(TransferError::InvalidArgument)),
            Status::Inval
        );
        assert_eq!(
            transfer_status(&Err(TransferError::Unknown(42))),
            Status::IoError
        );
    }
}
