//! Hand-written parity baseline for the fixture feed, transcribed from the
//! field list in `schema.yaml` by offset. Never generated: the generated view
//! layer is checked against it.

/// dispatch a fixed-size wire row to its owned decoder. `data` is the full row
/// with the type byte at `data[0]`. Unknown bytes return `None`.
pub fn decode_owned(msg_type: u8, data: &[u8]) -> Option<OwnedMessage> {
    match msg_type {
        b'Q' => Some(OwnedMessage::Quote(QuoteOwned::decode(data))),
        b'H' => Some(OwnedMessage::Halt(HaltOwned::decode(data))),
        b'A' => Some(OwnedMessage::Auction(AuctionOwned::decode(data))),
        _ => None,
    }
}

/// owned message, one variant per fixed kind of the fixture.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnedMessage {
    Quote(QuoteOwned),
    Halt(HaltOwned),
    Auction(AuctionOwned),
}

/// `Q` Quote, 11B.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuoteOwned {
    pub status: u8,
    pub time_in_force: i8,
    pub board: [u8; 4],
    pub lots: u32,
}

impl QuoteOwned {
    fn decode(data: &[u8]) -> Self {
        assert_eq!(data.len(), 11, "Quote wire row wrong length");
        Self {
            status: data[1],
            time_in_force: data[2] as i8,
            board: data[3..7].try_into().unwrap(),
            lots: u32::from_be_bytes(data[7..11].try_into().unwrap()),
        }
    }
}

/// `H` Halt, 2B.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HaltOwned {
    pub reason: u8,
}

impl HaltOwned {
    fn decode(data: &[u8]) -> Self {
        assert_eq!(data.len(), 2, "Halt wire row wrong length");
        Self { reason: data[1] }
    }
}

/// `A` Auction, 2B.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuctionOwned {
    pub phase: u8,
}

impl AuctionOwned {
    fn decode(data: &[u8]) -> Self {
        assert_eq!(data.len(), 2, "Auction wire row wrong length");
        Self { phase: data[1] }
    }
}
