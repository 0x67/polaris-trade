//! Packets a test client sends and reads.

use client_soupbintcp::{
    PacketType,
    codec::{self, LoginRequest},
    parse_packet,
};

/// Payload of message `sequence`: the sequence, then padding whose length
/// varies, so a wrong offset lands inside a packet.
pub fn payload(sequence: u64) -> Vec<u8> {
    let mut bytes = sequence.to_be_bytes().to_vec();
    bytes.resize(8 + usize::try_from(sequence % 5).unwrap(), 0xcd);
    bytes
}

/// A Login Request packet.
pub fn login_request(username: &str, password: &str, session: &str, sequence: u64) -> Vec<u8> {
    let mut packet = Vec::new();
    codec::encode_login_request(
        &mut packet,
        &LoginRequest {
            username,
            password,
            requested_session: session,
            requested_sequence: sequence,
        },
    );
    packet
}

/// Type and payload of every packet in `bytes`, which must end on a packet
/// boundary.
pub fn packets(mut bytes: &[u8]) -> Vec<(PacketType, Vec<u8>)> {
    let mut out = Vec::new();
    while !bytes.is_empty() {
        let (packet, used) = parse_packet(bytes)
            .expect("well-formed packet")
            .expect("whole packet");
        out.push((packet.ty, packet.payload.to_vec()));
        bytes = &bytes[used..];
    }
    out
}

/// Sequences of the Sequenced Data packets in `bytes`, each checked against
/// [`payload`]; any other packet fails.
pub fn data_sequences(bytes: &[u8]) -> Vec<u64> {
    packets(bytes)
        .into_iter()
        .map(|(ty, payload)| {
            assert_eq!(ty, PacketType::SequencedData);
            let sequence = u64::from_be_bytes(payload[..8].try_into().unwrap());
            assert_eq!(payload, self::payload(sequence));
            sequence
        })
        .collect()
}
