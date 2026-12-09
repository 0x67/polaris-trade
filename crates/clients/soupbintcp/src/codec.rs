//! Logical packet framing: `Length[2 BE u16]` + `Type[1]` + `Payload[Length-1]`.
//! Pure codec, no I/O, no config: caller holds partial packets in own buffer
//! and re-calls `parse_packet` once more bytes land. Encoders cover both ends
//! of the protocol, so a server and the client share one codec.

use core::fmt;

use bytes::BufMut;

use crate::error::SoupBinError;

/// Largest payload one packet carries: `u16` length prefix counts type byte too.
pub const MAX_PAYLOAD: usize = 65_534;

const USERNAME_LEN: usize = 6;
const PASSWORD_LEN: usize = 10;
const SESSION_LEN: usize = 10;
const SEQUENCE_LEN: usize = 20;
const LOGIN_REQUEST_LEN: u16 = 46;
const LOGIN_ACCEPTED_LEN: u16 = 30;

/// One `SoupBinTCP` packet type byte. Fixed set per protocol v3.0.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PacketType {
    /// Client login.
    LoginRequest = b'L',
    /// Server accepted login.
    LoginAccepted = b'A',
    /// Server rejected login.
    LoginRejected = b'J',
    /// Server sequenced message.
    SequencedData = b'S',
    /// Server liveness.
    ServerHeartbeat = b'H',
    /// Server ended session.
    EndOfSession = b'Z',
    /// Free-form debug text, either direction.
    Debug = b'+',
    /// Client unsequenced message.
    UnsequencedData = b'U',
    /// Client liveness.
    ClientHeartbeat = b'R',
    /// Client ends session.
    LogoutRequest = b'O',
}

impl TryFrom<u8> for PacketType {
    type Error = SoupBinError;

    fn try_from(b: u8) -> Result<Self, SoupBinError> {
        match b {
            b'L' => Ok(Self::LoginRequest),
            b'A' => Ok(Self::LoginAccepted),
            b'J' => Ok(Self::LoginRejected),
            b'S' => Ok(Self::SequencedData),
            b'H' => Ok(Self::ServerHeartbeat),
            b'Z' => Ok(Self::EndOfSession),
            b'+' => Ok(Self::Debug),
            b'U' => Ok(Self::UnsequencedData),
            b'R' => Ok(Self::ClientHeartbeat),
            b'O' => Ok(Self::LogoutRequest),
            other => Err(SoupBinError::UnknownPacketType(other)),
        }
    }
}

/// One decoded packet: type plus payload borrowed from caller's buffer.
#[derive(Debug)]
pub struct PacketFrame<'a> {
    /// Packet type.
    pub ty: PacketType,
    /// Bytes after type byte.
    pub payload: &'a [u8],
}

/// Parse one logical packet from front of `buf`.
///
/// `Ok(None)`: `buf` holds only partial packet. `Ok(Some((frame, consumed)))`:
/// full packet decoded; caller drops `consumed` (`2 + Length`) bytes.
///
/// # Errors
///
/// [`SoupBinError::ProtocolViolation`] on zero length,
/// [`SoupBinError::UnknownPacketType`] on type byte outside protocol.
pub fn parse_packet(buf: &[u8]) -> Result<Option<(PacketFrame<'_>, usize)>, SoupBinError> {
    if buf.len() < 3 {
        return Ok(None);
    }
    let len = usize::from(u16::from_be_bytes([buf[0], buf[1]]));
    if len < 1 {
        return Err(SoupBinError::ProtocolViolation("zero-length packet".into()));
    }
    let total = 2 + len;
    if buf.len() < total {
        return Ok(None);
    }
    let ty = PacketType::try_from(buf[2])?;
    let payload = &buf[3..total];
    Ok(Some((PacketFrame { ty, payload }, total)))
}

/// Append one logical packet to `out`; appends nothing on error.
///
/// # Errors
///
/// [`SoupBinError::FrameTooLarge`] when `payload` passes [`MAX_PAYLOAD`] bytes.
pub fn encode_packet(
    out: &mut impl BufMut,
    ty: PacketType,
    payload: &[u8],
) -> Result<(), SoupBinError> {
    let len = u16::try_from(1 + payload.len()).map_err(|_| SoupBinError::FrameTooLarge {
        size: payload.len(),
        max: MAX_PAYLOAD,
    })?;
    out.put_u16(len);
    out.put_u8(ty as u8);
    out.put_slice(payload);
    Ok(())
}

/// `Login Request` fields, as client writes and server reads them.
#[derive(Clone, Copy)]
pub struct LoginRequest<'a> {
    /// User name, up to 6 ASCII bytes.
    pub username: &'a str,
    /// Password, up to 10 ASCII bytes. `Debug` prints `[REDACTED]`.
    pub password: &'a str,
    /// Session to join; empty joins current session.
    pub requested_session: &'a str,
    /// First sequence wanted; `0` starts at newest message.
    pub requested_sequence: u64,
}

impl fmt::Debug for LoginRequest<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LoginRequest")
            .field("username", &self.username)
            .field("password", &"[REDACTED]")
            .field("requested_session", &self.requested_session)
            .field("requested_sequence", &self.requested_sequence)
            .finish()
    }
}

/// Append `Login Request` packet: user (6), password (10) and session (10)
/// left-justified, sequence (20) right-justified, all space padded. Field
/// longer than its width is cut.
pub fn encode_login_request(out: &mut impl BufMut, login: &LoginRequest<'_>) {
    put_header(out, PacketType::LoginRequest, LOGIN_REQUEST_LEN);
    put_left_justified(out, login.username, USERNAME_LEN);
    put_left_justified(out, login.password, PASSWORD_LEN);
    put_left_justified(out, login.requested_session, SESSION_LEN);
    put_sequence(out, login.requested_sequence);
}

/// Read `Login Request` payload (bytes after type byte). Fields come back
/// trimmed; blank sequence reads as `0`.
///
/// # Errors
///
/// [`SoupBinError::ProtocolViolation`] when payload is not 46 bytes, a field
/// is not text, or sequence is not a number.
pub fn parse_login_request(payload: &[u8]) -> Result<LoginRequest<'_>, SoupBinError> {
    if payload.len() != usize::from(LOGIN_REQUEST_LEN) {
        return Err(SoupBinError::ProtocolViolation(
            "login request payload is not User+Password+Session+SequenceNumber".into(),
        ));
    }
    let (username, rest) = payload.split_at(USERNAME_LEN);
    let (password, rest) = rest.split_at(PASSWORD_LEN);
    let (session, sequence) = rest.split_at(SESSION_LEN);

    Ok(LoginRequest {
        username: parse_ascii_field(username)?,
        password: parse_ascii_field(password)?,
        requested_session: parse_ascii_field(session)?,
        requested_sequence: parse_ascii_numeric(sequence)?,
    })
}

/// `Login Accepted` fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoginAccepted {
    /// Session id, space padded to 10 bytes.
    pub session: [u8; 10],
    /// Sequence of next message server sends.
    pub sequence: u64,
}

/// Append `Login Accepted` packet: session (10), sequence (20) right-justified.
pub fn encode_login_accepted(out: &mut impl BufMut, accepted: &LoginAccepted) {
    put_header(out, PacketType::LoginAccepted, LOGIN_ACCEPTED_LEN);
    out.put_slice(&accepted.session);
    put_sequence(out, accepted.sequence);
}

/// Read `Login Accepted` payload: session (10) then sequence (20, ASCII).
///
/// # Errors
///
/// [`SoupBinError::ProtocolViolation`] when payload is shorter than both
/// fields or sequence is not a number.
pub fn parse_login_accepted(payload: &[u8]) -> Result<LoginAccepted, SoupBinError> {
    let short = || {
        SoupBinError::ProtocolViolation(
            "login accepted payload shorter than Session+SequenceNumber".into(),
        )
    };
    let (session, rest) = payload.split_first_chunk::<10>().ok_or_else(short)?;
    let sequence = rest.get(..SEQUENCE_LEN).ok_or_else(short)?;

    Ok(LoginAccepted {
        session: *session,
        sequence: parse_ascii_numeric(sequence)?,
    })
}

/// `Login Rejected` reason code.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectReason {
    /// User name or password not valid.
    NotAuthorized = b'A',
    /// Requested session not available.
    SessionNotAvailable = b'S',
}

/// Append `Login Rejected` packet with its one-byte reason.
pub fn encode_login_rejected(out: &mut impl BufMut, reason: RejectReason) {
    put_header(out, PacketType::LoginRejected, 1);
    out.put_u8(reason as u8);
}

/// Length prefix and type byte of a packet whose payload length is fixed.
fn put_header(out: &mut impl BufMut, ty: PacketType, payload_len: u16) {
    out.put_u16(1 + payload_len);
    out.put_u8(ty as u8);
}

/// Append `s` left-justified in `width` bytes, space padded, cut when longer.
fn put_left_justified(out: &mut impl BufMut, s: &str, width: usize) {
    let bytes = &s.as_bytes()[..s.len().min(width)];
    out.put_slice(bytes);
    out.put_bytes(b' ', width - bytes.len());
}

/// Append `sequence` right-justified in 20 bytes: `u64::MAX` has 20 digits.
fn put_sequence(out: &mut impl BufMut, sequence: u64) {
    let digits = sequence.to_string();
    out.put_bytes(b' ', SEQUENCE_LEN - digits.len());
    out.put_slice(digits.as_bytes());
}

pub(crate) fn parse_ascii_field(bytes: &[u8]) -> Result<&str, SoupBinError> {
    std::str::from_utf8(bytes)
        .map(str::trim)
        .map_err(|_| SoupBinError::ProtocolViolation("non-ASCII field".into()))
}

fn parse_ascii_numeric(bytes: &[u8]) -> Result<u64, SoupBinError> {
    let s = parse_ascii_field(bytes)?;
    if s.is_empty() {
        return Ok(0);
    }
    s.parse::<u64>()
        .map_err(|_| SoupBinError::ProtocolViolation(format!("bad numeric field: {s:?}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL_TYPES: [PacketType; 10] = [
        PacketType::LoginRequest,
        PacketType::LoginAccepted,
        PacketType::LoginRejected,
        PacketType::SequencedData,
        PacketType::ServerHeartbeat,
        PacketType::EndOfSession,
        PacketType::Debug,
        PacketType::UnsequencedData,
        PacketType::ClientHeartbeat,
        PacketType::LogoutRequest,
    ];

    fn login_payload(user: &str, password: &str, session: &str, sequence: &str) -> Vec<u8> {
        format!("{user:<6}{password:<10}{session:<10}{sequence:>20}").into_bytes()
    }

    #[test]
    fn encode_packet_parses_back() {
        for ty in ALL_TYPES {
            let mut out = Vec::new();
            encode_packet(&mut out, ty, b"abc").unwrap();

            // length prefix counts type byte plus three payload bytes
            assert_eq!(out[..2], [0, 4], "{ty:?}");
            let (frame, consumed) = parse_packet(&out).unwrap().unwrap();
            assert_eq!(frame.ty, ty);
            assert_eq!(frame.payload, b"abc");
            assert_eq!(consumed, out.len());
        }
    }

    #[test]
    fn encode_packet_payload_limit() {
        let mut out = Vec::new();
        encode_packet(&mut out, PacketType::UnsequencedData, &vec![7; MAX_PAYLOAD]).unwrap();
        assert_eq!(out[..2], [0xff, 0xff]);
        assert_eq!(out.len(), 3 + MAX_PAYLOAD);

        let before = out.clone();
        let result = encode_packet(
            &mut out,
            PacketType::UnsequencedData,
            &vec![7; MAX_PAYLOAD + 1],
        );
        assert!(
            matches!(result, Err(SoupBinError::FrameTooLarge { size, max }) if size == MAX_PAYLOAD + 1 && max == MAX_PAYLOAD),
            "{result:?}"
        );
        assert_eq!(out, before, "refused payload must append nothing");
    }

    #[test]
    fn login_request_layout() {
        let mut out = Vec::new();
        encode_login_request(
            &mut out,
            &LoginRequest {
                username: "user01",
                password: "pass12345",
                requested_session: "toolongsession",
                requested_sequence: 42,
            },
        );

        let mut expected = vec![0, 47, b'L'];
        expected.extend_from_slice(b"user01pass12345 toolongses");
        expected.extend_from_slice(&[b' '; 18]);
        expected.extend_from_slice(b"42");
        assert_eq!(out, expected);
    }

    #[test]
    fn login_request_parse() {
        let payload = login_payload("usr", "pw", "", "7");
        let login = parse_login_request(&payload).unwrap();
        assert_eq!(login.username, "usr");
        assert_eq!(login.password, "pw");
        assert_eq!(login.requested_session, "");
        assert_eq!(login.requested_sequence, 7);

        // what the encoder writes reads back, largest sequence included
        let mut out = Vec::new();
        encode_login_request(
            &mut out,
            &LoginRequest {
                username: "user01",
                password: "pass123456",
                requested_session: "sess000001",
                requested_sequence: u64::MAX,
            },
        );
        let login = parse_login_request(&out[3..]).unwrap();
        assert_eq!(login.username, "user01");
        assert_eq!(login.password, "pass123456");
        assert_eq!(login.requested_session, "sess000001");
        assert_eq!(login.requested_sequence, u64::MAX);

        for bad in [
            payload[..45].to_vec(),
            [payload.as_slice(), b" "].concat(),
            login_payload("usr", "pw", "", "7a"),
        ] {
            let result = parse_login_request(&bad);
            assert!(
                matches!(result, Err(SoupBinError::ProtocolViolation(_))),
                "{result:?}"
            );
        }
    }

    #[test]
    fn login_accepted_and_rejected_layout() {
        let accepted = LoginAccepted {
            session: *b"sess001   ",
            sequence: 5,
        };
        let mut out = Vec::new();
        encode_login_accepted(&mut out, &accepted);

        let mut expected = vec![0, 31, b'A'];
        expected.extend_from_slice(b"sess001   ");
        expected.extend_from_slice(&[b' '; 19]);
        expected.push(b'5');
        assert_eq!(out, expected);
        assert_eq!(parse_login_accepted(&out[3..]).unwrap(), accepted);
        assert!(parse_login_accepted(&out[3..32]).is_err());

        for (reason, byte) in [
            (RejectReason::NotAuthorized, b'A'),
            (RejectReason::SessionNotAvailable, b'S'),
        ] {
            let mut out = Vec::new();
            encode_login_rejected(&mut out, reason);
            assert_eq!(out, [0, 2, b'J', byte]);
        }
    }

    #[test]
    fn login_request_debug_redacts_password() {
        let shown = format!(
            "{:?}",
            LoginRequest {
                username: "user01",
                password: "hunter2pw",
                requested_session: "",
                requested_sequence: 1,
            }
        );
        assert!(shown.contains("[REDACTED]"), "{shown}");
        assert!(!shown.contains("hunter2pw"), "{shown}");
    }
}
