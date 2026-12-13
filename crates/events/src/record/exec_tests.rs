use core::mem::{align_of, offset_of, size_of};

use crate::{Category, OrderRequest, OrderRequestKind, OrderType, Record, TimeInForce, rtype};

// The order request is the contract between strategies, risk, the journal and
// every gateway, so each offset is pinned.
#[test]
fn order_request_layout() {
    assert_eq!(size_of::<OrderRequest>(), 128);
    assert_eq!(align_of::<OrderRequest>(), 8);
    assert_eq!(offset_of!(OrderRequest, hdr), 0);
    assert_eq!(offset_of!(OrderRequest, order_id), 56);
    assert_eq!(offset_of!(OrderRequest, parent_order_id), 64);
    assert_eq!(offset_of!(OrderRequest, price), 72);
    assert_eq!(offset_of!(OrderRequest, qty), 80);
    assert_eq!(offset_of!(OrderRequest, expire_ns), 88);
    assert_eq!(offset_of!(OrderRequest, tag), 96);
    assert_eq!(offset_of!(OrderRequest, account_id), 104);
    assert_eq!(offset_of!(OrderRequest, client_account_id), 108);
    assert_eq!(offset_of!(OrderRequest, submitter_id), 112);
    assert_eq!(offset_of!(OrderRequest, request_seq), 116);
    assert_eq!(offset_of!(OrderRequest, kind), 120);
    assert_eq!(offset_of!(OrderRequest, side), 121);
    assert_eq!(offset_of!(OrderRequest, order_type), 122);
    assert_eq!(offset_of!(OrderRequest, time_in_force), 123);
    assert_eq!(
        offset_of!(OrderRequest, _pad) + 4,
        size_of::<OrderRequest>()
    );
    assert_eq!(OrderRequest::RTYPE, rtype::ORDER_REQUEST);
    assert_eq!(rtype::ORDER_REQUEST, 0x50);
    assert_eq!(Category::of_rtype(rtype::ORDER_REQUEST), Category::Exec);
}

// Discriminants are wire bytes. Each enum starts at 1, so a zero-filled
// request slot doesn't decode as a valid request.
#[test]
fn exec_enum_discriminants() {
    assert_eq!(
        [
            OrderRequestKind::New,
            OrderRequestKind::Replace,
            OrderRequestKind::Cancel
        ]
        .map(|v| v as u8),
        [1, 2, 3]
    );
    assert_eq!(
        [OrderType::Limit, OrderType::Market].map(|v| v as u8),
        [1, 2]
    );
    assert_eq!(
        [
            TimeInForce::Day,
            TimeInForce::Gtc,
            TimeInForce::Ioc,
            TimeInForce::Fok,
            TimeInForce::Gtd
        ]
        .map(|v| v as u8),
        [1, 2, 3, 4, 5]
    );
}
