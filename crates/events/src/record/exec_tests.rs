use core::mem::{align_of, offset_of, size_of};

use crate::{
    Category, LiquiditySide, OrderEvent, OrderEventKind, OrderFill, OrderReason, OrderRequest,
    OrderRequestKind, OrderState, OrderType, Record, TimeInForce, rtype,
};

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

// Discriminants are wire bytes. The request and lifecycle enums start at 1,
// so a zero-filled slot doesn't decode as a valid request or event.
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
    assert_eq!(
        [
            OrderEventKind::Submitted,
            OrderEventKind::Accepted,
            OrderEventKind::Denied,
            OrderEventKind::Rejected,
            OrderEventKind::ReplacePending,
            OrderEventKind::Replaced,
            OrderEventKind::ReplaceRejected,
            OrderEventKind::CancelPending,
            OrderEventKind::Canceled,
            OrderEventKind::CancelRejected,
            OrderEventKind::Expired,
            OrderEventKind::Suspended,
            OrderEventKind::Resumed,
            OrderEventKind::Restated
        ]
        .map(|v| v as u8),
        [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14]
    );
    assert_eq!(
        [
            OrderState::PendingNew,
            OrderState::Accepted,
            OrderState::PartiallyFilled,
            OrderState::Filled,
            OrderState::PendingReplace,
            OrderState::PendingCancel,
            OrderState::Canceled,
            OrderState::Rejected,
            OrderState::Denied,
            OrderState::Expired,
            OrderState::Suspended
        ]
        .map(|v| v as u8),
        [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]
    );
    assert_eq!(
        [
            OrderReason::None,
            OrderReason::InvalidRequest,
            OrderReason::UnknownInstrument,
            OrderReason::UnknownOrder,
            OrderReason::OrderClosed,
            OrderReason::HostHalted,
            OrderReason::ReduceOnly,
            OrderReason::Shutdown,
            OrderReason::StrategyFaulted,
            OrderReason::RiskLimit,
            OrderReason::RiskReduced,
            OrderReason::GatewayDown,
            OrderReason::Throttled,
            OrderReason::VenueReject,
            OrderReason::VenueCancel,
            OrderReason::TooLate,
            OrderReason::OperatorCancel,
            OrderReason::KillSwitch
        ]
        .map(|v| v as u16),
        [
            0x0000, 0x0101, 0x0102, 0x0103, 0x0104, 0x0105, 0x0106, 0x0107, 0x0108, 0x0201, 0x0202,
            0x0301, 0x0302, 0x0401, 0x0402, 0x0403, 0x0501, 0x0502
        ]
    );
    assert_eq!(
        [
            LiquiditySide::Unknown,
            LiquiditySide::Maker,
            LiquiditySide::Taker,
            LiquiditySide::Auction
        ]
        .map(|v| v as u8),
        [0, 1, 2, 3]
    );
}

#[test]
fn order_event_layout() {
    assert_eq!(size_of::<OrderEvent>(), 136);
    assert_eq!(align_of::<OrderEvent>(), 8);
    assert_eq!(offset_of!(OrderEvent, hdr), 0);
    assert_eq!(offset_of!(OrderEvent, order_id), 56);
    assert_eq!(offset_of!(OrderEvent, venue_order_id), 64);
    assert_eq!(offset_of!(OrderEvent, tag), 72);
    assert_eq!(offset_of!(OrderEvent, price), 80);
    assert_eq!(offset_of!(OrderEvent, qty), 88);
    assert_eq!(offset_of!(OrderEvent, cum_qty), 96);
    assert_eq!(offset_of!(OrderEvent, leaves_qty), 104);
    assert_eq!(offset_of!(OrderEvent, request_seq), 112);
    assert_eq!(offset_of!(OrderEvent, event_seq), 116);
    assert_eq!(offset_of!(OrderEvent, venue_reason), 120);
    assert_eq!(offset_of!(OrderEvent, reason), 124);
    assert_eq!(offset_of!(OrderEvent, kind), 126);
    assert_eq!(offset_of!(OrderEvent, state), 127);
    assert_eq!(offset_of!(OrderEvent, side), 128);
    assert_eq!(offset_of!(OrderEvent, _pad) + 7, size_of::<OrderEvent>());
    assert_eq!(OrderEvent::RTYPE, rtype::ORDER_EVENT);
    assert_eq!(rtype::ORDER_EVENT, 0x51);
    assert_eq!(Category::of_rtype(rtype::ORDER_EVENT), Category::Exec);
}

// OrderFill has no pad: its last field ends the record at byte 152.
#[test]
fn order_fill_layout() {
    assert_eq!(size_of::<OrderFill>(), 152);
    assert_eq!(align_of::<OrderFill>(), 8);
    assert_eq!(offset_of!(OrderFill, hdr), 0);
    assert_eq!(offset_of!(OrderFill, order_id), 56);
    assert_eq!(offset_of!(OrderFill, venue_order_id), 64);
    assert_eq!(offset_of!(OrderFill, match_id), 72);
    assert_eq!(offset_of!(OrderFill, tag), 80);
    assert_eq!(offset_of!(OrderFill, price), 88);
    assert_eq!(offset_of!(OrderFill, qty), 96);
    assert_eq!(offset_of!(OrderFill, cum_qty), 104);
    assert_eq!(offset_of!(OrderFill, leaves_qty), 112);
    assert_eq!(offset_of!(OrderFill, commission), 120);
    assert_eq!(offset_of!(OrderFill, account_id), 128);
    assert_eq!(offset_of!(OrderFill, client_account_id), 132);
    assert_eq!(offset_of!(OrderFill, event_seq), 136);
    assert_eq!(offset_of!(OrderFill, commission_ccy), 140);
    assert_eq!(offset_of!(OrderFill, commission_exp), 148);
    assert_eq!(offset_of!(OrderFill, side), 149);
    assert_eq!(offset_of!(OrderFill, liquidity), 150);
    assert_eq!(
        offset_of!(OrderFill, venue_liquidity) + 1,
        size_of::<OrderFill>()
    );
    assert_eq!(OrderFill::RTYPE, rtype::ORDER_FILL);
    assert_eq!(rtype::ORDER_FILL, 0x52);
    assert_eq!(Category::of_rtype(rtype::ORDER_FILL), Category::Exec);
}
