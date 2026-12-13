use super::OrderId;

// Sequence 0 would collide with the "no order" value of a record field, and a
// sequence past 48 bits would spill into the strategy id.
#[test]
fn order_id_new_seq_bounds() {
    assert_eq!(OrderId::new(1, 0), None);
    assert_eq!(OrderId::new(1, 1).map(OrderId::seq), Some(1));
    assert_eq!(
        OrderId::new(1, OrderId::MAX_SEQ).map(OrderId::seq),
        Some(OrderId::MAX_SEQ)
    );
    assert_eq!(OrderId::new(1, OrderId::MAX_SEQ + 1), None);
}

// Both parts read back unchanged at the ends of their ranges, and the all-ones
// id fills the whole u64.
#[test]
fn order_id_parts_read_back() {
    let max = OrderId::MAX_SEQ;
    for (strategy_id, seq) in [(0, 1), (1, max), (u16::MAX, 1), (u16::MAX, max)] {
        let Some(id) = OrderId::new(strategy_id, seq) else {
            panic!("OrderId::new({strategy_id}, {seq}) was refused");
        };
        assert_eq!((id.strategy_id(), id.seq()), (strategy_id, seq));
    }
    assert_eq!(
        OrderId::new(u16::MAX, max).map(OrderId::raw),
        Some(u64::MAX)
    );
}

// A record field holds the packed value, so the bit layout is part of the
// record contract.
#[test]
fn order_id_from_raw() {
    assert_eq!(OrderId::from_raw(0), None);
    assert_eq!(OrderId::from_raw(1 << 48), None);

    let id = OrderId::new(7, 42);
    assert_eq!(id.map(OrderId::raw), Some((7 << 48) | 42));
    assert_eq!(OrderId::from_raw((7 << 48) | 42), id);
}
