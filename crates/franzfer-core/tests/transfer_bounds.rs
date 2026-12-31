use franzfer_core::protocol::{chunk_range, part_count, partition, valid_id};
#[test]
fn geometry_and_partition() {
    assert_eq!(part_count(0, 4), None);
    assert_eq!(part_count(1, 0), None);
    assert_eq!(part_count(u64::MAX, 1), None);
    assert_eq!(part_count(1, 4), Some(1));
    assert_eq!(part_count(8, 4), Some(2));
    assert_eq!(chunk_range(9, 4, 2), Some(8..9));
    assert_eq!(chunk_range(9, 4, 3), None);
    let gib4 = 1u64 << 32;
    assert_eq!(chunk_range(gib4 + 1, 524288, 8192), Some(gib4..gib4 + 1));
    let mut id = [0; 16];
    id[..4].copy_from_slice(&0x01000002u32.to_be_bytes());
    assert_eq!(partition(&id, 0), None);
    assert_eq!(partition(&id, 7), Some(0x01000002u32 % 7));
    assert!(valid_id("a-1_b"));
    for invalid in ["", "A", "_", "a/b", "a.", "пример", &"a".repeat(64)] {
        assert!(!valid_id(invalid));
    }
}
