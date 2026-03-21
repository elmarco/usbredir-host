# FIXME - Code Review Issues

## High Priority

1. **Duplicated `round_up_packet_size`** - Defined in both `host.rs` and `stream.rs`. FIXED: moved to `endpoint.rs`.
2. **Duplicated transfer type conversion** - `nusb_transfer_type()` in `device.rs` and inline match in `host.rs`. FIXED: reuse `device::nusb_transfer_type()`.
3. **`handle_filter_filter` redundant re-borrow** - Assigns then immediately re-borrows `self.filter_rules`. FIXED: use rules directly before storing.
4. **No backpressure on USB->guest path** - Packets from `usb_rx` sent without flow control. FIXED: use `tx.feed()` + `tx.flush()`.
5. **`_peer_caps` ignored in `handle_hello`** - Peer capabilities never stored/used. FIXED: store and intersect peer caps.

## Medium Priority

6. **One-shot transfers re-open endpoints every time** - `iface.endpoint()` called per packet. Documenting as acceptable for nusb (lightweight handle).
7. **Protocol parse errors swallowed** - Errors logged but dropped. FIXED: return error for fatal protocol failures.
8. **`alt_settings` array raw indexing without bounds check** - Panic if `iface_num >= 32`. FIXED: add bounds checks.
9. **`build_interface_classes` duplicates alt-setting lookup** - Same pattern repeated. FIXED: extracted `find_alt_setting` helper.
10. **Stream tasks silently exit on endpoint errors** - No notification to host. FIXED: send error status packet on failure.
11. **`cancel_all_streams` is sequential** - Each stream stopped one at a time. FIXED: use `futures::future::join_all`.

## Low Priority

12. **`start_default_streams` is a no-op** - FIXED: removed.
13. **`i2ep` never used** - FIXED: removed (was dead code).
14. **`build_interface_classes` allocates Vec** - FIXED: inlined at call site using iterator.
15. **TCP listener binds to `0.0.0.0`** - FIXED: changed example to `127.0.0.1`.
16. **`data.data.to_vec()` for OUT transfers** - nusb Buffer requires owned data, copy unavoidable.
17. **Magic numbers for USB constants** - FIXED: added named constants.
18. **`resp_data.len() as u16` truncation** - FIXED: added debug_assert.
