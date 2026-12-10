# polaris-transport-afxdp

Linux AF_XDP receive for market-data feeds, over a raw XSK driver written against the kernel uapi with `libc`: no libbpf, no libxdp, no C toolchain. It loads its own small XDP program, which redirects IPv4 UDP frames and leaves everything else to the kernel, or plugs into an externally loaded one, and hands whole Ethernet frames to `transport-core`'s decap adapter for datagram consumers.

The package is `polaris-transport-afxdp` and the library is imported as `transport_afxdp`.

## Types

| Type | Traits |
| --- | --- |
| `AfxdpL2` | `L2Recv` (frame = `IndexFrame`, whole Ethernet frame), `Multicast` |
| `UdpDecap<AfxdpL2>` (from `transport_core::decap`) | `DatagramRecv`, `Multicast` |

`AfxdpL2::bind(&AfxdpConfig)` validates the config before any allocation or syscall, then opens the socket, registers one `IndexPool` region as UMEM, maps the fill and receive rings, hands every frame to the kernel, binds the queue and installs the redirect. The payload of each frame starts at the descriptor's address; a descriptor running past its frame is counted as `truncated` and its frame recycled.

```rust,ignore
use std::num::NonZeroUsize;
use transport_afxdp::{AfxdpConfig, AfxdpL2, XdpMode, XdpRedirect};
use transport_core::{Multicast, MulticastInterface, decap::UdpDecap};

let mut cfg = AfxdpConfig::new("eth0", 0);   // interface, queue
cfg.redirect = XdpRedirect::Builtin { mode: XdpMode::Drv };
let mut feed = UdpDecap::new(AfxdpL2::bind(&cfg)?, 26_400, None, NonZeroUsize::new(64).unwrap());
feed.join_multicast("233.54.12.1".parse()?, MulticastInterface::default())?;
```

`feed` is a `DatagramRecv` of UDP payloads to port 26400, ready for a consumer such as `client-moldudp`.

## Configuration

Fields of `AfxdpConfig`: `frames` (UMEM frames and ring entries, power of two, default 4096), `frame_size` (power of two, 2048 up to the page size, default 2048), `headroom` (bytes ahead of the kernel's 256-byte XDP headroom, default 0), `zero_copy` (default off), `redirect` (default `Builtin { mode: Skb }`).

## Features

| Feature | Enables |
| --- | --- |
| `observability` | receive and drop metrics through `transport_core::telemetry` |

Linux only: on other targets the crate is empty, so a workspace depending on it still builds there.

## Redirect modes

| `XdpRedirect` | Behaviour |
| --- | --- |
| `Builtin { mode: Skb }` (default) | Loads a program that sends IPv4 UDP frames, untagged or with one 802.1Q tag, to `bpf_redirect_map(xskmap, rx_queue_index, XDP_PASS)` and returns `XDP_PASS` for every other frame; attaches it in generic mode through `BPF_LINK_CREATE`. Works on any interface. Frames of other queues and lookup misses go to the kernel stack. Drop, or process exit, detaches it. |
| `Builtin { mode: Drv }` | Same program in native driver mode; the driver must support XDP. No automatic fallback to `Skb`. |
| `Pinned { path }` | Opens the XSKMAP an external program pinned at `path` (for example `xdp-loader` with `LIBBPF_PIN_BY_NAME`), checks it is an XSKMAP with 4-byte key and value covering the queue, and inserts the socket. The program stays attached after drop. |

The built-in program filters on protocol only, never on port. ARP, IGMP, ICMP, IPv6, TCP, frames with stacked VLAN tags and frames too short to hold the Ethernet, IPv4 and UDP headers go to the kernel, so the host keeps answering ARP and IGMP membership queries on the bound queue. Other UDP traffic on that queue, such as NTP or DNS replies, still reaches the socket, where `UdpDecap` drops and counts it; on hosts that receive such traffic, steer the feed to a queue of its own with a flow rule. In pinned mode the external program decides what is redirected.

Only one program can be attached per interface and mode, so a second built-in transport on another queue of the same interface fails with `Unavailable` ("use Pinned"). Multi-queue deployments load one external program and give every transport `Pinned`.

## Platform and privileges

- `CAP_NET_RAW` for the AF_XDP socket; built-in mode also needs `CAP_BPF` and `CAP_NET_ADMIN` (or `CAP_SYS_ADMIN`).
- On kernels before 6.5 with `kernel.unprivileged_bpf_disabled` set (the Ubuntu and RHEL default), every `bpf()` command needs `CAP_BPF`, including the pinned mode's `OBJ_GET` and `MAP_UPDATE_ELEM`. From 6.5 on, pinned mode needs no BPF capability.
- The UMEM is charged to `RLIMIT_MEMLOCK` unless the process has `CAP_IPC_LOCK`; 4096 frames of 2048 bytes is 8 MiB.
- Kernel 5.9 or later (XDP through `BPF_LINK_CREATE`).
- Little-endian hosts only for the built-in program; big-endian returns `Unsupported`.

## Errors

| Failure | Error |
| --- | --- |
| empty or over-long interface name, bad frame sizes, headroom leaving no room | `InvalidConfig`, before any syscall |
| socket EPERM | `Unavailable`: needs `CAP_NET_RAW` |
| `XDP_UMEM_REG` ENOBUFS | `Unavailable`: `RLIMIT_MEMLOCK` too low, grant `CAP_IPC_LOCK` |
| bind EBUSY | `Unavailable`: queue busy or previous socket still releasing |
| map create or program load EPERM | `Unavailable`: needs `CAP_BPF` and `CAP_NET_ADMIN` |
| program load rejected | `Io { stage: "bpf(PROG_LOAD)" }`, verifier log emitted once at `error` level |
| link create EBUSY | `Unavailable`: an XDP program is already attached; use `Pinned` |
| pinned path missing or not an XSKMAP | `InvalidConfig { field: "redirect.path" }` |
| queue beyond the map / queue already in the map | `InvalidConfig { field: "queue" }` / `Unavailable` |
| `join_multicast` with any `iface` field set | `InvalidConfig { field: "iface" }` |

After a transport drops, binding the same queue can fail `Unavailable` (EBUSY) for up to about 14 seconds while the kernel finishes releasing the old socket. Retry with a deadline, or run an RCU barrier (`/sys/module/rcutree/parameters/do_rcu_barrier`) where the kernel offers one.

## Receive and counters

In copy mode `recv_burst` makes no syscall, apart from the counter read every 1024 calls while metrics are on; zero-copy drivers that ask for a wakeup get one `recvfrom` kick on an idle burst. `recv_burst` never returns `PoolExhausted`: while the caller holds every frame, the kernel drops arriving frames. `stats()` reads `XDP_STATISTICS` with one `getsockopt`:

| `DriverStats` | Source |
| --- | --- |
| `no_buffer` | kernel `rx_dropped`: no free UMEM frame, or a frame longer than `frame_size - headroom - 256` |
| `nic_missed` | kernel `rx_ring_full`: the receive ring was full |
| `truncated` | descriptors running past their frame, counted by the driver |
| `syscalls` | wakeup kicks |

With `observability`, the bypass shell reports the increases of the three drop counters every 1024 calls as `transport.recv.drops`, backend label `afxdp`; `UdpDecap` adds its filtered frames as reason `decap_filtered`.

## Multicast

`join_multicast` opens a kernel UDP socket on first use, holds it for the transport's life and joins the group on the bound interface by index. The kernel sends the IGMP or MLD report and programs the NIC's multicast filter; the redirect program hands the group's frames to the socket. The built-in program passes IGMP to the kernel, so the host answers membership queries and a snooping switch keeps forwarding the group. The interface argument must be the default.

## Limitations

- Native mode was verified only on veth, and zero-copy not at all; both stay opt-in until run on a real NIC.
- Zero-copy teardown: the NIC may still write the UMEM after the socket closes, until the kernel's deferred teardown ends, and the transport frees the UMEM on drop. Copy mode is unaffected.
- A MoldUDP re-request reply arriving on a redirected queue is captured by the AF_XDP socket, not the requester's kernel socket. Steer re-request replies to another queue with a flow rule on the requester's port, or bind the requester to the feed's destination port with `UdpDecap`'s `dst_ip` filter unset so the unicast reply passes through the leg.
- `UdpDecap` handles IPv4 only.
- The built-in program redirects every IPv4 UDP frame on the bound queue, not only the feed's port; unrelated UDP on that queue never reaches the kernel stack (see Redirect modes).

## Testing

In-crate tests are syscall-free: descriptor mapping (payload at the descriptor address for several offsets, overrun and out-of-UMEM descriptors counted, not framed), receive over heap-backed rings, the ring index protocol across `u32` wrap (also under Miri for `x86_64-unknown-linux-gnu`), the redirect program bytes, the program's filter run by a small in-test interpreter over tagged, untagged, non-UDP, non-IPv4 and short frames, and config validation. `tests/real_afxdp.rs` runs the conformance suite through `UdpDecap<AfxdpL2>` in each redirect mode plus a multicast case; it is `#[ignore]` and needs a privileged veth setup from the kernel-proof script (environment listed in the file header). The built-in cases run without a static neighbour entry, so the peer's ARP resolution through the loaded program is part of the proof.

## License

MIT OR Apache-2.0, at your option.
