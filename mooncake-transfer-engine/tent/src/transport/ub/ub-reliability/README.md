# Standalone UB reliability device

`ub_reliability_device` provides an explicit C++17 interface over URMA RM.
It owns the queues and completion tracking for one logical connection. It has
no TENT includes, targets, initialization or control-plane dependencies.
Existing applications opt in through their transport adapter. This library
does not register a system provider or intercept URMA calls.

## Shared engine

The sibling `ub-reliability-core/` directory contains the C++17 path router
and attempt state machine. `ub_reliability_device` owns physical RM resources
and the poller. It accepts logical work requests from either a native caller
or the optional `ub_reliability_tent` adapter.

## TENT integration

TENT owns batch IDs, request validation, slicing, admission, posting workers,
logical endpoints, completion dispatch, retries and task status. Bonding and
the reliable device are alternatives at the device boundary. TENT passes each
prepared `WorkRequest` through the existing `UrmaAdapter` interface. The
reliable adapter maps its token, segments and direction into one URMA WR.
The device selects a physical rail. The adapter returns one logical completion
to the originating JFC. Quiescence requires proof for every outstanding WR.

Build the TENT integration from the Mooncake root with the URMA SDK.

```sh
cmake -S . -B build -DUSE_TENT=ON -DUSE_UB=ON -DBUILD_UNIT_TESTS=ON \
  -DURMA_ROOT=/path/to/umdk
cmake --build build --target ub_reliability_tent_test
ctest --test-dir build -R '^ub_reliability_tent_test$' --output-on-failure
```

The default TENT loader reads these settings at installation time. To
enable both capabilities on physical RM ports, configure both peers with

```json
{
  "transports": {
    "ub": {
      "enable": true,
      "trans_mode": "rm",
      "jetty_pool": {"enable": true},
      "auto_import": {"eids_per_device": 1, "only_parallel": true},
      "probe": {"enabled": true}
    }
  }
}
```

UB defaults to disabled, RC and both capabilities off. The two RM switches
are independent. `MC_URMA_TRANS_MODE` and `MC_URMA_JETTY_POOL_ENABLE`
override JSON. Drain and reinstall before changing the settings.

| Pool | Probe | Installed RM device |
| --- | --- | --- |
| Off | Off | Native adapter with normal bonding preference. |
| On | Off | Physical RM rails with send pools and no probe traffic. |
| Off | On | Physical RM rails using the advertised Jetty directly with dedicated verification queues on demand. |
| On | On | Physical RM rails with send pools and dedicated verification queues on demand. |

Pooling implies `physical_only=true`. An explicit `false` conflicts with it.
For probe-only installs, use `device_filter` or declared physical ports when
the default would pick bonding. Declared adjacency requires probing.
The adapter uses standalone probes with a dedicated JFC. Unsupported
provider and JFC combinations fail installation.

When EID scope filtering is enabled, the first two groups must match.
`transports/ub/auto_import/only_parallel` selects how many trailing hex digits
of the third group must also match. With `true` (the default), both digits
must match. With `false`, only the last digit must match. For example,
`fe80:1234:003f:…` and `fe80:1234:004f:…` match only with `false`.
The rule applies to automatic Jetty and segment pairing and to scope checks
on declared probe links. It does not add links to an explicit adjacency list.

[Installation](tent/install.cpp) keeps the physical contexts alive and exposes
one logical NIC at the first selected topology entry. Both peers need
compatible settings, SDK ABI, byte order and ordered rail IDs. The V2 Jetty
bootstrap carries the stable Jetty IDs and, when enabled, probe segments.
The adapter supports polling and one-sided READ/WRITE. See the
[default loader tests](tests/install_test.cpp) and the
[explicit adapter tests](tests/adapter_test.cpp).

### Per-path throughput

Set `MC_UB_RM_PATH_STATS=1` before starting the TENT process that issues
READs or WRITEs. The physical RM adapter logs one INFO line named
`ub_rm_path_stats` per bound local rail and remote EID each second, including
idle paths. This works with pools or probe-only RM. It is off by default and
independent of request sampling, `MC_UB_RM_PATH_DIAG` and
`MC_UB_RM_FAULT_DIAG`. A native bonding device does not expose these paths.

Group rows from one device by `end_ns` (host steady clock) to compare paths.
Each row includes `rail`, `device_group`, `eid_index`, `local_eid` and
`remote_eid`. Aliases and replacement Jettys share a row for the same pair.

* `completed_bytes`, `completed_wrs`, `read_bytes` and `write_bytes` count
  successful business completions during the window. Probes are excluded.
  `bandwidth_GBps` is decimal GB/s, computed as completed bytes divided by
  the actual `interval_ns`. A WR spanning two windows counts when it settles.
* `inflight_bytes` and `inflight_wrs` are outstanding at the window end.
  `isolated` records probe isolation and `eligible` indicates whether a
  live binding is available for routing, independently of queue credits.
* `error_count` counts immediate post failures (excluding `EAGAIN`) and
  failed or unknown settlements once each. `retry_count` counts native
  replays on the new rail after a proven rejection. Higher-level resubmissions
  and credit waits are excluded.
* On shutdown, `final=1` marks any remaining activity in the last partial
  window. Shutdown disables routing, so use `final=0` for path health.

## Build

For a source build outside Mooncake, copy `ub-reliability-core/` and `ub-reliability/`
as siblings. A standalone installation combines their public headers under
one include directory. Rebuild consumers after updating the shared types.

From this directory, point `URMA_ROOT` at an installed SDK or the directory
containing `urma_api.h`, `urma_types.h` and `urma_opcode.h`.

```sh
cmake -S . -B build -DURMA_ROOT=/path/to/umdk -DBUILD_UNIT_TESTS=ON
cmake --build build
ctest --test-dir build --output-on-failure
cmake --install build --prefix "$PWD/dist"
```

The native archive uses the SDK's C functions. If CMake cannot find
`liburma`, the final executable must supply it. The test executable implements
those functions in process and requires only the headers. For the
SDK-independent attempt state machine alone, set
`-DUB_RELIABILITY_DEVICE=OFF` and link `ub_reliability_portable`.

## Connecting

1. Call `Device::create` with one verified physical `Rail` per path. Each
   entry carries a shared context, JFC/JFR/Jetty configuration, a unique
   nonzero path ID, explicit queue depths and RM transport mode. The device
   creates one JFC and shared JFR per rail and attaches its Jettys to them.
   The module chooses the initial rail by topology rank, breaking ties in
   inventory order. Use one device per ordered socket or qpair. The host
   retains the SDK runtime and any event channels.
2. Exchange `jettyIds()` using the existing authenticated bootstrap channel.
   Match physical paths by ID before passing the ordered peer descriptors
   to `importJetty`. All vector arguments follow the local rail order.
   For native verification, set `Options::native_probe` on both ends and
   exchange `probeSegments()` in the same order. Put each remote descriptor
   into `Peer::probe_segment`. Keep the dedicated probe areas registered
   until the peer has stopped probing. Confirm that both peers agree on
   `activePath()` before enabling messages.
3. Register the same memory range in each context with `registerSegment`.
   Exchange `descriptors(local)` and call `importSegment` for one-sided
   traffic. Use the logical handle's first-rail address plus byte offset.
   The device translates both the address and segment for each selected
   physical rail. Logical handles belong to this device only.
4. Post receives before publishing readiness to the peer. Drive
   `pollJfc` regularly, including during failure, recovery and shutdown.
   The adapter owns buffer lifetime, control messages and protocol completion.

## Posting work

The following sketch assumes a connected device, a logical target and a
registered local segment. A zero-length SEND can use an empty source SGL.

```cpp
urma_sge_t sge{address, length, local, nullptr};
urma_jfs_wr_t wr{};
wr.opcode = URMA_OPC_SEND;
wr.tjetty = peer;
wr.flag.bs.complete_enable = 1;
wr.user_ctx = cookie;
wr.send.src = length ? urma_sg_t{&sge, 1} : urma_sg_t{};
urma_jfs_wr_t* bad = nullptr;
int rc = device->postJettySendWr(&wr, &bad);
```

| Entry point | Contract |
| --- | --- |
| `postJettySendWr` | READ, WRITE, WRITE_IMM, SEND, SEND_IMM and SEND_INVALIDATE. Supply registered local SGEs and one imported remote SGE for READ/WRITE. Invalidate uses an imported segment. |
| `postJfrWr`, `postJettyRecvWr` | Receive SGEs refer to registered local memory. Each receive is posted once on the active rail. |
| `pollJfc` | Returns the number of logical records or a negative error. Preserves FIFO separately for sends and receives by default. Restores the host cookie even when several WRs share it. |
| `releaseSegment`, `unimportJetty` | Return `EBUSY` while referenced by a queued operation. |

The library copies descriptors, never payloads. A linked chain is submitted
one WR at a time. On failure `bad_wr` identifies the first unconsumed input
WR. An ambiguous native result consumes that WR and requires a fence.
Never replay the consumed prefix. The device requests internal completion
even for unsignalled work and suppresses successful unsignalled records.
Keep those buffers valid through an ordered signalled completion or drain.
Bare user segments, driver extensions, bypass doorbells, atomics and RC
are outside this interface.

For a YLT-style socket, post the receive queue via `postJfrWr`, submit SEND
with zero or one SGE, and dispatch callbacks in completion order. For a
storage adapter, pass the command capsule and optional payload as SGEs.
Keep qpair and CID ownership in the adapter. A local send completion only
settles transport ownership. The NVMe command still needs its response.
The tests exercise these WR layouts with a fake provider. They do not
exercise a live YLT peer or SPDK controller.

## Routing and send pools

With pooling disabled, each rail posts directly through its advertised
Jetty, subject to SQ depth and JFC credits. With pooling enabled, each rail
has one stable advertised Jetty for ordered traffic and a separate
pool of `send_jettys_per_rail` send Jettys (default 6). An unordered READ or
WRITE leases one member exclusively until completion or a proven fence.
After route selection, the pool leases the most recently returned member
first (LIFO). Fresh replacements follow all previously returned members.
All business queues share the rail's JFC budget. The advertised Jetty ID
stays stable.

TENT enables `background_maintenance`. Each pooled device runs separate
retirement and refill workers alongside the maintenance loop. The workers
release the device lock during native deletion and creation. Deletion
temporarily pauses posting and polling on the affected JFC. Replacement
capacity remains subject to the per-rail and shared device budgets.
With background maintenance disabled, polling drives both operations.
Retirement moves the faulty member to ERROR and waits for its own flush-done
marker and an empty software send queue, or equivalent provider proof.
Only then may it enter RESET and be deleted. The replacement has to be
created successfully before the pool returns its credit.

For every unordered WR, `chooseReadWritePath` passes the peer's usable paths to
the core router. A candidate needs a healthy local rail, a non-isolated
peer path, JFC space and a free member or direct SQ credit. Lower topology rank wins. Ties use
JFC and pool occupancy, in-flight WRs and bytes on the path, then smoothed
bandwidth from completed transfers. Equivalent candidates rotate.

The TENT adapter imports RM targets with `URMA_CTP`. It enables
`unordered_pool_completions` for its individually signalled, token-addressed
WRs. A slow rail cannot hold up a completed slice on another rail. Native
callers retain FIFO delivery by default, including for reused cookies.

A link rejection with proven zero acceptance can try each other rail once.
Pool pressure returns `EAGAIN`. TENT retains that unposted WR against the
logical Jetty depth and retries it during polling. Quiescence cancels
unposted work. Ambiguous acceptance never triggers immediate replay.
For TENT, a zero `send_timeout` selects the default `UbParams` slice timeout
(5 seconds). Set it explicitly when tuning the worker deadline. Standalone
callers use zero to disable the send deadline.
Ordered operations wait for pooled work to settle. If routing changed the
active rail, confirm it with the peer before posting messages or receives.

## Fault verification and recovery

A failed pooled Jetty retires independently. A business transport error,
ambiguous post or configured send timeout requests verification of the
affected peer on that rail. Business CQE 4 retains its native status and
maps to TENT's retryable remote path error. A local device operation error
takes the physical rail out of service. Invalid lengths, local data poison,
unsupported opcodes and queue pressure do not start verification. Multiple failures on the same path
share one outstanding check. Healthy paths have no periodic probe traffic.

Native probing uses a one-byte WRITE to the peer's dedicated probe area.
The probe Jetty, JFR and JFC are created on demand. Probe CQEs never reach
the business completion queue. A host supplying `Options::probe` instead
returns a native `urma_cr_status_t` for the requested path. Callbacks must
be nonblocking, nonthrowing and must not reenter the device.

| Probe CQE | Effect on this peer and rail |
| --- | --- |
| Success | Restore eligibility if the local rail is available and stop probing. |
| 4 (`URMA_CR_LOC_ACCESS_ERR`) | Isolate and retry at `probe_interval`. Replace the probe Jetty on the first failure and every `probe_retire_interval` failures by default. |
| 9 (`URMA_CR_ACK_TIMEOUT_ERR`) | Isolate, replace the probe Jetty and exponentially back off up to `probe_backoff_max`. |
| Any other error | Preserve current health. Continue recovery only if already isolated. |

`pathState(id, target)` includes peer isolation. `pathState(id)` reports
local rail health. A software timeout or stale probe result cannot establish
a path fault or recovery. An expired probe retains ownership until a terminal
CQE or drain proof. Poll regularly to drive verification, recovery and refill.
Use `reportFault` and `reportRecovery` for external local rail events. A
drained queue generation requires a rebuild before it can be used again.

## Ordered recovery and shutdown

* Polling starts asynchronous error flush. A terminal CQE settles a known
  accepted request. Ambiguous posts and duplicate completions require
  `Options::drained` to prove the end of DMA and completion responsibility
  for every slot, including the shared receive queue. Without that proof
  the device retains ownership. A timeout is never a fence. Unknown results
  surface as `URMA_CR_WR_FLUSH_ERR` and require protocol-level recovery.
* Inspect `pathState` during recovery. Quiesce the old connection, drain
  records and exchange the module's `proposedPath()` value. Zero means no
  proposal is ready. Only when both proposals match, confirm the ID and a
  fresh peer epoch via `activate` on both ends. An obsolete or mismatched
  proposal cannot redirect a queue. Keep the connection quiesced while
  proposals differ. Repost receives before resuming messages. For a retired
  rail, release old peer handles, call `rebuildPath`, then repeat descriptor
  exchange and import before activating the new queue generation.
* To stop, call `beginStop`, poll to dispatch outstanding records, then
  retry `close` until successful. Do not destroy an active device. Its
  destructor terminates on failed close to prevent silently freeing memory
  while the provider may still own DMA.
