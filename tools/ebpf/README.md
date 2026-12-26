# Sluice eBPF / USDT Diagnostic Pack (`tools/ebpf/`)

Offline, zero-runtime-dependency `bpftrace` diagnostic scripts for inspecting
Sluice Core control-plane anomalies and `io_uring` backpressure in production on
Linux.

## Guarantees

- **Zero runtime dependencies**: Sluice never links `libbpf` or spawns telemetry
  threads; these `.bt` scripts attach purely from outside the process.
- **Zero writable globals / zero USDT semaphores**: Opt-in probes built with
  `-DSLUICE_ENABLE_USDT=ON` emit single-NOP `.note.stapsdt` ELF notes via
  `DTRACE_PROBE*` / `STAP_PROBE*` only (never `*_ENABLED` / `_semaphore`
  variables) and leave Core's 102-symbol ABI untouched.
- **Default OFF**: `-DSLUICE_ENABLE_USDT` defaults to `OFF`; without it, probes
  compile away to zero instructions.

## Build Prerequisite (USDT Scripts)

```bash
# Ubuntu / Debian: sudo apt-get install systemtap-sdt-dev bpftrace
cmake -S . -B build-usdt -G Ninja -DSLUICE_ENABLE_USDT=ON
cmake --build build-usdt
```

Verify `.note.stapsdt` notes are present:

```bash
readelf -n build-usdt/libsluice.so.1 | grep -E "Provider:|Name:"
```

## Scripts

| Script | Attachment | Purpose |
| :--- | :--- | :--- |
| [`bytegate_heatmap.bt`](bytegate_heatmap.bt) | Core `usdt:<bin>:sluice:*` (5 probes) | ByteGate & ResourceLane overload counts, rejected `eff_bytes` / queue-depth log2 histograms, dynamic budget/limit changes, and `GATE`/`LANE` wait deadlines (`prim_kind` 2 or 3). |
| [`committer_hol.bt`](committer_hol.bt) | Core `usdt:<bin>:sluice:*` (7 probes) | OrderedCommitter sink errors, cancel-cascade triggers, `TraceRing` drop counts, and timer arm/fire/cancel lifecycles. |
| [`uring_enobufs.bt`](uring_enobufs.bt) | Kernel `tracepoint:io_uring:*` | `io_uring` provided-buffer exhaustion (`-ENOBUFS` / `-105`), cancellations (`-ECANCELED` / `-125`), and CQE result histograms filtered by PID (`0` = all). Documents the 3 opt-in `sluice_net:*` module USDT probes. |
| [`module_diag.bt`](module_diag.bt) | Module `usdt:<bin>:sluice_{net,ipc,control,micro}:*` (9 probes) | Unified opt-in module USDT collector covering all 9 canonical probes across `sluice_net` (3), `sluice_ipc` (2), `sluice_control` (2), and `sluice_micro` (2). |

### Usage Examples

```bash
sudo bpftrace tools/ebpf/bytegate_heatmap.bt /path/to/libsluice.so.1
sudo bpftrace tools/ebpf/committer_hol.bt    /path/to/libsluice.so.1
sudo bpftrace tools/ebpf/uring_enobufs.bt    <target_pid>   # or 0 for all
sudo bpftrace tools/ebpf/module_diag.bt      /path/to/target_binary_or_so
```

## Probe Catalog

### Core USDT Probes (`provider: sluice`, 11/11 covered by `.bt` pack)

- `gate_overloaded(obj_id, lane_class, eff_bytes, queued_ops)`
- `gate_budget_changed(obj_id, total_bytes, fast_reserve_bytes)`
- `lane_overloaded(obj_id, lane_class)`
- `lane_limit_changed(obj_id, active_limit_k, fast_reserve_k)`
- `deadline_exceeded(prim_kind, obj_id, cancel_src_or_tag)`
- `committer_sink_error(obj_id, ordinal, err_code)`
- `cancel_trigger(obj_id, next_ord, effective_reason, cancel_src)`
- `trace_ring_drop(total_dropped, ring_capacity)`
- `timer_armed(obj_id, deadline_ns, user_tag)`
- `timer_fired(obj_id, user_tag, err_code)`
- `timer_cancelled(obj_id, user_tag, cancel_src)`

### Opt-in Module USDT Probes (`modules/telemetry/include/sluice/telemetry/module_usdt.hpp`, 9/9 covered by `module_diag.bt`)

- `sluice_net:pbuf_enobufs(ring_id, bgid, inflight_ops)`
- `sluice_net:multishot_fallback(fd, err_code, global_flag)`
- `sluice_net:send_zc_notif(fd, bytes, notif_flags)`
- `sluice_ipc:slab_alloc_exhausted(pool_id, slot_count, active_slots)`
- `sluice_ipc:slab_orphan_reclaimed(pool_id, dead_role, reclaimed_count)`
- `sluice_control:breaker_tripped(open_gen, reason_code, rate_permille)`
- `sluice_control:codel_shed(priority_level, sojourn_ns, drop_count)`
- `sluice_micro:post_overloaded(worker_count, inbox_cap, batch_size)`
- `sluice_micro:external_help(worker_count, active_searchers, parked_workers)`

## Offline Self-Check (No Root / Kernel Required)

```bash
python3 tools/ebpf/check_ebpf_probes.py --repo-root .
```
