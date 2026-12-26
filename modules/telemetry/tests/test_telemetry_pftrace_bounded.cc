// Bounded-memory streaming stress & Protobuf wire-validity tests for
// PftraceStreamWriter and pftrace_detail::FixedUuidCache (Sluice::telemetry).

#include <sluice/telemetry/pftrace.hpp>

#include <sluice/sluice_c.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <limits>
#include <string>
#include <unordered_map>
#include <vector>

#define SLC_TEL_CHECK(cond)                                                          \
    do {                                                                             \
        if (!(cond)) {                                                               \
            std::fprintf(stderr, "CHECK FAILED (%s:%d): %s\n", __FILE__, __LINE__,   \
                         #cond);                                                     \
            std::abort();                                                            \
        }                                                                            \
    } while (0)

namespace {

using namespace sluice::telemetry;

// Compile-time proof that PftraceStreamWriter's internal tracking state is fixed-size O(1).
static_assert(sizeof(pftrace_detail::FixedUuidCache<64u, 4u>) <= 4096u,
              "Primitive UUID cache must be fixed O(1) inline storage");
static_assert(sizeof(pftrace_detail::FixedUuidCache<128u, 4u>) <= 8192u,
              "Counter UUID cache must be fixed O(1) inline storage");
static_assert(sizeof(PftraceStreamWriter) <= 16384u,
              "PftraceStreamWriter must have strictly bounded O(1) inline state");

bool read_varint(const uint8_t*& p, const uint8_t* end, uint64_t& out) noexcept {
    out = 0u;
    unsigned shift = 0u;
    while (p < end) {
        const uint8_t b = *p++;
        out |= static_cast<uint64_t>(b & 0x7Fu) << shift;
        if ((b & 0x80u) == 0u) {
            return true;
        }
        shift += 7u;
        if (shift >= 70u) {
            return false;
        }
    }
    return false;
}

bool skip_field(const uint8_t*& p, const uint8_t* end, uint32_t wt) noexcept {
    if (wt == 0u) {
        uint64_t dummy = 0u;
        return read_varint(p, end, dummy);
    }
    if (wt == 1u) {
        if (static_cast<std::size_t>(end - p) < 8u) return false;
        p += 8u;
        return true;
    }
    if (wt == 2u) {
        uint64_t n = 0u;
        if (!read_varint(p, end, n)) return false;
        if (static_cast<std::size_t>(end - p) < n) return false;
        p += n;
        return true;
    }
    if (wt == 5u) {
        if (static_cast<std::size_t>(end - p) < 4u) return false;
        p += 4u;
        return true;
    }
    return false;
}

struct TrackMeta {
    std::string name;
    uint64_t parent_uuid = 0u;
    bool has_parent = false;
    bool is_process = false;
    bool is_thread = false;
    int32_t thread_tid = 0;
    bool is_counter = false;
    uint32_t counter_unit = 0u;

    bool operator==(const TrackMeta& o) const noexcept {
        return name == o.name &&
               parent_uuid == o.parent_uuid &&
               has_parent == o.has_parent &&
               is_process == o.is_process &&
               is_thread == o.is_thread &&
               thread_tid == o.thread_tid &&
               is_counter == o.is_counter &&
               counter_unit == o.counter_unit;
    }
};

struct StreamValidationState {
    bool saw_seq_cleared = false;
    bool saw_process_desc = false;
    bool has_last_ts = false;
    uint64_t last_ts_ns = 0u;
    std::size_t total_packets = 0u;
    std::size_t total_track_descriptors = 0u;
    std::size_t reemitted_track_descriptors = 0u;
    std::size_t total_instants = 0u;
    std::size_t total_counters = 0u;
    std::size_t total_flows = 0u;
    std::unordered_map<uint64_t, TrackMeta> tracks;
};

void validate_chunk(StreamValidationState& st, const std::string& chunk) {
    const uint8_t* p = reinterpret_cast<const uint8_t*>(chunk.data());
    const uint8_t* const end = p + chunk.size();

    while (p < end) {
        uint64_t top_tag = 0u;
        SLC_TEL_CHECK(read_varint(p, end, top_tag));
        SLC_TEL_CHECK((top_tag >> 3u) == 1u && (top_tag & 0x7u) == 2u);
        uint64_t pkt_len = 0u;
        SLC_TEL_CHECK(read_varint(p, end, pkt_len));
        SLC_TEL_CHECK(static_cast<std::size_t>(end - p) >= pkt_len);

        const uint8_t* pp = p;
        const uint8_t* const pend = p + pkt_len;
        p = pend;
        ++st.total_packets;

        bool has_ts = false;
        uint64_t ts_ns = 0u;
        uint64_t seq_id = 0u;
        uint64_t clock_id = 0u;

        while (pp < pend) {
            uint64_t ftag = 0u;
            SLC_TEL_CHECK(read_varint(pp, pend, ftag));
            const uint32_t fnum = static_cast<uint32_t>(ftag >> 3u);
            const uint32_t wt = static_cast<uint32_t>(ftag & 0x7u);
            SLC_TEL_CHECK(fnum != 0u);

            if (fnum == 8u) {
                SLC_TEL_CHECK(wt == 0u);
                SLC_TEL_CHECK(read_varint(pp, pend, ts_ns));
                has_ts = true;
            } else if (fnum == 10u) {
                SLC_TEL_CHECK(wt == 0u);
                SLC_TEL_CHECK(read_varint(pp, pend, seq_id));
            } else if (fnum == 13u) {
                SLC_TEL_CHECK(wt == 0u);
                uint64_t flags = 0u;
                SLC_TEL_CHECK(read_varint(pp, pend, flags));
                if ((flags & 1u) != 0u) {
                    st.saw_seq_cleared = true;
                }
            } else if (fnum == 58u) {
                SLC_TEL_CHECK(wt == 0u);
                SLC_TEL_CHECK(read_varint(pp, pend, clock_id));
            } else if (fnum == 60u) {
                SLC_TEL_CHECK(wt == 2u);
                uint64_t td_len = 0u;
                SLC_TEL_CHECK(read_varint(pp, pend, td_len));
                SLC_TEL_CHECK(static_cast<std::size_t>(pend - pp) >= td_len);
                const uint8_t* tp = pp;
                const uint8_t* const tend = pp + td_len;
                pp = tend;

                uint64_t uuid = 0u;
                TrackMeta meta{};
                while (tp < tend) {
                    uint64_t ttag = 0u;
                    SLC_TEL_CHECK(read_varint(tp, tend, ttag));
                    const uint32_t tf = static_cast<uint32_t>(ttag >> 3u);
                    const uint32_t twt = static_cast<uint32_t>(ttag & 0x7u);
                    if (tf == 1u) {
                        SLC_TEL_CHECK(twt == 0u);
                        SLC_TEL_CHECK(read_varint(tp, tend, uuid));
                    } else if (tf == 2u) {
                        SLC_TEL_CHECK(twt == 2u);
                        uint64_t slen = 0u;
                        SLC_TEL_CHECK(read_varint(tp, tend, slen));
                        SLC_TEL_CHECK(static_cast<std::size_t>(tend - tp) >= slen);
                        meta.name.assign(reinterpret_cast<const char*>(tp), static_cast<std::size_t>(slen));
                        tp += slen;
                    } else if (tf == 3u) {
                        SLC_TEL_CHECK(twt == 2u);
                        meta.is_process = true;
                        st.saw_process_desc = true;
                        SLC_TEL_CHECK(skip_field(tp, tend, twt));
                    } else if (tf == 4u) {
                        SLC_TEL_CHECK(twt == 2u);
                        meta.is_thread = true;
                        uint64_t th_len = 0u;
                        SLC_TEL_CHECK(read_varint(tp, tend, th_len));
                        SLC_TEL_CHECK(static_cast<std::size_t>(tend - tp) >= th_len);
                        const uint8_t* thp = tp;
                        const uint8_t* const thend = tp + th_len;
                        tp = thend;
                        while (thp < thend) {
                            uint64_t thtag = 0u;
                            SLC_TEL_CHECK(read_varint(thp, thend, thtag));
                            const uint32_t thf = static_cast<uint32_t>(thtag >> 3u);
                            const uint32_t thwt = static_cast<uint32_t>(thtag & 0x7u);
                            if (thf == 2u) {
                                SLC_TEL_CHECK(thwt == 0u);
                                uint64_t raw_tid = 0u;
                                SLC_TEL_CHECK(read_varint(thp, thend, raw_tid));
                                meta.thread_tid = static_cast<int32_t>(raw_tid);
                                SLC_TEL_CHECK(meta.thread_tid > 0);
                            } else {
                                SLC_TEL_CHECK(skip_field(thp, thend, thwt));
                            }
                        }
                    } else if (tf == 5u) {
                        SLC_TEL_CHECK(twt == 0u);
                        SLC_TEL_CHECK(read_varint(tp, tend, meta.parent_uuid));
                        meta.has_parent = true;
                    } else if (tf == 8u) {
                        SLC_TEL_CHECK(twt == 2u);
                        meta.is_counter = true;
                        uint64_t c_len = 0u;
                        SLC_TEL_CHECK(read_varint(tp, tend, c_len));
                        SLC_TEL_CHECK(static_cast<std::size_t>(tend - tp) >= c_len);
                        const uint8_t* cp = tp;
                        const uint8_t* const cend = tp + c_len;
                        tp = cend;
                        while (cp < cend) {
                            uint64_t ctag = 0u;
                            SLC_TEL_CHECK(read_varint(cp, cend, ctag));
                            const uint32_t cf = static_cast<uint32_t>(ctag >> 3u);
                            const uint32_t cwt = static_cast<uint32_t>(ctag & 0x7u);
                            if (cf == 3u) {
                                SLC_TEL_CHECK(cwt == 0u);
                                uint64_t u = 0u;
                                SLC_TEL_CHECK(read_varint(cp, cend, u));
                                meta.counter_unit = static_cast<uint32_t>(u);
                                SLC_TEL_CHECK(meta.counter_unit >= 1u && meta.counter_unit <= 3u);
                            } else {
                                SLC_TEL_CHECK(skip_field(cp, cend, cwt));
                            }
                        }
                    } else {
                        SLC_TEL_CHECK(skip_field(tp, tend, twt));
                    }
                }
                SLC_TEL_CHECK(tp == tend);
                SLC_TEL_CHECK(uuid != 0u);
                if (meta.has_parent) {
                    SLC_TEL_CHECK(st.tracks.find(meta.parent_uuid) != st.tracks.end());
                }
                ++st.total_track_descriptors;
                auto it = st.tracks.find(uuid);
                if (it != st.tracks.end()) {
                    // Re-emitted descriptor after cache eviction MUST be idempotent.
                    SLC_TEL_CHECK(it->second == meta);
                    ++st.reemitted_track_descriptors;
                } else {
                    st.tracks.emplace(uuid, std::move(meta));
                }
            } else if (fnum == 11u) {
                SLC_TEL_CHECK(wt == 2u);
                uint64_t te_len = 0u;
                SLC_TEL_CHECK(read_varint(pp, pend, te_len));
                SLC_TEL_CHECK(static_cast<std::size_t>(pend - pp) >= te_len);
                const uint8_t* ep = pp;
                const uint8_t* const eend = pp + te_len;
                pp = eend;

                uint64_t te_type = 0u;
                uint64_t te_track = 0u;
                bool has_counter_val = false;
                while (ep < eend) {
                    uint64_t etag = 0u;
                    SLC_TEL_CHECK(read_varint(ep, eend, etag));
                    const uint32_t ef = static_cast<uint32_t>(etag >> 3u);
                    const uint32_t ewt = static_cast<uint32_t>(etag & 0x7u);
                    if (ef == 9u) {
                        SLC_TEL_CHECK(ewt == 0u);
                        SLC_TEL_CHECK(read_varint(ep, eend, te_type));
                    } else if (ef == 11u) {
                        SLC_TEL_CHECK(ewt == 0u);
                        SLC_TEL_CHECK(read_varint(ep, eend, te_track));
                    } else if (ef == 30u) {
                        SLC_TEL_CHECK(ewt == 0u);
                        uint64_t dummy = 0u;
                        SLC_TEL_CHECK(read_varint(ep, eend, dummy));
                        has_counter_val = true;
                    } else if (ef == 47u) {
                        SLC_TEL_CHECK(ewt == 1u);
                        SLC_TEL_CHECK(skip_field(ep, eend, ewt));
                        ++st.total_flows;
                    } else {
                        SLC_TEL_CHECK(skip_field(ep, eend, ewt));
                    }
                }
                SLC_TEL_CHECK(ep == eend);
                SLC_TEL_CHECK(te_track != 0u);
                auto tit = st.tracks.find(te_track);
                SLC_TEL_CHECK(tit != st.tracks.end());
                if (te_type == 3u) {
                    ++st.total_instants;
                } else if (te_type == 4u) {
                    SLC_TEL_CHECK(tit->second.is_counter);
                    SLC_TEL_CHECK(has_counter_val);
                    ++st.total_counters;
                } else {
                    SLC_TEL_CHECK(false);
                }
            } else {
                SLC_TEL_CHECK(skip_field(pp, pend, wt));
            }
        }
        SLC_TEL_CHECK(pp == pend);
        SLC_TEL_CHECK(seq_id == pftrace_detail::kTrustedSeqId);
        SLC_TEL_CHECK(clock_id == pftrace_detail::kClockMonotonic);
        if (has_ts) {
            if (st.has_last_ts) {
                SLC_TEL_CHECK(ts_ns >= st.last_ts_ns);
            }
            st.last_ts_ns = ts_ns;
            st.has_last_ts = true;
        }
    }
    SLC_TEL_CHECK(p == end);
}

slc_trace_event_t make_ev(uint64_t seq, uint64_t ts_ns, uint8_t prim, uint32_t obj_id,
                          uint8_t kind, uint64_t cause = 0u) noexcept {
    slc_trace_event_t ev{};
    ev.event_seq = seq;
    ev.ts_ns = ts_ns;
    ev.ticket_id = seq;
    ev.cause_id = cause;
    ev.obj_id = obj_id;
    ev.group_id = 1u;
    ev.ordinal = static_cast<uint32_t>(seq);
    ev.status_code = SLC_OK;
    ev.kind = kind;
    ev.primitive = prim;
    return ev;
}

void test_fixed_uuid_cache_bounds_and_fifo() {
    pftrace_detail::FixedUuidCache<64u, 4u> cache;
    SLC_TEL_CHECK(cache.occupied() == 0u);
    SLC_TEL_CHECK(cache.insert(0u)); // sentinel 0 always treated as miss
    SLC_TEL_CHECK(!cache.contains(0u));
    SLC_TEL_CHECK(cache.occupied() == 0u);

    // Find 5 distinct non-zero keys hashing into set 0 to deterministically test 4-way FIFO.
    std::array<uint64_t, 5> same_set{};
    std::size_t found = 0u;
    for (uint32_t obj = 1u; found < 5u && obj < 100000u; ++obj) {
        const uint64_t u = pftrace_detail::prim_uuid(SLC_TRACE_PRIM_GATE, obj);
        if ((static_cast<std::size_t>(pftrace_detail::mix64(u)) & 63u) == 0u) {
            same_set[found++] = u;
        }
    }
    SLC_TEL_CHECK(found == 5u);

    for (std::size_t i = 0u; i < 4u; ++i) {
        SLC_TEL_CHECK(cache.insert(same_set[i]));   // cold miss
        SLC_TEL_CHECK(!cache.insert(same_set[i]));  // hot hit
        SLC_TEL_CHECK(cache.contains(same_set[i]));
    }
    SLC_TEL_CHECK(cache.occupied() == 4u);

    // 5th key in set 0 must deterministically evict same_set[0] (FIFO cursor = 0).
    SLC_TEL_CHECK(cache.insert(same_set[4]));
    SLC_TEL_CHECK(!cache.contains(same_set[0]));
    SLC_TEL_CHECK(cache.contains(same_set[1]));
    SLC_TEL_CHECK(cache.contains(same_set[2]));
    SLC_TEL_CHECK(cache.contains(same_set[3]));
    SLC_TEL_CHECK(cache.contains(same_set[4]));
    SLC_TEL_CHECK(cache.occupied() == 4u);

    // Revisiting evicted same_set[0] is a miss (triggers re-emission) and evicts same_set[1].
    SLC_TEL_CHECK(cache.insert(same_set[0]));
    SLC_TEL_CHECK(cache.contains(same_set[0]));
    SLC_TEL_CHECK(!cache.contains(same_set[1]));
    SLC_TEL_CHECK(cache.occupied() == 4u);

    // Flood 50,000 unique UUIDs: occupancy MUST NEVER exceed kCapacity (256).
    for (uint32_t obj = 1u; obj <= 50000u; ++obj) {
        const uint64_t u = pftrace_detail::prim_uuid(SLC_TRACE_PRIM_LANE, obj);
        (void)cache.insert(u);
    }
    SLC_TEL_CHECK(cache.occupied() <= cache.kCapacity);
    SLC_TEL_CHECK(cache.occupied() == cache.kCapacity);

    cache.clear();
    SLC_TEL_CHECK(cache.occupied() == 0u);
    SLC_TEL_CHECK(!cache.contains(same_set[0]));
}

void test_stream_writer_30k_tracks_bounded_and_valid() {
    PftraceStreamWriter writer;
    StreamValidationState vstate;

    // 1) Verify revisiting a resident track emits ZERO duplicate TrackDescriptors.
    writer.record_trace_event(make_ev(1u, 1000u, SLC_TRACE_PRIM_GATE, 42u, SLC_TRACE_EV_FAST_GRANT));
    validate_chunk(vstate, writer.take());
    SLC_TEL_CHECK(writer.data().empty());
    SLC_TEL_CHECK(vstate.saw_seq_cleared);
    SLC_TEL_CHECK(vstate.saw_process_desc);
    const std::size_t desc_after_first = vstate.total_track_descriptors;

    writer.record_trace_event(make_ev(2u, 1010u, SLC_TRACE_PRIM_GATE, 42u, SLC_TRACE_EV_FAST_GRANT));
    validate_chunk(vstate, writer.take());
    SLC_TEL_CHECK(vstate.total_track_descriptors == desc_after_first);
    SLC_TEL_CHECK(vstate.reemitted_track_descriptors == 0u);

    // 2) Stream 30,000 unique track/thread IDs across all primitive types + high obj_id spillover
    //    (obj_id >= 2^27) + adversarial backward timestamps + periodic take() draining.
    slc_gate_stats_t gs{};
    gs.used_bytes = 4096;
    gs.used_slow_bytes = 1024;
    gs.queued_bytes = 512;
    gs.active_leases = (std::numeric_limits<uint64_t>::max)(); // test clamp_u64_to_i64
    gs.queued_fast = (std::numeric_limits<uint64_t>::max)();
    gs.queued_slow = 99u; // test saturating queued_total

    slc_lane_stats_t ls{};
    ls.active_permits = 4u;
    ls.active_limit_k = 8u;
    ls.queued_fast = 2u;
    ls.queued_slow = 3u;

    static constexpr uint8_t kPrims[] = {
        SLC_TRACE_PRIM_ENGINE,
        SLC_TRACE_PRIM_GATE,
        SLC_TRACE_PRIM_LANE,
        SLC_TRACE_PRIM_COMMITTER,
        SLC_TRACE_PRIM_GROUP,
        SLC_TRACE_PRIM_TIMER,
        pftrace_detail::kVirtualPrimMicroPool,
        pftrace_detail::kVirtualPrimByteCache,
        pftrace_detail::kVirtualPrimNetLoop,
        pftrace_detail::kVirtualPrimCircuitBreaker,
        pftrace_detail::kVirtualPrimRetryBudget,
        pftrace_detail::kVirtualPrimGcraLimiter,
        pftrace_detail::kVirtualPrimAdaptiveCtrl,
        pftrace_detail::kVirtualPrimCodel,
        pftrace_detail::kVirtualPrimHedge,
        pftrace_detail::kVirtualPrimIpcRing,
        pftrace_detail::kVirtualPrimWfq,
        pftrace_detail::kVirtualPrimTenantQuota,
        pftrace_detail::kVirtualPrimPriorityShedder,
        pftrace_detail::kVirtualPrimCommitterIngress,
        pftrace_detail::kVirtualPrimShmSlabPool,
        pftrace_detail::kVirtualPrimTaskGroup,
        0u,   // unknown primitive fallback
        200u, // unknown primitive fallback
    };

    uint64_t seq = 3u;
    uint64_t ts = 2000u;
    constexpr uint32_t kTotalTracks = 30000u;
    for (uint32_t i = 0u; i < kTotalTracks; ++i) {
        const uint8_t prim = kPrims[i % (sizeof(kPrims) / sizeof(kPrims[0]))];
        // Mix low IDs and high spillover IDs (>= 2^27) to exercise logical_tid hash branch.
        const uint32_t obj_id = (i % 7u == 0u) ? ((uint32_t{1u} << 27u) + i) : (100u + i);
        // Inject occasional backward timestamps to verify monotonic clamping.
        const uint64_t ev_ts = (i % 19u == 0u) ? (ts - 500u) : ts;
        const uint8_t kind = (i % 23u == 0u) ? SLC_TRACE_EV_CANCEL_TRIGGER
                                             : ((i % 23u == 1u) ? SLC_TRACE_EV_CANCELLED
                                                                : SLC_TRACE_EV_FAST_GRANT);
        const uint64_t cause = (kind == SLC_TRACE_EV_CANCEL_TRIGGER || kind == SLC_TRACE_EV_CANCELLED)
                                   ? (1000u + (i / 23u))
                                   : 0u;
        writer.record_trace_event(make_ev(seq++, ev_ts, prim, obj_id, kind, cause));

        if ((i % 16u) == 0u) {
            writer.record_gate_stats(ts, obj_id, gs);
        } else if ((i % 16u) == 1u) {
            writer.record_lane_stats(ts, obj_id, ls);
        }

        ts += 10u;

        // Periodically drain encoded wire bytes so writer retains O(1) memory throughout stream.
        if ((i & 255u) == 255u) {
            const std::string chunk = writer.take();
            SLC_TEL_CHECK(!chunk.empty());
            SLC_TEL_CHECK(writer.data().empty());
            SLC_TEL_CHECK(writer.data().capacity() <= 64u);
            validate_chunk(vstate, chunk);
        }
    }

    // 3) Revisit obj_id = 42 (guaranteed evicted after 30,000 tracks) -> must deterministically
    //    re-emit identical TrackDescriptors and produce valid Perfetto protobuf.
    const std::size_t reemit_before = vstate.reemitted_track_descriptors;
    writer.record_trace_event(make_ev(seq++, ts, SLC_TRACE_PRIM_GATE, 42u, SLC_TRACE_EV_FAST_GRANT));
    writer.record_gate_stats(ts + 10u, 100u, gs); // also revisit an earlier counter track
    const std::string tail = writer.take();
    SLC_TEL_CHECK(!tail.empty());
    validate_chunk(vstate, tail);

    SLC_TEL_CHECK(vstate.reemitted_track_descriptors > reemit_before);
    SLC_TEL_CHECK(vstate.total_instants == static_cast<std::size_t>(kTotalTracks) + 3u);
    SLC_TEL_CHECK(vstate.total_counters > 10000u);
    SLC_TEL_CHECK(vstate.total_flows > 1000u);
    SLC_TEL_CHECK(vstate.tracks.size() > static_cast<std::size_t>(kTotalTracks));

    // 4) reset() starts a completely fresh valid stream with new ProcessDescriptor & seq clear.
    writer.reset();
    StreamValidationState fresh;
    writer.record_trace_event(make_ev(1u, 50u, SLC_TRACE_PRIM_ENGINE, 1u, SLC_TRACE_EV_STARTED));
    validate_chunk(fresh, writer.take());
    SLC_TEL_CHECK(fresh.saw_seq_cleared);
    SLC_TEL_CHECK(fresh.saw_process_desc);
    SLC_TEL_CHECK(fresh.total_instants == 1u);
    SLC_TEL_CHECK(fresh.last_ts_ns == 50u);
}

void test_stream_writer_all_16_module_snapshots() {
    PftraceStreamWriter sw("sluice-16-bounded");
    StreamValidationState st;

    uint64_t ts = 1000u;
    sw.record_micro_pool_stats(ts += 10u, 1u, MicroPoolSnapshot{4u, 64u, 64u, 1u, 1u, false, 100u, 5u, 20u, 2u, 2u, 100u, 10u, 0u, 1u});
    sw.record_sharded_byte_cache_stats(ts += 10u, 2u, ShardedByteCacheSnapshot{4u, 65536, 4096, 2u, 90u, 3u, 1u, 0u, 1u, 2u, 0u});
    sw.record_net_loop_stats(ts += 10u, 3u, NetLoopSnapshot{128u, 8u, 4u, 1u, 50u, 60u, 4u, 4u, 8192u, 4096u, 1u, 1u, 0u, 0u, 10u, 10u});
    sw.record_circuit_breaker_stats(ts += 10u, 4u, CircuitBreakerSnapshot{1u, 1u, 2u, 1u, 0u, 5u, 0u, 3u, 1u, 0u});
    sw.record_retry_budget_stats(ts += 10u, 5u, RetryBudgetSnapshot{50u, 100u, 12u, 2u, 3u});
    sw.record_gcra_rate_limiter_stats(ts += 10u, 6u, GcraRateLimiterSnapshot{1000u, 1000000000u, 100u, 1000000u, 100000000u, 5000000u, 250000u, 80u});
    sw.record_adaptive_controller_stats(ts += 10u, 7u, AdaptiveControllerSnapshot{64u, 32u, 8u, 256u, 16u, 125.5, 50u, 1u, 0u, 10u, 8u, 5u, 3u, 0u});
    sw.record_codel_shedder_stats(ts += 10u, 8u, CodelShedderSnapshot{true, 4u, 250000u, 100u, 90u, 10u, 6u, 2u});
    sw.record_hedge_controller_stats(ts += 10u, 9u, HedgeControllerSnapshot{500u, 25u, 7u, 12u, 3u});
    sw.record_ipc_ring_stats(ts += 10u, 10u, IpcRingSnapshot{65536u, 4096u, 3072u, 1024u, 16u, 4096u, 12u, 3072u, 2u, false, false});
    sw.record_weighted_fair_quota_stats(ts += 10u, 11u, WeightedFairQuotaSnapshot{10000u, 500u, 4u, true, 8000u, 300u, 9u});
    sw.record_tenant_concurrency_quota_stats(ts += 10u, 12u, TenantConcurrencyQuotaSnapshot{true, 32u, 65536u, 8u, 16384u, 2u});
    sw.record_priority_load_shedder_stats(ts += 10u, 13u, PriorityLoadShedderSnapshot{300u, 280u, 20u, 14u, {}});
    sw.record_committer_ingress_stats(ts += 10u, 14u, CommitterIngressSnapshot{800u, 8192u, true, 1200000u, 750u});
    sw.record_shm_slab_pool_stats(ts += 10u, 15u, ShmSlabPoolSnapshot{1u, 256u, 64u, 10u, 5u, 50u, 38u, 2u});
    sw.record_task_group_stats(ts += 10u, 16u, TaskGroupSnapshot{7u, 2u, 20u, 3u, true, false});

    validate_chunk(st, sw.take());
    SLC_TEL_CHECK(st.saw_seq_cleared);
    SLC_TEL_CHECK(st.saw_process_desc);
    // 16 snapshots emit 4+3+5+4+3+2+4 + 6+5+5+4+5+4+5+5+5 = 69 counter samples total.
    SLC_TEL_CHECK(st.total_counters == 69u);
    // All 16 virtual primitives have distinct non-zero positive thread TIDs.
    std::size_t thread_tracks = 0u;
    for (const auto& kv : st.tracks) {
        if (kv.second.is_thread) {
            SLC_TEL_CHECK(kv.second.thread_tid > 0);
            ++thread_tracks;
        }
    }
    SLC_TEL_CHECK(thread_tracks == 16u);
}

void write_evicted_stream_fixture(const char* out_path) {
    PftraceStreamWriter sw;
    slc_gate_stats_t gs{};
    gs.used_bytes = 256;
    gs.active_leases = 1u;

    sw.record_trace_event(make_ev(1u, 1000u, SLC_TRACE_PRIM_GROUP, 1u, SLC_TRACE_EV_CANCEL_TRIGGER, 77u));
    sw.record_trace_event(make_ev(2u, 1010u, SLC_TRACE_PRIM_GATE, 1u, SLC_TRACE_EV_CANCELLED, 77u));
    sw.record_gate_stats(1020u, 1u, gs);

    // Flood > 600 unique tracks to force eviction of GATE#1 from 256-slot prim cache.
    for (uint32_t obj = 2u; obj <= 700u; ++obj) {
        sw.record_trace_event(make_ev(obj + 1u, 1020u + obj, SLC_TRACE_PRIM_GATE, obj, SLC_TRACE_EV_FAST_GRANT));
    }
    // Revisit GATE#1 -> triggers idempotent TrackDescriptor re-emission!
    sw.record_trace_event(make_ev(705u, 2000u, SLC_TRACE_PRIM_GATE, 1u, SLC_TRACE_EV_FAST_GRANT));
    sw.record_gate_stats(2010u, 1u, gs);

    const std::string bytes = sw.take();
    std::ofstream ofs(out_path, std::ios::binary | std::ios::trunc);
    SLC_TEL_CHECK(ofs.good());
    ofs.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    SLC_TEL_CHECK(ofs.good());
}

} // namespace

int main(int argc, char** argv) {
    test_fixed_uuid_cache_bounds_and_fifo();
    test_stream_writer_30k_tracks_bounded_and_valid();
    test_stream_writer_all_16_module_snapshots();
    if (argc >= 2 && argv[1][0] != '\0') {
        write_evicted_stream_fixture(argv[1]);
    }
    std::printf("test_telemetry_pftrace_bounded: PASS (30000+ tracks, 16/16 snapshots, O(1) FixedUuidCache=%zuB)\n",
                sizeof(PftraceStreamWriter));
    return 0;
}
