#include <sluice/sluice_c.h>

#include <atomic>
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

#if defined(__linux__)
#include <unistd.h>
#endif

static int failing_sink(uint32_t, void*, void*) {
    return SLC_ERR_INTERNAL;
}

static void noop_destroy(void*) {}

static int run_readelf_check(const char* so_path) {
    const char* probes[] = {
        "gate_overloaded",
        "gate_budget_changed",
        "lane_overloaded",
        "lane_limit_changed",
        "cancel_trigger",
        "deadline_exceeded",
        "committer_sink_error",
        "trace_ring_drop",
        "timer_armed",
        "timer_fired",
        "timer_cancelled",
    };

    std::string escaped_path;
    escaped_path.reserve(std::strlen(so_path) + 2);
    escaped_path.push_back('\'');
    for (const char* ch = so_path; *ch != '\0'; ++ch) {
        if (*ch == '\'') {
            escaped_path += "'\\''";
        } else {
            escaped_path.push_back(*ch);
        }
    }
    escaped_path.push_back('\'');

    std::string cmd = "readelf -n ";
    cmd += escaped_path;
    cmd += " 2>/dev/null";
    FILE* pipe = ::popen(cmd.c_str(), "r");
    if (pipe == nullptr) {
        std::fprintf(stderr, "FAIL: popen(readelf -n) failed\n");
        return 1;
    }
    std::string output;
    char buf[512];
    while (std::fgets(buf, sizeof(buf), pipe) != nullptr) {
        output += buf;
    }
    const int rc = ::pclose(pipe);
    if (rc != 0) {
        std::fprintf(stderr, "FAIL: readelf -n exited %d on %s\n", rc, so_path);
        return 1;
    }
    if (output.find("stapsdt") == std::string::npos ||
        output.find("Provider: sluice") == std::string::npos) {
        std::fprintf(stderr, "FAIL: missing .note.stapsdt or Provider: sluice in %s\n", so_path);
        return 1;
    }
    for (const char* p : probes) {
        std::string needle = "Name: ";
        needle += p;
        if (output.find(needle) == std::string::npos) {
            std::fprintf(stderr, "FAIL: missing USDT probe '%s' in %s\n", p, so_path);
            return 1;
        }
    }
    return 0;
}

#define USDT_REQ(cond)                                                          \
    do {                                                                        \
        if (!(cond)) {                                                          \
            std::fprintf(stderr, "FAIL at line %d: %s\n", __LINE__, #cond);     \
            return 1;                                                           \
        }                                                                       \
    } while (0)

int main(int argc, char** argv) {
    const char* so_path = (argc > 1) ? argv[1] : nullptr;
    if (so_path == nullptr || so_path[0] == '\0') {
        std::fprintf(stderr, "Usage: %s <path/to/libsluice.so>\n", argv[0]);
        return 2;
    }
    if (run_readelf_check(so_path) != 0) {
        return 1;
    }

    // Exercise all 10 control-plane / anomaly probe paths at runtime.
    slc_engine_options_t eopts{};
    eopts.struct_size = sizeof(eopts);
    eopts.abi_version = SLC_ABI_VERSION_1_6;
    eopts.compute_threads = 1;
    eopts.trace_ring_capacity = 64;
    eopts.trace_init_mask = SLC_TRACE_MASK_ALL;

    slc_engine_t eng = nullptr;
    USDT_REQ(slc_engine_create(&eopts, &eng) == SLC_OK);

    // 1. gate_overloaded & gate_budget_changed & deadline_exceeded (gate)
    slc_gate_options_t gopts{};
    gopts.struct_size = sizeof(gopts);
    gopts.abi_version = SLC_ABI_VERSION_1_4;
    gopts.total_bytes = 64;
    gopts.fast_reserve_bytes = 16;
    gopts.max_waiters_total = 1;
    gopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;

    slc_gate_t gate = nullptr;
    USDT_REQ(slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);
    slc_lease_token_t tok = 0;
    USDT_REQ(slc_gate_try_acquire(gate, nullptr, 0, SLC_LANE_FAST, 64, &tok) == SLC_OK);

    slc_op_storage_t op_dl_store{};
    slc_op_t op_dl = nullptr;
    slc_op_attrs_t attrs{};
    attrs.struct_size = sizeof(attrs);
    attrs.abi_version = SLC_ABI_VERSION_1_4;
    attrs.queue_deadline_ms = 5;
    std::atomic<int> dl_done{0};
    auto dl_cb = [](void* ctx, slc_err_t, slc_lease_token_t) {
        static_cast<std::atomic<int>*>(ctx)->store(1, std::memory_order_release);
    };
    slc_lease_token_t dummy_lease = 0;
    USDT_REQ(slc_gate_acquire_async_ex(gate, nullptr, 0, SLC_LANE_FAST, 32, &attrs,
                                       &op_dl_store, dl_cb, &dl_done,
                                       &dummy_lease, &op_dl) == SLC_PENDING);

    // Second waiter overflows max_waiters_total=1 -> gate_overloaded
    slc_op_storage_t op_ov_store{};
    slc_op_t op_ov = nullptr;
    USDT_REQ(slc_gate_acquire_async_ex(gate, nullptr, 0, SLC_LANE_FAST, 32, nullptr,
                                       &op_ov_store, dl_cb, &dl_done,
                                       &dummy_lease, &op_ov) == SLC_ERR_OVERLOADED);

    while (dl_done.load(std::memory_order_acquire) == 0) {
        ::usleep(1000);
    }
    USDT_REQ(slc_gate_set_budget(gate, 128, 32) == SLC_OK);
    USDT_REQ(slc_gate_release(gate, tok) == SLC_OK);
    USDT_REQ(slc_gate_destroy(gate) == SLC_OK);

    // 2. lane_overloaded & lane_limit_changed
    slc_cq_options_t lcq_opts{};
    USDT_REQ(slc_cq_options_init(&lcq_opts, sizeof(lcq_opts)) == SLC_OK);
    slc_cq_t lane_cq = nullptr;
    USDT_REQ(slc_cq_create(&lcq_opts, &lane_cq) == SLC_OK);

    slc_lane_options_t lopts{};
    USDT_REQ(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
    lopts.capacity_k = 4;
    lopts.fast_reserve_k = 1;
    lopts.max_waiters_total = 1;
    lopts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
    slc_lane_t lane = nullptr;
    USDT_REQ(slc_lane_create_ex(eng, &lopts, &lane) == SLC_OK);
    USDT_REQ(slc_lane_set_limit(lane, 1, 0) == SLC_OK);

    slc_lane_permit_t p0{};
    USDT_REQ(slc_lane_try_acquire_permit(lane, nullptr, 0, SLC_LANE_FAST, &p0) == SLC_OK);
    slc_op_attrs_t lattrs{};
    USDT_REQ(slc_op_attrs_init(&lattrs, sizeof(lattrs)) == SLC_OK);
    lattrs.cq_or_null = lane_cq;
    slc_op_storage_t lop1_st{}, lop2_st{};
    slc_op_t lop1 = nullptr, lop2 = nullptr;
    slc_lane_permit_t p_dummy{};
    USDT_REQ(slc_lane_acquire_permit_async(lane, nullptr, 1, SLC_LANE_FAST, &lattrs,
                                           &lop1_st, nullptr, &p_dummy, &lop1) == SLC_PENDING);
    // Second waiter overflows max_waiters_total=1 -> lane_overloaded
    USDT_REQ(slc_lane_acquire_permit_async(lane, nullptr, 2, SLC_LANE_FAST, &lattrs,
                                           &lop2_st, nullptr, &p_dummy, &lop2) == SLC_ERR_OVERLOADED);
    USDT_REQ(slc_op_cancel(lop1));
    slc_cq_event_t lev{};
    uint32_t lflags = 0;
    while (slc_cq_drain(lane_cq, &lev, 1, &lflags) == 0) {
        ::usleep(1000);
    }
    USDT_REQ(slc_lane_release_permit(lane, p0.token) == SLC_OK);
    USDT_REQ(slc_lane_set_limit(lane, 2, 1) == SLC_OK);
    USDT_REQ(slc_lane_destroy(lane) == SLC_OK);
    USDT_REQ(slc_cq_close(lane_cq) == SLC_OK);
    USDT_REQ(slc_cq_destroy(lane_cq) == SLC_OK);

    // 3. cancel_trigger
    slc_group_t grp = nullptr;
    USDT_REQ(slc_group_create(eng, SLC_LANE_FAST, 0, &grp) == SLC_OK);
    USDT_REQ(slc_group_request_cancel(grp, 0, SLC_ERR_CANCELLED) == SLC_OK);
    USDT_REQ(slc_group_destroy(grp) == SLC_OK);

    // 4. committer_sink_error
    slc_committer_t comm = nullptr;
    USDT_REQ(slc_committer_create(eng, 1, 1, failing_sink, noop_destroy, nullptr, &comm) == SLC_OK);
    USDT_REQ(slc_committer_submit(comm, 0, nullptr) == SLC_OK);
    uint32_t err_ord = 0;
    slc_err_t comm_err = SLC_OK;
    USDT_REQ(slc_committer_wait_all(comm, &err_ord, &comm_err) == SLC_ERR_INTERNAL ||
             comm_err == SLC_ERR_INTERNAL);
    USDT_REQ(slc_committer_destroy(comm) == SLC_OK);

    // 5. trace_ring_drop (overflow 64-slot ring using repeated cancel triggers)
    slc_group_t grp2 = nullptr;
    USDT_REQ(slc_group_create(eng, SLC_LANE_FAST, 0, &grp2) == SLC_OK);
    for (int i = 0; i < 128; ++i) {
        (void)slc_group_request_cancel(grp2, 0, SLC_ERR_CANCELLED);
    }
    USDT_REQ(slc_group_destroy(grp2) == SLC_OK);

    // 6. timer_armed, timer_fired, timer_cancelled (TimerCore & slc_timer_arm_op)
    std::atomic<int> timer_fired_flag{0};
    auto timer_cb = [](void* ctx, slc_err_t, uint64_t) {
        static_cast<std::atomic<int>*>(ctx)->fetch_add(1, std::memory_order_release);
    };
    slc_timer_options_t topts{};
    USDT_REQ(slc_timer_options_init(&topts, sizeof(topts)) == SLC_OK);
    topts.cb_or_null = timer_cb;
    slc_timer_t t = nullptr;
    USDT_REQ(slc_timer_create(eng, &topts, &t) == SLC_OK);
    USDT_REQ(slc_timer_arm_after_ms(t, 0u, &timer_fired_flag, 1u) == SLC_OK);
    while (timer_fired_flag.load(std::memory_order_acquire) < 1) {
        ::usleep(1000);
    }
    bool was_armed = false;
    USDT_REQ(slc_timer_arm_after_ms(t, 60000u, &timer_fired_flag, 2u) == SLC_OK);
    USDT_REQ(slc_timer_cancel(t, &was_armed) == SLC_OK && was_armed);
    while (slc_timer_destroy(t) == SLC_ERR_BUSY) {
        ::usleep(1000);
    }

    slc_op_storage_t top_st{};
    slc_op_t top = nullptr;
    USDT_REQ(slc_timer_arm_op(eng, 0u, SLC_TIMER_ARM_RELATIVE_MS, nullptr,
                              &top_st, timer_cb, &timer_fired_flag, &top) == SLC_PENDING);
    while (timer_fired_flag.load(std::memory_order_acquire) < 2) {
        ::usleep(1000);
    }
    slc_op_storage_t top_cancel_st{};
    slc_op_t top_cancel = nullptr;
    USDT_REQ(slc_timer_arm_op(eng, 60000u, SLC_TIMER_ARM_RELATIVE_MS, nullptr,
                              &top_cancel_st, timer_cb, &timer_fired_flag, &top_cancel) == SLC_PENDING);
    USDT_REQ(slc_op_cancel(top_cancel));

    USDT_REQ(slc_engine_destroy(eng, 5000) == SLC_OK);
    std::printf("PASS: all 11 USDT probes verified in %s and exercised at runtime\n", so_path);
    return 0;
}
