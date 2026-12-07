/*
 * Reference Example: C99 External Host Event-Loop Integration with ByteGate Backpressure,
 * Intrusive Task Nodes, and Single-Consumer CompletionQueue (SLUICE_1.4).
 * Zero sockets, zero third-party dependencies, strict ISO C99.
 */
#if !defined(_WIN32) && !defined(_POSIX_C_SOURCE)
#define _POSIX_C_SOURCE 200809L
#endif

#include <sluice/sluice_c.h>

#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#if defined(_WIN32)
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  include <windows.h>
#else
#  include <errno.h>
#  include <pthread.h>
#  include <time.h>
#endif

#define EX_CHECK(cond)                                                          \
    do {                                                                        \
        if (!(cond)) {                                                          \
            fprintf(stderr, "EXAMPLE CHECK FAILED at %s:%d: %s\n",              \
                    __FILE__, __LINE__, #cond);                                 \
            abort();                                                            \
        }                                                                       \
    } while (0)

/* Simulated external event-loop waker (cross-platform bounded wait, zero sockets).
 * Production event loops should use eventfd / self-pipe / IOCP for lock-free wakeups
 * rather than increasing timeout_ms or switching to an unbounded blocking cond_wait. */
typedef struct host_waker_s {
#if defined(_WIN32)
    SRWLOCK            mu;
    CONDITION_VARIABLE cv;
    volatile LONG      pending;
    volatile LONG      wake_count;
#else
    pthread_mutex_t    mu;
    pthread_cond_t     cv;
    int                pending;
    int                wake_count;
#endif
} host_waker_t;

static void host_waker_init(host_waker_t* w) {
    memset(w, 0, sizeof(*w));
#if defined(_WIN32)
    InitializeSRWLock(&w->mu);
    InitializeConditionVariable(&w->cv);
#else
    EX_CHECK(pthread_mutex_init(&w->mu, NULL) == 0);
    EX_CHECK(pthread_cond_init(&w->cv, NULL) == 0);
#endif
}

static void host_waker_destroy(host_waker_t* w) {
#if !defined(_WIN32)
    (void)pthread_cond_destroy(&w->cv);
    (void)pthread_mutex_destroy(&w->mu);
#else
    (void)w;
#endif
}

static void host_wake_fn(void* wake_ctx) {
    host_waker_t* w = (host_waker_t*)wake_ctx;
    /* Contract (sluice_c.h): wake_fn MUST NOT block on any lock held by the consumer.
     * Publish pending=1 BEFORE trylock. If trylock contends with the consumer entering
     * timedwait, notifications may coalesce or be delayed up to timeout_ms (bounded
     * polling progress; callers always re-drain CQ upon return). Production hosts should
     * use persistent non-blocking OS primitives (eventfd / self-pipe / IOCP). */
#if defined(_WIN32)
    InterlockedExchange(&w->pending, 1);
    InterlockedIncrement(&w->wake_count);
    if (TryAcquireSRWLockExclusive(&w->mu)) {
        WakeConditionVariable(&w->cv);
        ReleaseSRWLockExclusive(&w->mu);
    }
#else
    __atomic_store_n(&w->pending, 1, __ATOMIC_RELEASE);
    __atomic_fetch_add(&w->wake_count, 1, __ATOMIC_RELAXED);
    if (pthread_mutex_trylock(&w->mu) == 0) {
        (void)pthread_cond_signal(&w->cv);
        (void)pthread_mutex_unlock(&w->mu);
    }
#endif
}

static void host_waker_wait_bounded_ms(host_waker_t* w, uint32_t timeout_ms) {
#if defined(_WIN32)
    AcquireSRWLockExclusive(&w->mu);
    if (InterlockedExchange(&w->pending, 0) == 0) {
        (void)SleepConditionVariableSRW(&w->cv, &w->mu, (DWORD)timeout_ms, 0);
        /* Leave any freshly published pending flag intact for the caller's re-drain/next cycle. */
    }
    ReleaseSRWLockExclusive(&w->mu);
#else
    struct timespec ts;
    (void)clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += (time_t)(timeout_ms / 1000u);
    ts.tv_nsec += (long)((timeout_ms % 1000u) * 1000000u);
    if (ts.tv_nsec >= 1000000000L) {
        ts.tv_sec += 1;
        ts.tv_nsec -= 1000000000L;
    }
    (void)pthread_mutex_lock(&w->mu);
    if (__atomic_exchange_n(&w->pending, 0, __ATOMIC_ACQ_REL) == 0) {
        (void)pthread_cond_timedwait(&w->cv, &w->mu, &ts);
        /* Leave any freshly published pending flag intact for the caller's re-drain/next cycle. */
    }
    (void)pthread_mutex_unlock(&w->mu);
#endif
}

enum {
    HOST_SUBTYPE_WORK_DONE = 1u
};

typedef struct host_user_hdr_s {
    uint32_t subtype;
    uint32_t gen;
} host_user_hdr_t;

static uint64_t pack_conn_tag(uint32_t conn_id, uint32_t gen) {
    return (((uint64_t)gen) << 32) | (uint64_t)conn_id;
}

/* Cross-platform worker hold barrier used by M06 regression to block an in-flight worker */
typedef struct host_worker_barrier_s {
#if defined(_WIN32)
    SRWLOCK            mu;
    CONDITION_VARIABLE cv;
#else
    pthread_mutex_t    mu;
    pthread_cond_t     cv;
#endif
    int                worker_entered;
    int                release_worker;
} host_worker_barrier_t;

static void host_worker_barrier_init(host_worker_barrier_t* b) {
    memset(b, 0, sizeof(*b));
#if defined(_WIN32)
    InitializeSRWLock(&b->mu);
    InitializeConditionVariable(&b->cv);
#else
    EX_CHECK(pthread_mutex_init(&b->mu, NULL) == 0);
    EX_CHECK(pthread_cond_init(&b->cv, NULL) == 0);
#endif
}

static void host_worker_barrier_destroy(host_worker_barrier_t* b) {
#if !defined(_WIN32)
    (void)pthread_cond_destroy(&b->cv);
    (void)pthread_mutex_destroy(&b->mu);
#else
    (void)b;
#endif
}

static void host_worker_barrier_arrive_and_wait(host_worker_barrier_t* b) {
#if defined(_WIN32)
    AcquireSRWLockExclusive(&b->mu);
    b->worker_entered = 1;
    WakeAllConditionVariable(&b->cv);
    while (!b->release_worker) {
        (void)SleepConditionVariableSRW(&b->cv, &b->mu, INFINITE, 0);
    }
    ReleaseSRWLockExclusive(&b->mu);
#else
    EX_CHECK(pthread_mutex_lock(&b->mu) == 0);
    b->worker_entered = 1;
    (void)pthread_cond_broadcast(&b->cv);
    while (!b->release_worker) {
        (void)pthread_cond_wait(&b->cv, &b->mu);
    }
    EX_CHECK(pthread_mutex_unlock(&b->mu) == 0);
#endif
}

static void host_worker_barrier_wait_entered(host_worker_barrier_t* b) {
#if defined(_WIN32)
    AcquireSRWLockExclusive(&b->mu);
    while (!b->worker_entered) {
        (void)SleepConditionVariableSRW(&b->cv, &b->mu, INFINITE, 0);
    }
    ReleaseSRWLockExclusive(&b->mu);
#else
    EX_CHECK(pthread_mutex_lock(&b->mu) == 0);
    while (!b->worker_entered) {
        (void)pthread_cond_wait(&b->cv, &b->mu);
    }
    EX_CHECK(pthread_mutex_unlock(&b->mu) == 0);
#endif
}

static void host_worker_barrier_release(host_worker_barrier_t* b) {
#if defined(_WIN32)
    AcquireSRWLockExclusive(&b->mu);
    b->release_worker = 1;
    WakeAllConditionVariable(&b->cv);
    ReleaseSRWLockExclusive(&b->mu);
#else
    EX_CHECK(pthread_mutex_lock(&b->mu) == 0);
    b->release_worker = 1;
    (void)pthread_cond_broadcast(&b->cv);
    EX_CHECK(pthread_mutex_unlock(&b->mu) == 0);
#endif
}

typedef struct host_conn_s {
    host_user_hdr_t        hdr; /* MUST be first member for subtype dispatch */
    uint32_t               conn_id;
    uint64_t               inflight_tag; /* Full 64-bit (conn_id, gen) tag snapshotted by-value at submit time */
    int                    inflight_active; /* Guards single in-flight slot against overwrite until retired (R7-M06) */
    host_worker_barrier_t* worker_barrier;  /* Optional barrier for regression testing; NULL in normal paths */
    slc_cq_t               cq;
    slc_gate_t             gate;
    slc_op_storage_t       gate_op_storage;
    slc_task_node_t        task_node;
    slc_cq_node_t          cq_done_node;
    slc_lease_token_t      active_lease;
    slc_lease_token_t      task_lease;
    int                    work_runs;
    int                    completed;
    slc_err_t              final_rc;
    slc_err_t              expected_rc;
} host_conn_t;

static uint64_t conn_current_tag(const host_conn_t* c) {
    return pack_conn_tag(c->conn_id, c->hdr.gen);
}

static int conn_tag_matches(uint64_t ev_tag, const host_conn_t* c) {
    return ev_tag == conn_current_tag(c);
}

static void finish_conn(host_conn_t* c, slc_err_t rc, int* done_count) {
    if (!c->completed) {
        c->completed = 1;
        c->final_rc = rc;
        *done_count += 1;
    }
}

static void conn_worker_fn(uint32_t slot_id, void* slot_ws, void* task_ctx) {
    host_conn_t* c = (host_conn_t*)task_ctx;
    (void)slot_id;
    (void)slot_ws;
    if (c->worker_barrier != NULL) {
        host_worker_barrier_arrive_and_wait(c->worker_barrier);
    }
    c->work_runs += 1;
    /* Shrink lease after producing compact result, then release */
    if (c->task_lease != 0u) {
        EX_CHECK(slc_gate_shrink_lease(c->gate, c->task_lease, 128) == SLC_OK);
        EX_CHECK(slc_gate_release(c->gate, c->task_lease) == SLC_OK);
        c->task_lease = 0u;
    }
    /* Notify single-consumer host loop using the by-value 64-bit tag snapshotted at submit time */
    EX_CHECK(slc_cq_post(
        c->cq, &c->cq_done_node, &c->hdr, c->inflight_tag, SLC_OK) == SLC_OK);
}

static slc_err_t submit_conn_work(slc_engine_t eng, host_conn_t* c) {
    /* R7-M06: Single-inflight slot guard — release ONLY the newly granted active_lease
     * BEFORE returning SLC_ERR_BUSY; NEVER touch the in-flight task_lease or inflight_tag. */
    if (c->inflight_active) {
        if (c->active_lease != 0u) {
            EX_CHECK(slc_gate_release(c->gate, c->active_lease) == SLC_OK);
            c->active_lease = 0u;
        }
        return SLC_ERR_BUSY;
    }
    c->inflight_active = 1;
    /* Hand off active_lease -> task_lease and snapshot full 64-bit (conn_id, gen) tag before post_node */
    c->task_lease = c->active_lease;
    c->active_lease = 0u;
    c->inflight_tag = conn_current_tag(c);
    slc_err_t rc = slc_engine_post_node(
        eng, &c->task_node, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
        conn_worker_fn, c, NULL);
    if (rc < 0) {
        c->inflight_active = 0;
        /* Negative return transfers NO ownership: restore lease and release cleanly */
        c->active_lease = c->task_lease;
        c->task_lease = 0u;
        if (c->active_lease != 0u) {
            (void)slc_gate_release(c->gate, c->active_lease);
            c->active_lease = 0u;
        }
    }
    return rc;
}

/* Single shared CQ event dispatcher used by main loop & M06/M05 regressions */
static void dispatch_cq_event(
    slc_engine_t eng,
    slc_gate_t gate,
    const slc_cq_event_t* ev,
    int* done_count,
    int* stale_gate_released,
    int* stale_user_ignored) {
    if (ev->kind == SLC_CQ_EVENT_GATE) {
        host_conn_t* c = (host_conn_t*)ev->user_ctx;
        if (!conn_tag_matches(ev->user_tag, c)) {
            /* Stale Gate completion (wrong conn_id or wrong gen): MUST still release any granted lease */
            if (ev->op_ec == SLC_OK && ev->lease != 0u) {
                EX_CHECK(slc_gate_release(gate, ev->lease) == SLC_OK);
                if (stale_gate_released != NULL) {
                    *stale_gate_released += 1;
                }
            }
            return;
        }
        if (ev->op_ec == SLC_OK && ev->lease != 0u) {
            c->active_lease = ev->lease;
            slc_err_t post_rc = submit_conn_work(eng, c);
            if (post_rc != SLC_OK) {
                finish_conn(c, post_rc, done_count);
            }
        } else {
            finish_conn(c, ev->op_ec, done_count);
        }
    } else if (ev->kind == SLC_CQ_EVENT_USER_NODE) {
        const host_user_hdr_t* hdr = (const host_user_hdr_t*)ev->user_ctx;
        if (hdr != NULL && hdr->subtype == HOST_SUBTYPE_WORK_DONE) {
            host_conn_t* c = (host_conn_t*)ev->user_ctx;
            /* Retire single-inflight slot on the single-consumer loop */
            c->inflight_active = 0;
            if (conn_tag_matches(ev->user_tag, c)) {
                finish_conn(c, ev->op_ec, done_count);
            } else if (stale_user_ignored != NULL) {
                *stale_user_ignored += 1;
            }
        }
    }
}

static uint64_t host_monotonic_ms(void) {
#if defined(_WIN32)
    return (uint64_t)GetTickCount64();
#else
    struct timespec ts;
    EX_CHECK(clock_gettime(CLOCK_MONOTONIC, &ts) == 0);
    return (uint64_t)ts.tv_sec * 1000u + (uint64_t)(ts.tv_nsec / 1000000L);
#endif
}

static void run_main_event_loop(
    slc_engine_t eng,
    slc_gate_t gate,
    slc_cq_t cq,
    host_waker_t* waker,
    int* done_count,
    int target_done,
    int* stale_gate_released,
    int* stale_user_ignored) {
    /* P2-R2-M07: bound total runtime with a monotonic deadline so missing terminal events fail safely. */
    const uint64_t deadline_ms = host_monotonic_ms() + 15000u;
    while (*done_count < target_done) {
        slc_cq_event_t evs[8];
        uint32_t flags = 0u;
        for (;;) {
            size_t n = slc_cq_drain(cq, evs, 8u, &flags);
            for (size_t i = 0u; i < n; ++i) {
                dispatch_cq_event(eng, gate, &evs[i], done_count, stale_gate_released, stale_user_ignored);
            }
            if ((flags & SLC_CQ_FLAG_MORE) == 0u) {
                break;
            }
            if (host_monotonic_ms() >= deadline_ms) {
                fprintf(stderr, "EXAMPLE TIMEOUT in run_main_event_loop (inner drain): done=%d target=%d\n",
                        *done_count, target_done);
                abort();
            }
        }
        if (*done_count < target_done) {
            if (host_monotonic_ms() >= deadline_ms) {
                fprintf(stderr, "EXAMPLE TIMEOUT in run_main_event_loop: done=%d target=%d\n",
                        *done_count, target_done);
                abort();
            }
            host_waker_wait_bounded_ms(waker, 10u);
        }
    }
}

int main(void) {
    host_waker_t waker;
    host_waker_init(&waker);

    slc_engine_options_t eopts;
    EX_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    slc_engine_t eng = NULL;
    EX_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    /* 64-byte SLUICE_1.4 Gate options with explicit prealloc_lease_slots */
    slc_gate_options_t gopts;
    EX_CHECK(slc_gate_options_init(&gopts, sizeof(gopts)) == SLC_OK);
    EX_CHECK(gopts.abi_version == SLC_ABI_VERSION_1_4);
    gopts.total_bytes = 512;
    gopts.fast_reserve_bytes = 256;
    gopts.prealloc_lease_slots = 16u;
    slc_gate_t gate = NULL;
    EX_CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);

    slc_cq_options_t cq_opts;
    EX_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    cq_opts.wake_fn = host_wake_fn;
    cq_opts.wake_ctx = &waker;
    slc_cq_t cq = NULL;
    EX_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);

    /* Initialize 3 connections:
     *   conns[0]: fast try_acquire -> expected_rc = SLC_OK (work_runs == 1)
     *   conns[1]: Strategy A backpressure -> expected_rc = SLC_OK (work_runs == 1)
     *   conns[2]: real post_node rejection after engine close -> expected_rc = SLC_ERR_ENGINE_CLOSING (work_runs == 0)
     */
    host_conn_t conns[3];
    memset(conns, 0, sizeof(conns));
    for (uint32_t i = 0u; i < 3u; ++i) {
        conns[i].hdr.subtype = HOST_SUBTYPE_WORK_DONE;
        conns[i].hdr.gen = i + 1u;
        conns[i].conn_id = i;
        conns[i].cq = cq;
        conns[i].gate = gate;
        conns[i].expected_rc = (i < 2u) ? SLC_OK : SLC_ERR_ENGINE_CLOSING;
        EX_CHECK(slc_task_node_init(&conns[i].task_node, sizeof(conns[i].task_node)) == SLC_OK);
        EX_CHECK(slc_cq_node_init(&conns[i].cq_done_node, sizeof(conns[i].cq_done_node)) == SLC_OK);
    }

    /* Strategy A: try_acquire fast probe -> fallback to CQ-bound acquire_async_ex */
    EX_CHECK(slc_gate_try_acquire(gate, NULL, 0u, SLC_LANE_FAST, 512, &conns[0].active_lease) == SLC_OK);

    /* Strategy B contrast: hard zero-wait reject returns SLC_ERR_BUSY immediately */
    slc_lease_token_t reject_tok = 0u;
    EX_CHECK(slc_gate_try_acquire(gate, NULL, 1u, SLC_LANE_FAST, 512, &reject_tok) == SLC_ERR_BUSY);
    EX_CHECK(reject_tok == 0u);

    /* Strategy A fallback for conn[1]: queue on CQ with full 64-bit (conn_id, gen) tag */
    slc_op_attrs_t attrs;
    EX_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    attrs.cq_or_null = cq;
    attrs.user_tag = conn_current_tag(&conns[1]);
    slc_lease_token_t fast_tok = 0u;
    slc_op_t pending_op = NULL;
    EX_CHECK(slc_gate_acquire_async_ex(
        gate, NULL, 1u, SLC_LANE_FAST, 512, &attrs, &conns[1].gate_op_storage,
        NULL, &conns[1], &fast_tok, &pending_op) == SLC_PENDING);
    EX_CHECK(pending_op != NULL);

    /* Single-consumer event loop: drain until MORE==0, bounded timed wait otherwise */
    int done_count = 0;

    /* Submit conn[0] using intrusive TaskNode (releases 512B lease, waking conn[1]) */
    {
        slc_err_t rc0 = submit_conn_work(eng, &conns[0]);
        if (rc0 != SLC_OK) {
            finish_conn(&conns[0], rc0, &done_count);
        }
    }
    run_main_event_loop(eng, gate, cq, &waker, &done_count, 2, NULL, NULL);

    /* R7-M06 regression:
     * 1) Stale Gate completion with SAME gen (10) / DIFFERENT conn_id (99 -> 101) releases lease via dispatcher;
     * 2) Real in-flight worker blocked by barrier: reassign conn_id (99 -> 101, same gen=10) and attempt
     *    a second submit_conn_work -> MUST return SLC_ERR_BUSY with ZERO mutation of inflight_tag/task_lease;
     *    then release worker -> real USER_NODE posted to CQ with old_tag -> dispatcher ignores stale tag
     *    and gate lease balance returns to 0 with 0 leaks. */
    {
        host_conn_t slot_conn;
        memset(&slot_conn, 0, sizeof(slot_conn));
        slot_conn.hdr.subtype = HOST_SUBTYPE_WORK_DONE;
        slot_conn.hdr.gen = 10u;
        slot_conn.conn_id = 99u;
        slot_conn.cq = cq;
        slot_conn.gate = gate;
        EX_CHECK(slc_task_node_init(&slot_conn.task_node, sizeof(slot_conn.task_node)) == SLC_OK);
        EX_CHECK(slc_cq_node_init(&slot_conn.cq_done_node, sizeof(slot_conn.cq_done_node)) == SLC_OK);

        const uint64_t old_tag = conn_current_tag(&slot_conn); /* (conn_id=99, gen=10) */

        /* Part 1: stale Gate completion with same gen / different conn_id */
        slc_lease_token_t hold_tok = 0u;
        EX_CHECK(slc_gate_try_acquire(gate, NULL, 0u, SLC_LANE_FAST, 512, &hold_tok) == SLC_OK);

        slc_op_attrs_t sattrs;
        EX_CHECK(slc_op_attrs_init(&sattrs, sizeof(sattrs)) == SLC_OK);
        sattrs.cq_or_null = cq;
        sattrs.user_tag = old_tag;
        slc_lease_token_t st_dummy = 0u;
        slc_op_t st_op = NULL;
        EX_CHECK(slc_gate_acquire_async_ex(
            gate, NULL, 1u, SLC_LANE_FAST, 512, &sattrs, &slot_conn.gate_op_storage,
            NULL, &slot_conn, &st_dummy, &st_op) == SLC_PENDING);

        slot_conn.conn_id = 101u;
        EX_CHECK(slot_conn.hdr.gen == 10u);
        EX_CHECK(slc_gate_release(gate, hold_tok) == SLC_OK);

        int stale_done = 0;
        int stale_gate_released = 0;
        int stale_user_ignored = 0;
        {
            slc_cq_event_t sevs[4];
            uint32_t sflags = 0u;
            size_t sn = slc_cq_drain(cq, sevs, 4u, &sflags);
            EX_CHECK(sn == 1u && sevs[0].kind == SLC_CQ_EVENT_GATE);
            dispatch_cq_event(eng, gate, &sevs[0], &stale_done, &stale_gate_released, &stale_user_ignored);
            EX_CHECK(stale_gate_released == 1 && stale_done == 0);
        }

        /* Part 2: real blocked in-flight worker + second real Gate grant (256B, conn_id=101, same gen=10)
         * routed through dispatch_cq_event -> submit_conn_work returns SLC_ERR_BUSY and releases ONLY the
         * new 256B active_lease while preserving the old task_lease & inflight_tag untouched. */
        host_worker_barrier_t bar;
        host_worker_barrier_init(&bar);
        slot_conn.conn_id = 99u;
        slot_conn.worker_barrier = &bar;
        EX_CHECK(slc_gate_try_acquire(gate, NULL, 2u, SLC_LANE_FAST, 256, &slot_conn.active_lease) == SLC_OK);
        EX_CHECK(submit_conn_work(eng, &slot_conn) == SLC_OK);

        /* Wait until the old worker has genuinely started and is blocked in-flight */
        host_worker_barrier_wait_entered(&bar);
        const slc_lease_token_t saved_task_lease = slot_conn.task_lease;
        EX_CHECK(slot_conn.inflight_active == 1);
        EX_CHECK(slot_conn.inflight_tag == old_tag);
        EX_CHECK(saved_task_lease != 0u);
        EX_CHECK(slot_conn.active_lease == 0u);

        /* Occupy remaining 256B, reassign slot to conn_id=101 (same gen=10), queue real async Gate grant,
         * then release hold_tok2 so CQ delivers a real GATE/OK carrying a second live 256B lease. */
        slc_lease_token_t hold_tok2 = 0u;
        EX_CHECK(slc_gate_try_acquire(gate, NULL, 3u, SLC_LANE_FAST, 256, &hold_tok2) == SLC_OK);
        slot_conn.conn_id = 101u;
        EX_CHECK(slot_conn.hdr.gen == 10u);
        const uint64_t new_tag = conn_current_tag(&slot_conn); /* (conn_id=101, gen=10) */

        slc_op_attrs_t sattrs2;
        EX_CHECK(slc_op_attrs_init(&sattrs2, sizeof(sattrs2)) == SLC_OK);
        sattrs2.cq_or_null = cq;
        sattrs2.user_tag = new_tag;
        slc_lease_token_t st_dummy2 = 0u;
        slc_op_t st_op2 = NULL;
        EX_CHECK(slc_gate_acquire_async_ex(
            gate, NULL, 4u, SLC_LANE_FAST, 256, &sattrs2, &slot_conn.gate_op_storage,
            NULL, &slot_conn, &st_dummy2, &st_op2) == SLC_PENDING);
        EX_CHECK(slc_gate_release(gate, hold_tok2) == SLC_OK);

        /* Both 256B leases (old in-flight worker + new CQ GATE/OK) are now live in gate */
        {
            slc_gate_stats_t gstats_mid;
            memset(&gstats_mid, 0, sizeof(gstats_mid));
            gstats_mid.struct_size = sizeof(gstats_mid);
            gstats_mid.abi_version = SLC_GATE_STATS_ABI_VERSION;
            EX_CHECK(slc_gate_get_stats(gate, &gstats_mid) == SLC_OK);
            EX_CHECK(gstats_mid.used_bytes == 512 && gstats_mid.active_leases == 2u);
        }

        /* Drain the real GATE/OK event and route it through dispatch_cq_event */
        {
            slc_cq_event_t sevs[4];
            uint32_t sflags = 0u;
            size_t sn = slc_cq_drain(cq, sevs, 4u, &sflags);
            EX_CHECK(sn == 1u && sevs[0].kind == SLC_CQ_EVENT_GATE && sevs[0].op_ec == SLC_OK);
            EX_CHECK(sevs[0].user_tag == new_tag && sevs[0].lease != 0u && sevs[0].lease != saved_task_lease);
            dispatch_cq_event(eng, gate, &sevs[0], &stale_done, &stale_gate_released, &stale_user_ignored);
        }

        /* BUSY rejection MUST immediately release ONLY the new 256B lease and preserve old slot untouched */
        EX_CHECK(slot_conn.completed == 1 && slot_conn.final_rc == SLC_ERR_BUSY && stale_done == 1);
        EX_CHECK(slot_conn.active_lease == 0u);
        EX_CHECK(slot_conn.inflight_active == 1);
        EX_CHECK(slot_conn.inflight_tag == old_tag);
        EX_CHECK(slot_conn.task_lease == saved_task_lease);
        {
            slc_gate_stats_t gstats_after_busy;
            memset(&gstats_after_busy, 0, sizeof(gstats_after_busy));
            gstats_after_busy.struct_size = sizeof(gstats_after_busy);
            gstats_after_busy.abi_version = SLC_GATE_STATS_ABI_VERSION;
            EX_CHECK(slc_gate_get_stats(gate, &gstats_after_busy) == SLC_OK);
            EX_CHECK(gstats_after_busy.used_bytes == 256 && gstats_after_busy.active_leases == 1u);
        }

        /* Release old worker so it shrinks/releases task_lease and posts real USER_NODE with old_tag to CQ */
        host_worker_barrier_release(&bar);
        while (stale_user_ignored == 0) {
            slc_cq_event_t sevs[4];
            uint32_t sflags = 0u;
            size_t sn = slc_cq_drain(cq, sevs, 4u, &sflags);
            for (size_t i = 0u; i < sn; ++i) {
                EX_CHECK(sevs[i].kind == SLC_CQ_EVENT_USER_NODE && sevs[i].user_tag == old_tag);
                dispatch_cq_event(eng, gate, &sevs[i], &stale_done, &stale_gate_released, &stale_user_ignored);
            }
            if (stale_user_ignored == 0) {
                host_waker_wait_bounded_ms(&waker, 5u);
            }
        }
        host_worker_barrier_destroy(&bar);

        EX_CHECK(stale_gate_released == 1 && stale_user_ignored == 1);
        EX_CHECK(slot_conn.completed == 1 && slot_conn.final_rc == SLC_ERR_BUSY && slot_conn.inflight_active == 0);
        EX_CHECK(slot_conn.work_runs == 1 && slot_conn.task_lease == 0u && slot_conn.active_lease == 0u && stale_done == 1);
        slc_gate_stats_t gstats;
        memset(&gstats, 0, sizeof(gstats));
        gstats.struct_size = sizeof(gstats);
        gstats.abi_version = SLC_GATE_STATS_ABI_VERSION;
        EX_CHECK(slc_gate_get_stats(gate, &gstats) == SLC_OK);
        EX_CHECK(gstats.used_bytes == 0 && gstats.active_leases == 0u);
    }

    /* R7-M05 regression: deliver conns[2]'s real granted Gate event (with live lease) into CQ,
     * close the engine BEFORE draining, then enter the SAME run_main_event_loop with done_count==2
     * and target_done==3 so dispatch_cq_event itself encounters SLC_ERR_ENGINE_CLOSING, releases the lease,
     * and advances done_count from 2 to 3. */
    {
        slc_lease_token_t hold_tok = 0u;
        EX_CHECK(slc_gate_try_acquire(gate, NULL, 10u, SLC_LANE_FAST, 512, &hold_tok) == SLC_OK);

        slc_op_attrs_t attrs2;
        EX_CHECK(slc_op_attrs_init(&attrs2, sizeof(attrs2)) == SLC_OK);
        attrs2.cq_or_null = cq;
        attrs2.user_tag = conn_current_tag(&conns[2]);
        slc_lease_token_t fast_tok2 = 0u;
        slc_op_t pending_op2 = NULL;
        EX_CHECK(slc_gate_acquire_async_ex(
            gate, NULL, 2u, SLC_LANE_FAST, 256, &attrs2, &conns[2].gate_op_storage,
            NULL, &conns[2], &fast_tok2, &pending_op2) == SLC_PENDING);
        EX_CHECK(pending_op2 != NULL);

        /* Release hold_tok -> grants conns[2] a real 256B lease and enqueues SLC_CQ_EVENT_GATE to CQ */
        EX_CHECK(slc_gate_release(gate, hold_tok) == SLC_OK);
        /* Close engine BEFORE draining CQ so dispatch_cq_event hits real SLC_ERR_ENGINE_CLOSING */
        EX_CHECK(slc_engine_request_close(eng) == SLC_OK);
    }
    EX_CHECK(done_count == 2 && conns[2].completed == 0);
    run_main_event_loop(eng, gate, cq, &waker, &done_count, 3, NULL, NULL);

    EX_CHECK(done_count == 3);
    for (uint32_t i = 0u; i < 3u; ++i) {
        EX_CHECK(conns[i].completed == 1);
        EX_CHECK(conns[i].final_rc == conns[i].expected_rc);
        EX_CHECK(conns[i].active_lease == 0u && conns[i].task_lease == 0u);
        if (conns[i].expected_rc == SLC_OK) {
            EX_CHECK(conns[i].work_runs == 1);
        } else {
            EX_CHECK(conns[i].work_runs == 0);
        }
    }
    {
        slc_gate_stats_t gstats;
        memset(&gstats, 0, sizeof(gstats));
        gstats.struct_size = sizeof(gstats);
        gstats.abi_version = SLC_GATE_STATS_ABI_VERSION;
        EX_CHECK(slc_gate_get_stats(gate, &gstats) == SLC_OK);
        EX_CHECK(gstats.used_bytes == 0 && gstats.active_leases == 0u);
    }
    EX_CHECK(slc_cq_close(cq) == SLC_OK);
    {
        slc_cq_event_t leftover[8];
        uint32_t flags = 0u;
        for (;;) {
            size_t n = slc_cq_drain(cq, leftover, 8u, &flags);
            for (size_t i = 0u; i < n; ++i) {
                if (leftover[i].kind == SLC_CQ_EVENT_GATE && leftover[i].op_ec == SLC_OK && leftover[i].lease != 0u) {
                    (void)slc_gate_release(gate, leftover[i].lease);
                }
            }
            if (n == 0u && (flags & SLC_CQ_FLAG_MORE) == 0u) {
                break;
            }
        }
    }
    EX_CHECK(slc_cq_destroy(cq) == SLC_OK);
    EX_CHECK(slc_gate_destroy(gate) == SLC_OK);
    EX_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    host_waker_destroy(&waker);

    printf("example_c99_host_backpressure_cq passed (wakes=%d)\n", (int)waker.wake_count);
    return 0;
}
