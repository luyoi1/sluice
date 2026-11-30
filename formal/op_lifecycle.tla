--------------------------- MODULE op_lifecycle ---------------------------
(*
 * Sluice v0.1 Week 2 Formal Specification:
 * Models ByteGate / OpState / GroupCore / EngineCore lock-step interleavings across:
 *   - Classified Fast / Slow dual FIFOs with Fast reserve & symmetric anti-starvation skip limits
 *   - Immediate fast-path grant vs Queued async wait
 *   - Lock-atomic single-op cancellation (slc_op_cancel) concurrent with grant / completion
 *   - Head-of-line cancellation resetting empty-queue skip counters & triggering drain_fifo_locked()
 *   - One-shot generational lease tokens (ReleaseLease + StaleRelease no-op verification)
 *   - Group suffix cancellation watermark (GroupCore::cancel_from) & batch removal before drain
 *   - Engine closing queue broadcast (Phase 1 queue drain)
 *)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
    Ops,            \* Set of operations, e.g. {"F0", "S1", "F2", "F3", "F4"}
    TotalBytes,     \* Total gate budget, e.g. 4
    FastReserve,    \* Reserved headroom for Fast class, e.g. 1
    MaxFastSkips,   \* Anti-starvation cap before prioritizing Slow head, e.g. 2
    MaxSlowSkips,   \* Symmetric anti-starvation cap before prioritizing blocked Fast head, e.g. 2
    NeedBytes,      \* Function [Ops -> 1..TotalBytes]
    OpClass,        \* Function [Ops -> {"Fast", "Slow"}]
    OpOrdinal       \* Function [Ops -> 0..Cardinality(Ops)-1]

VARIABLES
    engine_closing, \* BOOLEAN
    cancel_from,    \* 0..Cardinality(Ops) (Cardinality(Ops) means no group cancel active)
    used_bytes,     \* 0..TotalBytes
    used_slow_bytes,\* 0..TotalBytes (active bytes leased by Slow ops)
    fast_skip,      \* 0..MaxFastSkips
    slow_skip,      \* 0..MaxSlowSkips
    fast_q,         \* Sequence of Ops
    slow_q,         \* Sequence of Ops
    op_phase,       \* [Ops -> {"Init", "Queued", "Completing", "Done", "Rejected"}]
    op_accepted_q,  \* [Ops -> BOOLEAN] TRUE iff op returned SLC_PENDING
    op_result,      \* [Ops -> {"None", "OK", "Cancelled", "Closing"}]
    op_lease,       \* [Ops -> 0..20]
    next_tok,       \* 1..20
    lease_active,   \* [1..20 -> BOOLEAN]
    lease_bytes,    \* [1..20 -> 0..TotalBytes]
    cb_count,       \* [Ops -> 0..2]
    cancel_ret,     \* [Ops -> {"None", "True", "False"}]
    stale_tested    \* [Ops -> BOOLEAN]

vars == <<engine_closing, cancel_from, used_bytes, used_slow_bytes, fast_skip, slow_skip, fast_q, slow_q,
          op_phase, op_accepted_q, op_result, op_lease, next_tok,
          lease_active, lease_bytes, cb_count, cancel_ret, stale_tested>>

NoCancelOrd == Cardinality(Ops)

CanGrantFast(bytes, cur_used) == (cur_used + bytes) <= TotalBytes

CanGrantFastDuringSlowBypass(bytes, cur_used, cur_used_slow) ==
    /\ CanGrantFast(bytes, cur_used)
    /\ ((cur_used - cur_used_slow) + bytes) <= FastReserve

CanGrantSlow(bytes, cur_used, fq, f_skips) ==
    \/ (cur_used + bytes) <= (TotalBytes - FastReserve)
    \/ (cur_used = 0 /\ bytes <= TotalBytes /\ (fq = <<>> \/ f_skips >= MaxFastSkips))

SlowHeadBlockedBySlow(sq, cur_used_slow) ==
    sq # <<>> /\ cur_used_slow > 0 /\ (TotalBytes - cur_used_slow - FastReserve) < NeedBytes[Head(sq)]

SlowThrottled(fq, cur_used, s_skips) ==
    fq # <<>> /\ cur_used > 0 /\ s_skips >= MaxSlowSkips

RemoveSeq(seq, elem) ==
    SelectSeq(seq, LAMBDA x: x # elem)

\* Recursive same-lock drain_fifo_locked() helper
RECURSIVE DrainFifo(_, _, _, _, _, _, _, _, _, _, _, _)
DrainFifo(fq, sq, cur_used, cur_used_slow, f_skips, s_skips, phases, results, leases, tok, l_active, l_bytes) ==
    IF engine_closing THEN
        [fq |-> fq, sq |-> sq, used |-> cur_used, used_slow |-> cur_used_slow,
         f_skips |-> f_skips, s_skips |-> s_skips,
         phases |-> phases, results |-> results, leases |-> leases,
         tok |-> tok, l_active |-> l_active, l_bytes |-> l_bytes]
    ELSE IF sq # <<>> /\ f_skips >= MaxFastSkips /\
            ~SlowHeadBlockedBySlow(sq, cur_used_slow) /\
            (SlowThrottled(fq, cur_used, s_skips) \/ ~CanGrantSlow(NeedBytes[Head(sq)], cur_used, fq, f_skips)) THEN
        [fq |-> fq, sq |-> sq, used |-> cur_used, used_slow |-> cur_used_slow,
         f_skips |-> f_skips, s_skips |-> s_skips,
         phases |-> phases, results |-> results, leases |-> leases,
         tok |-> tok, l_active |-> l_active, l_bytes |-> l_bytes]
    ELSE IF sq # <<>> /\ f_skips >= MaxFastSkips /\ ~SlowThrottled(fq, cur_used, s_skips)
            /\ CanGrantSlow(NeedBytes[Head(sq)], cur_used, fq, f_skips) THEN
        LET sop == Head(sq)
            next_s_skips == IF fq # <<>> THEN s_skips + 1 ELSE 0 IN
        DrainFifo(fq, Tail(sq), cur_used + NeedBytes[sop], cur_used_slow + NeedBytes[sop], 0, next_s_skips,
                  [phases EXCEPT ![sop] = "Completing"],
                  [results EXCEPT ![sop] = "OK"],
                  [leases EXCEPT ![sop] = tok],
                  tok + 1,
                  [l_active EXCEPT ![tok] = TRUE],
                  [l_bytes EXCEPT ![tok] = NeedBytes[sop]])
    ELSE IF fq # <<>> /\
            (IF sq # <<>> /\ f_skips >= MaxFastSkips /\ SlowHeadBlockedBySlow(sq, cur_used_slow)
             THEN CanGrantFastDuringSlowBypass(NeedBytes[Head(fq)], cur_used, cur_used_slow)
             ELSE CanGrantFast(NeedBytes[Head(fq)], cur_used)) THEN
        LET fop == Head(fq)
            next_f_skips == IF sq # <<>> THEN f_skips + 1 ELSE 0 IN
        DrainFifo(Tail(fq), sq, cur_used + NeedBytes[fop], cur_used_slow, next_f_skips, 0,
                  [phases EXCEPT ![fop] = "Completing"],
                  [results EXCEPT ![fop] = "OK"],
                  [leases EXCEPT ![fop] = tok],
                  tok + 1,
                  [l_active EXCEPT ![tok] = TRUE],
                  [l_bytes EXCEPT ![tok] = NeedBytes[fop]])
    ELSE IF sq # <<>> /\ ~SlowThrottled(fq, cur_used, s_skips) /\ CanGrantSlow(NeedBytes[Head(sq)], cur_used, fq, f_skips) THEN
        LET sop == Head(sq)
            next_s_skips == IF fq # <<>> THEN s_skips + 1 ELSE 0 IN
        DrainFifo(fq, Tail(sq), cur_used + NeedBytes[sop], cur_used_slow + NeedBytes[sop], 0, next_s_skips,
                  [phases EXCEPT ![sop] = "Completing"],
                  [results EXCEPT ![sop] = "OK"],
                  [leases EXCEPT ![sop] = tok],
                  tok + 1,
                  [l_active EXCEPT ![tok] = TRUE],
                  [l_bytes EXCEPT ![tok] = NeedBytes[sop]])
    ELSE
        [fq |-> fq, sq |-> sq, used |-> cur_used, used_slow |-> cur_used_slow,
         f_skips |-> f_skips, s_skips |-> s_skips,
         phases |-> phases, results |-> results, leases |-> leases,
         tok |-> tok, l_active |-> l_active, l_bytes |-> l_bytes]

Init ==
    /\ engine_closing = FALSE
    /\ cancel_from = NoCancelOrd
    /\ used_bytes = 0
    /\ used_slow_bytes = 0
    /\ fast_skip = 0
    /\ slow_skip = 0
    /\ fast_q = <<>>
    /\ slow_q = <<>>
    /\ op_phase = [op \in Ops |-> "Init"]
    /\ op_accepted_q = [op \in Ops |-> FALSE]
    /\ op_result = [op \in Ops |-> "None"]
    /\ op_lease = [op \in Ops |-> 0]
    /\ next_tok = 1
    /\ lease_active = [t \in 1..20 |-> FALSE]
    /\ lease_bytes = [t \in 1..20 |-> 0]
    /\ cb_count = [op \in Ops |-> 0]
    /\ cancel_ret = [op \in Ops |-> "None"]
    /\ stale_tested = [op \in Ops |-> FALSE]

AcquireOp(op) ==
    /\ op_phase[op] = "Init"
    /\ IF engine_closing \/ OpOrdinal[op] >= cancel_from THEN
           /\ op_phase' = [op_phase EXCEPT ![op] = "Rejected"]
           /\ op_result' = [op_result EXCEPT ![op] = IF engine_closing THEN "Closing" ELSE "Cancelled"]
           /\ UNCHANGED <<engine_closing, cancel_from, used_bytes, used_slow_bytes, fast_skip, slow_skip, fast_q, slow_q,
                          op_accepted_q, op_lease, next_tok, lease_active, lease_bytes,
                          cb_count, cancel_ret, stale_tested>>
       ELSE IF OpClass[op] = "Fast" /\ fast_q = <<>>
               /\ LET bypass == (slow_q # <<>> /\ fast_skip >= MaxFastSkips /\ SlowHeadBlockedBySlow(slow_q, used_slow_bytes)) IN
                  /\ ~(slow_q # <<>> /\ fast_skip >= MaxFastSkips /\ ~bypass)
                  /\ (IF bypass
                      THEN CanGrantFastDuringSlowBypass(NeedBytes[op], used_bytes, used_slow_bytes)
                      ELSE CanGrantFast(NeedBytes[op], used_bytes)) THEN
           /\ used_bytes' = used_bytes + NeedBytes[op]
           /\ used_slow_bytes' = used_slow_bytes
           /\ fast_skip' = IF slow_q # <<>> THEN fast_skip + 1 ELSE 0
           /\ slow_skip' = 0
           /\ op_phase' = [op_phase EXCEPT ![op] = "Done"]
           /\ op_result' = [op_result EXCEPT ![op] = "OK"]
           /\ op_lease' = [op_lease EXCEPT ![op] = next_tok]
           /\ lease_active' = [lease_active EXCEPT ![next_tok] = TRUE]
           /\ lease_bytes' = [lease_bytes EXCEPT ![next_tok] = NeedBytes[op]]
           /\ next_tok' = next_tok + 1
           /\ UNCHANGED <<engine_closing, cancel_from, fast_q, slow_q, op_accepted_q,
                          cb_count, cancel_ret, stale_tested>>
       ELSE IF OpClass[op] = "Slow" /\ slow_q = <<>> /\ ~SlowThrottled(fast_q, used_bytes, slow_skip)
               /\ CanGrantSlow(NeedBytes[op], used_bytes, fast_q, fast_skip) THEN
           /\ used_bytes' = used_bytes + NeedBytes[op]
           /\ used_slow_bytes' = used_slow_bytes + NeedBytes[op]
           /\ fast_skip' = 0
           /\ slow_skip' = IF fast_q # <<>> THEN slow_skip + 1 ELSE 0
           /\ op_phase' = [op_phase EXCEPT ![op] = "Done"]
           /\ op_result' = [op_result EXCEPT ![op] = "OK"]
           /\ op_lease' = [op_lease EXCEPT ![op] = next_tok]
           /\ lease_active' = [lease_active EXCEPT ![next_tok] = TRUE]
           /\ lease_bytes' = [lease_bytes EXCEPT ![next_tok] = NeedBytes[op]]
           /\ next_tok' = next_tok + 1
           /\ UNCHANGED <<engine_closing, cancel_from, fast_q, slow_q, op_accepted_q,
                          cb_count, cancel_ret, stale_tested>>
       ELSE
           /\ op_phase' = [op_phase EXCEPT ![op] = "Queued"]
           /\ op_accepted_q' = [op_accepted_q EXCEPT ![op] = TRUE]
           /\ IF OpClass[op] = "Fast" THEN
                  /\ fast_q' = Append(fast_q, op)
                  /\ slow_q' = slow_q
              ELSE
                  /\ fast_q' = fast_q
                  /\ slow_q' = Append(slow_q, op)
           /\ UNCHANGED <<engine_closing, cancel_from, used_bytes, used_slow_bytes, fast_skip, slow_skip, op_result,
                          op_lease, next_tok, lease_active, lease_bytes, cb_count, cancel_ret, stale_tested>>

CancelOp(op) ==
    /\ cancel_ret[op] = "None"
    /\ IF op_phase[op] = "Queued" THEN
           LET fq1 == IF OpClass[op] = "Fast" THEN RemoveSeq(fast_q, op) ELSE fast_q
               sq1 == IF OpClass[op] = "Slow" THEN RemoveSeq(slow_q, op) ELSE slow_q
               fs1 == IF sq1 = <<>> THEN 0 ELSE fast_skip
               ss1 == IF fq1 = <<>> THEN 0 ELSE slow_skip
               ph1 == [op_phase EXCEPT ![op] = "Completing"]
               rs1 == [op_result EXCEPT ![op] = "Cancelled"]
               dr  == DrainFifo(fq1, sq1, used_bytes, used_slow_bytes, fs1, ss1, ph1, rs1,
                                op_lease, next_tok, lease_active, lease_bytes)
           IN
           /\ fast_q' = dr.fq
           /\ slow_q' = dr.sq
           /\ used_bytes' = dr.used
           /\ used_slow_bytes' = dr.used_slow
           /\ fast_skip' = dr.f_skips
           /\ slow_skip' = dr.s_skips
           /\ op_phase' = dr.phases
           /\ op_result' = dr.results
           /\ op_lease' = dr.leases
           /\ next_tok' = dr.tok
           /\ lease_active' = dr.l_active
           /\ lease_bytes' = dr.l_bytes
           /\ cancel_ret' = [cancel_ret EXCEPT ![op] = "True"]
           /\ UNCHANGED <<engine_closing, cancel_from, op_accepted_q, cb_count, stale_tested>>
       ELSE IF op_phase[op] \in {"Completing", "Done"} THEN
           /\ cancel_ret' = [cancel_ret EXCEPT ![op] = "False"]
           /\ UNCHANGED <<engine_closing, cancel_from, used_bytes, used_slow_bytes, fast_skip, slow_skip, fast_q, slow_q,
                          op_phase, op_accepted_q, op_result, op_lease, next_tok,
                          lease_active, lease_bytes, cb_count, stale_tested>>
       ELSE
           FALSE

CompleteDispatch(op) ==
    /\ op_phase[op] = "Completing"
    /\ op_phase' = [op_phase EXCEPT ![op] = "Done"]
    /\ cb_count' = [cb_count EXCEPT ![op] = cb_count[op] + 1]
    /\ UNCHANGED <<engine_closing, cancel_from, used_bytes, used_slow_bytes, fast_skip, slow_skip, fast_q, slow_q,
                   op_accepted_q, op_result, op_lease, next_tok,
                   lease_active, lease_bytes, cancel_ret, stale_tested>>

ReleaseLease(op) ==
    /\ op_phase[op] = "Done"
    /\ op_lease[op] # 0
    /\ lease_active[op_lease[op]] = TRUE
    /\ LET tok == op_lease[op]
           u1  == used_bytes - lease_bytes[tok]
           us1 == IF OpClass[op] = "Slow" THEN used_slow_bytes - lease_bytes[tok] ELSE used_slow_bytes
           la1 == [lease_active EXCEPT ![tok] = FALSE]
           dr  == DrainFifo(fast_q, slow_q, u1, us1, fast_skip, slow_skip,
                            op_phase, op_result, op_lease, next_tok, la1, lease_bytes)
       IN
       /\ fast_q' = dr.fq
       /\ slow_q' = dr.sq
       /\ used_bytes' = dr.used
       /\ used_slow_bytes' = dr.used_slow
       /\ fast_skip' = dr.f_skips
       /\ slow_skip' = dr.s_skips
       /\ op_phase' = dr.phases
       /\ op_result' = dr.results
       /\ op_lease' = dr.leases
       /\ next_tok' = dr.tok
       /\ lease_active' = dr.l_active
       /\ lease_bytes' = dr.l_bytes
       /\ UNCHANGED <<engine_closing, cancel_from, op_accepted_q, cb_count, cancel_ret, stale_tested>>

\* Models double / stale slc_gate_release(tok) rejection: must be a pure no-op on gate budget/state.
StaleRelease(op) ==
    /\ op_lease[op] # 0
    /\ ~lease_active[op_lease[op]]
    /\ ~stale_tested[op]
    /\ stale_tested' = [stale_tested EXCEPT ![op] = TRUE]
    /\ UNCHANGED <<engine_closing, cancel_from, used_bytes, used_slow_bytes, fast_skip, slow_skip, fast_q, slow_q,
                   op_phase, op_accepted_q, op_result, op_lease, next_tok,
                   lease_active, lease_bytes, cb_count, cancel_ret>>

GroupCancel(k) ==
    /\ k \in 0..(NoCancelOrd - 1)
    /\ k < cancel_from
    /\ LET fq1 == SelectSeq(fast_q, LAMBDA x: OpOrdinal[x] < k)
           sq1 == SelectSeq(slow_q, LAMBDA x: OpOrdinal[x] < k)
           fs1 == IF sq1 = <<>> THEN 0 ELSE fast_skip
           ss1 == IF fq1 = <<>> THEN 0 ELSE slow_skip
           ph1 == [op \in Ops |-> IF op_phase[op] = "Queued" /\ OpOrdinal[op] >= k THEN "Completing" ELSE op_phase[op]]
           rs1 == [op \in Ops |-> IF op_phase[op] = "Queued" /\ OpOrdinal[op] >= k THEN "Cancelled" ELSE op_result[op]]
           dr  == DrainFifo(fq1, sq1, used_bytes, used_slow_bytes, fs1, ss1, ph1, rs1,
                            op_lease, next_tok, lease_active, lease_bytes)
       IN
       /\ cancel_from' = k
       /\ fast_q' = dr.fq
       /\ slow_q' = dr.sq
       /\ used_bytes' = dr.used
       /\ used_slow_bytes' = dr.used_slow
       /\ fast_skip' = dr.f_skips
       /\ slow_skip' = dr.s_skips
       /\ op_phase' = dr.phases
       /\ op_result' = dr.results
       /\ op_lease' = dr.leases
       /\ next_tok' = dr.tok
       /\ lease_active' = dr.l_active
       /\ lease_bytes' = dr.l_bytes
       /\ UNCHANGED <<engine_closing, op_accepted_q, cb_count, cancel_ret, stale_tested>>

EngineClose ==
    /\ ~engine_closing
    /\ engine_closing' = TRUE
    /\ op_phase' = [op \in Ops |-> IF op_phase[op] = "Queued" THEN "Completing" ELSE op_phase[op]]
    /\ op_result' = [op \in Ops |-> IF op_phase[op] = "Queued" THEN "Closing" ELSE op_result[op]]
    /\ fast_q' = <<>>
    /\ slow_q' = <<>>
    /\ UNCHANGED <<cancel_from, used_bytes, used_slow_bytes, fast_skip, slow_skip, op_accepted_q, op_lease, next_tok,
                   lease_active, lease_bytes, cb_count, cancel_ret, stale_tested>>

Next ==
    \/ \E op \in Ops: AcquireOp(op) \/ CancelOp(op) \/ CompleteDispatch(op) \/ ReleaseLease(op) \/ StaleRelease(op)
    \/ \E k \in 0..(NoCancelOrd - 1): GroupCancel(k)
    \/ EngineClose

Spec == Init /\ [][Next]_vars

(* --- Safety Invariants --- *)
RECURSIVE SumActiveBytes(_)
SumActiveBytes(S) ==
    IF S = {} THEN 0
    ELSE LET t == CHOOSE x \in S : TRUE IN
         lease_bytes[t] + SumActiveBytes(S \ {t})

BudgetConservation ==
    used_bytes = SumActiveBytes({t \in 1..20 : lease_active[t]})

BudgetBounds ==
    /\ used_bytes >= 0
    /\ used_bytes <= TotalBytes
    /\ BudgetConservation

CallbackAtMostOnce ==
    \A op \in Ops:
        /\ cb_count[op] <= 1
        /\ (op_accepted_q[op] /\ op_phase[op] = "Done") => cb_count[op] = 1
        /\ (~op_accepted_q[op]) => cb_count[op] = 0

NoStuckIdleQueue ==
    (~engine_closing /\ used_bytes = 0) =>
        (/\ (fast_q # <<>> => (slow_q # <<>> /\ fast_skip >= MaxFastSkips))
         /\ (slow_q # <<>> => NeedBytes[Head(slow_q)] > TotalBytes))

NoIdleFastReserveBlock ==
    (~engine_closing /\ fast_q # <<>> /\ slow_q # <<>> /\ fast_skip >= MaxFastSkips /\
     SlowHeadBlockedBySlow(slow_q, used_slow_bytes)) =>
        ~CanGrantFastDuringSlowBypass(NeedBytes[Head(fast_q)], used_bytes, used_slow_bytes)

=============================================================================
