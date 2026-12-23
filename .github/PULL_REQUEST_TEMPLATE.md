## Summary
- Briefly describe what changed and why.
- Linked issue(s): Closes #

## ABI & Invariant Checklist
- [ ] Zero breaking changes to `SLUICE_1.0..1.8` C99 ABI (`audit_symbols.sh`, `test_abi_1_0_compat.sh`, `check_abidiff.sh`)
- [ ] Zero third-party runtime dependencies added to Core or opt-in modules
- [ ] Opt-in modules and bindings remain `OFF` by default
- [ ] `-fno-exceptions -fno-rtti` and `-DSLUICE_CXX_FORBID_HEAP_ALLOC=1` clean where applicable
- [ ] Relevant header DAG (`check_*_includes.py`), doc metrics (`check_doc_metrics.py`), and hygiene (`hygiene_scan.py`) checks pass
- [ ] Formal BFS checker(s) + `--self-test` updated/verified (if modifying concurrent state machines)

## Verification Evidence
Summarize build configurations and test suites run (e.g., Release, ASan+UBSan, TSan, Python, Rust).
