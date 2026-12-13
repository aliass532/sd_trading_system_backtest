# SG-10 legacy parser migration (backtest, 2026-12-13)

`batch0_clean_chain.py` (old spelling parser + batch-0 helpers) is
retained as non-load-bearing advisory; deletion is not ruled and its
test corpus still runs as regression. Load-bearing: `clean_chain_gate.py`
profile allowlist + `clean_chain_driver.py` reference-only driver, in CI.

| Probe family | New home |
|---|---|
| Old-stack/probe/statistics/process import in new chain | Static allowlist red |
| Namespace travel / reflection spellings | Unapproved import/attribute/dunder red; consumer list not chased |
| Unclassified/missing/unmarked scripts | Gate red (any extension) |
| Driver injecting bare numbers/free text | No such API; pinned bytes only, core closed schema refuses the rest |
| Computed names in driver | No importlib/dynamic surface in profile; core runtime guard governs core processes |
| Copying old logic, old products | Review + pinned-hash admission; stated residual |
