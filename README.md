# ITKD — Incremental temporal knowledge discovery

Independent reproducibility package for a real Laganisutra server capture. This repository has its own computation code and recorded inputs; it needs no other paper repository or live database. The original computation files are preserved, and live source adapters are disabled.

## Captured experiment

- Capture: `itkd_november`; 34 ordered source calls.
- 284-symbol universe; 236,886 input rows (228,952 trades); 32 shard journals; full recomputation checked. Original SQLite files are not distributed as reference outputs; canonical source/output journal digests were derived from them.
- Real captured inputs, not synthetic data. These are the exact input-boundary bytes from the November 29, 2026 export. They are not proof that earlier paper runs used the same data vintage.

## Run locally

Use Python 3.12.3 and the pinned dependencies (an isolated reproduction environment, not a web server):

```sh
python -m venv .venv
# Linux/macOS
source .venv/bin/activate
# Windows PowerShell instead: .venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python replay.py --inputs inputs --verify-only
python replay.py --inputs inputs --output replayed
python verify_reproduction.py --replayed replayed
```

Choose a fresh output directory for every run. On Windows the offline launcher retries atomic manifest replacement for WinError 5, 32 and 33 for a bounded period (6.55 seconds of cumulative backoff). It does not remove the destination, change access permissions, or suppress permanent errors. If replacement still fails, choose a new output directory on a writable local drive, close programs inspecting the output, and check permissions or security software. Native Windows full replay remains pending; the original computation code and input digests are unchanged. The verifier compares selected deterministic results with digests calculated from the original server outputs, and checks the replay receipt. It does not compare run IDs, file timestamps, local timings or source database performance. `compare_outputs.py` retains the original strict comparator; the recommended verifier checks ITKD journal digests without redistributing the original journals.

## Contents and provenance

- `inputs/`: unchanged captured data and manifest, including prior state where present. SHA-256 and computation code hashes are checked by the replay script.
- `reference_outputs/`: selected actual server output tables/JSON. Non-comparable metadata is omitted; summary JSON contains only comparator fields. Original values are not edited.
- `verification/`: original completion and result hash receipts, derived reference digests, local validation record. Full raw server outputs are not shipped; the original receipts are retained as provenance, not a claim that all raw output files are present here.
- `replay.py`, `verify_reproduction.py`, `itkd_shadow/`: computation and validation code.

Original capture receipts and all original output hashes were checked against the supplied archive before packaging. Local replay was executed with a minimal Django settings/command harness substitute because Django could not be installed in the validation environment; original computation and source-call playback were used. Real Django installation and exact server package versions must still be tested by the author. No performance measurements were invented or substituted. See `verification/local_verification.txt`.

## Publication gate — read before making the repository public

The capture is marked `PRIVATE_PENDING_REDISTRIBUTION_REVIEW`. It includes real financial data and may expose symbol, broker or trade identifiers, fundamental records, historical prices, source model/table names and schema metadata. The public release is NOT authorized merely because the archive was supplied for packaging. The unmodified captured inputs and selected reference outputs are included for private author review; both are Git-ignored by default. Only after confirming data redistribution rights and reviewing identifiers should the author deliberately stage those directories (including ignored files, if approved). If redaction is required, create and validate a separate derived artifact with new hashes; do not claim exact input identity. No private settings or full raw server logs are included; internal source identifiers remain where required by exact replay. Code and data licenses have not been assigned. Choose appropriate licenses before publishing. Do not publish the original server output archive.

This package verifies the supplied captured run, not the full historical experiments, paper tables not represented by these captures, or live database latency. Captured timing metadata is not original production benchmark evidence.
