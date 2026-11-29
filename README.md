# ITKD: Incremental Temporal Knowledge Discovery

## Overview

ITKD is an incremental temporal knowledge discovery system developed within **Laganisutra**, a deployed financial analytics platform for the Nepal Stock Exchange (NEPSE).

The system integrates transaction-level floorsheet records, historical market prices and fundamental financial information to maintain versioned analytical outputs through incremental computation, dependency tracking and market-level partitioning.

This repository provides an independent, self-contained reproducibility artifact containing real-world captured financial inputs, original computation code, selected production reference outputs and automated verification tools.

No access to the production database, external API or another research repository is required.

## 1. Key Features

- Incremental financial knowledge maintenance.
- Multisource financial data integration.
- Source snapshot versioning and change detection.
- Dependency-aware analytical output maintenance.
- Market-level partitioning using 32 shards.
- Persistent SQLite journals.
- Full recomputation verification.
- Sector-derived market universe selection.
- Database-independent offline reproduction.
- SHA-256 input and computation-source verification.
- Deterministic journal source and output version verification.
- Windows and Linux replay support.

## 2. Dataset and Experimental Capture

The experimental inputs originate from publicly accessible financial market information associated with the Nepal Stock Exchange and captured during execution of the ITKD pipeline on the Laganisutra production infrastructure.

| Parameter | Description |
|---|---|
| Market | Nepal Stock Exchange (NEPSE) |
| Experimental period | November 2–5, 2026 |
| Capture date | November 29, 2026 |
| Trading sessions | 4 |
| Market universe | 284 symbols |
| Included sectors | 12 |
| Configured shards | 32 |
| Nonempty shards | 32 |
| Recorded source calls | 34 |
| Total input rows | 236,886 |
| Full recomputation check | Enabled |

### Input Data Composition

| Data Source | Records |
|---|---:|
| Floorsheet transactions | 228,952 |
| Raw historical prices | 1,119 |
| Adjusted historical prices | 1,119 |
| EPS fundamental records | 5,696 |
| **Total** | **236,886** |

The recorded inputs preserve the values, ordering and relevant data types observed at the original computation boundary.

No synthetic data or fabricated experimental measurements are used in the captured experiment.

The capture represents the source-data vintage available at the time of export and does not establish that earlier historical experiments used identical source-data vintages.

## 3. Market Universe

The market universe is derived from the captured sector-symbol mapping.

| Sector | Symbols |
|---|---:|
| Commercial Banks | 19 |
| Development Banks | 16 |
| Finance | 15 |
| Hotels and Tourism | 8 |
| Hydropower | 112 |
| Investment | 8 |
| Life Insurance | 14 |
| Manufacturing | 18 |
| Microfinance | 50 |
| Non-Life Insurance | 13 |
| Others | 9 |
| Trading | 2 |
| **Total** | **284** |

Debentures and mutual funds are excluded from the experimental universe.

### Observed Daily Coverage

| Trading Date | Trade Coverage | Raw Price Coverage | Adjusted Price Coverage |
|---|---:|---:|---:|
| 2026-11-02 | 280 | 280 | 280 |
| 2026-11-03 | 280 | 280 | 280 |
| 2026-11-04 | 279 | 279 | 279 |
| 2026-11-05 | 280 | 280 | 280 |

The configured market universe and observed daily coverage are reported separately to distinguish universe membership from actual source availability.

## 4. System Architecture

The original production implementation retrieves financial information through read-only source adapters.

The offline artifact replaces live source access with recorded input playback while preserving the original computation logic.

The reproduction workflow consists of:

1. Verification of input data and computation-source integrity.
2. Restoration of captured prior state where applicable.
3. Recorded source-call playback.
4. Construction of the sector-derived market universe.
5. Partitioning of symbols into 32 market shards.
6. Detection of changed source snapshots.
7. Incremental evaluation of affected analytical outputs.
8. Maintenance of source and output versions in SQLite journals.
9. Full recomputation verification.
10. Comparison against captured production result digests.

The EDGE, P1, P2 and P3 computations cover the sector-derived market universe.

P4 remains restricted to the configured NABIL and SHIVM cohort in this experiment. The artifact does not claim full-market P4 evaluation.

## 5. Repository Structure

    itkd_shadow/

    inputs/
        calls/
        manifest.json

    reference_outputs/
    verification/

    replay.py
    windows_replay.py
    verify_reproduction.py
    compare_outputs.py
    requirements.txt
    .python-version
    .gitattributes
    .gitignore
    README.md

| Component | Description |
|---|---|
| `itkd_shadow/` | Original ITKD computation package |
| `inputs/` | Recorded real-world experimental inputs and applicable prior state |
| `reference_outputs/` | Selected original production reference results |
| `verification/` | Verification digests, receipts and validation records |
| `replay.py` | Offline experiment execution |
| `windows_replay.py` | Windows-compatible atomic file replacement support |
| `verify_reproduction.py` | Journal and selected summary verification |
| `compare_outputs.py` | Original strict comparison utility |
| `requirements.txt` | Required Python dependencies |

## 6. Installation

### Requirements

- Python 3.12 (Python 3.12.3 recommended)
- Django 4.2
- NumPy 2.2.3
- pip
- Windows or Linux

No MySQL, ClickHouse, external database service, Docker or GPU is required for offline reproduction.

SQLite is available through Python's standard library.

### Windows PowerShell

    py -3.12 -m venv .venv
    .\.venv\Scripts\Activate.ps1
    python -m pip install -r requirements.txt

### Linux

    python3.12 -m venv .venv
    source .venv/bin/activate
    python -m pip install -r requirements.txt

The specified dependencies are intended for an isolated research reproduction environment rather than a publicly accessible Django web service.

## 7. Reproducing the Experiment

### Step 1: Verify Input Integrity

    python replay.py --inputs inputs --verify-only

Expected output:

    Verified input and computation code hashes: itkd_shadow_market 34 source calls

This step verifies the captured input data and original computation-source hashes before execution.

### Step 2: Execute Offline Replay

    python replay.py --inputs inputs --output replayed

The experiment reconstructs the market-level analytical state using the captured real-world inputs.

Expected principal result fields:

    {
      "status": "full_market_shadow_complete_with_p4_cohort",
      "start": "2026-11-02",
      "end": "2026-11-05",
      "market_universe_symbols": 284,
      "configured_shards": 32,
      "nonempty_shards": 32,
      "input_rows": 236886,
      "changed_source_snapshots": 3692,
      "output_versions_written": 69666,
      "full_recompute_checked": true,
      "tombstones": 0
    }

Execution times and machine-specific paths may differ between runs.

Use a fresh output directory for each experiment execution.

### Step 3: Verify Reproduced Results

    python verify_reproduction.py --replayed replayed

Expected verification output:

    MATCH journal source and output versions 32 artifacts
    MATCH market_run_summary.json 1 artifacts
    PASS: selected captured server results reproduced; production timing and historical paper parity are not tested.

Successful verification confirms that the reproduced journal version digests and selected market-run summary fields match the corresponding captured production server results.

## 8. Experimental Results

### Incremental Maintenance Results

| Metric | Production Server | Offline Replay |
|---|---:|---:|
| Input records | 236,886 | 236,886 |
| Market universe | 284 | 284 |
| Configured shards | 32 | 32 |
| Nonempty shards | 32 | 32 |
| Changed source snapshots | 3,692 | 3,692 |
| Evaluated present outputs | 69,666 | 69,666 |
| Output versions written | 69,666 | 69,666 |
| Affected P4 pairs | 1 | 1 |
| Tombstones | 0 | 0 |

### Analytical Output Counts

| Output Type | Production Server | Offline Replay |
|---|---:|---:|
| EDGE | 66,087 | 66,087 |
| P1 | 1,119 | 1,119 |
| P2 | 1,678 | 1,678 |
| P3 | 782 | 782 |
| **Total** | **69,666** | **69,666** |

### Current Candidate Counts

| Candidate Type | Count |
|---|---:|
| P2 | 1,519 |
| P3 | 3 |

The candidate counts are reported separately from the analytical output-version counts.

## 9. Cross-Platform Reproducibility

The ITKD artifact was successfully validated on a native Windows environment on November 29, 2026, using the following dependencies:

| Component | Version |
|---|---|
| Python | 3.12 |
| Django | 4.2 |
| NumPy | 2.2.3 |
| Operating system | Windows |

### Verification Results

| Validation Component | Result |
|---|---|
| Dependency installation | PASS |
| Input integrity verification | PASS |
| Computation-source verification | PASS |
| Native Windows execution | PASS |
| Market-level shard processing | PASS |
| Full recomputation check | PASS |
| Journal source and output version digests | 32/32 matched |
| Selected market-run summary | Exact match |
| Overall verification | PASS |

The final verification command passed twice consecutively against the completed Windows replay.

No numerical tolerance was introduced into the ITKD result verifier.

Exact agreement refers to the selected deterministic journal version digests and summary fields. It does not imply byte-for-byte identity of the complete SQLite database files or machine-dependent execution metadata.

### Windows Compatibility

The original Windows execution encountered a file-access error during atomic replacement of the market manifest.

The offline replay launcher includes a compatibility adapter that performs bounded retries for transient Windows file replacement errors.

The adapter does not modify the original computation logic, captured input files, reference digests or result acceptance criteria.

If a persistent filesystem permission error occurs, use a fresh writable output directory.

For example:

    python replay.py --inputs inputs --output "$env:TEMP\itkd_replay_01"
    python verify_reproduction.py --replayed "$env:TEMP\itkd_replay_01"

Do not verify an output directory left incomplete by an interrupted execution.

Linux-based local replay validation was also performed during artifact preparation using a minimal Django command-harness substitute. The subsequent native Windows execution verified the workflow using the installed Django and NumPy dependencies.

## 10. Reproducibility and Data Integrity

The artifact preserves:

- Original captured financial inputs.
- Recorded source-call ordering.
- Relevant input data types and numerical precision.
- Original incremental computation algorithms.
- Market universe and partitioning configuration.
- Source snapshot and output version semantics.
- Selected original production result values.
- Input and computation-source SHA-256 hashes.
- Journal version verification digests.
- Original experiment completion and result-hash receipts.

The verifier compares journal source and output versions using deterministic digests derived from the captured server results.

The original production journals are not required to be distributed for this comparison. Replay regenerates the corresponding journals locally.

Machine-specific execution metadata is excluded from deterministic result comparisons where appropriate.

No production benchmark measurements have been fabricated, modified or substituted.

## 11. Data Availability

The experimental inputs are derived from publicly accessible financial market information associated with the Nepal Stock Exchange.

The repository includes the captured input datasets and selected reference results required to reproduce the supplied ITKD experiment independently.

Production database credentials, private configuration files and full internal server logs are not required for offline execution.

The original capture metadata is retained for provenance. Historical capture classifications relate to the original export workflow.

Public accessibility of the underlying financial information is distinct from applicable licensing and redistribution terms.

## 12. Scope and Limitations

The artifact verifies the captured ITKD experiment covering November 2–5, 2026.

The offline verification covers incremental computation, source and output version consistency, selected market-run results and journal digest agreement.

The following are outside the scope of offline verification:

- Live production database latency.
- Production database and network throughput.
- Infrastructure resource consumption.
- Continuous production availability and uptime.
- Historical experiments not represented by the supplied capture.
- Paper results derived from other dates or source-data vintages.
- Full-market P4 evaluation.
- Performance scalability beyond the supplied workload.

Local replay execution times must not be interpreted as original production benchmark measurements.

## 13. Research Context

ITKD was developed as part of ongoing research into incremental financial knowledge maintenance, temporal data integration, dependency-aware computation and scalable analytical data engineering.

This repository accompanies research prepared for the **IEEE International Conference on Data Engineering (ICDE 2027), Industry and Application Track**.

The artifact supports transparent, reproducible and independent evaluation of the captured incremental computation methodology.

## 14. Citation

If you use this repository or its methodology in academic research, please cite the associated research paper when its final bibliographic information becomes available.

## 15. License

Code and dataset licensing terms are to be specified by the repository maintainers, subject to applicable ownership and redistribution conditions.

## 16. Acknowledgments

This work utilizes financial market information associated with the Nepal Stock Exchange and the financial data processing infrastructure developed within Laganisutra.
