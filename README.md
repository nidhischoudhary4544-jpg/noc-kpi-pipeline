PASTE_YOUR_RECEIPT_HERE

<!-- RECEIPT\_LINE\_1\_PLACEHOLDER: Paste your submission receipt on Line 1 once unlocked -->



# NOC Night Shift Handover Console \& Streaming KPI Pipeline



A streaming, multi-worker telemetry ingestion pipeline and zero-login web operations console for processing 48 hours of mobile network cell performance data (`480` cells Ã— `576` five-minute intervals = `276,480` grid slots).



\---



## 1. How to Run It



### Prerequisites

\* Python 3.10+ (uses only the Python standard libraryâ€”no `pandas` or external packages required).

\* Place the three dataset CSV files (`kpi\_5min.csv`, `cells.csv`, and `maintenance.csv`) inside a local `data/` folder in the repository root.



### Run the Streaming CLI Pipeline \& Benchmark

```bash

# Single-worker baseline

python src/pipeline.py --data-dir data --workers 1 --out output.json



# Multi-worker execution (4 workers)

python src/pipeline.py --data-dir data --workers 4 --out output.json

```



### Launch the NOC Web Console

```bash

python src/server.py --data-dir data --workers 4 --port 8000

```


