DGP1.eyJ2IjoxLCJyIjoiMjIyMDE5IiwibiI6Ik5pZGhpIFN1YmFzaCBDaG91ZGhhcnkiLCJzIjoxNzk3MjI3MTY4Njc3LCJhIjp7ImExIjoiMjczNjY1IiwiYTIiOiI3MTc3My42MSIsImEzIjoiMjAiLCJhNCI6IjQyLjExIiwiYTUiOiJNSDM1MzItMSwgTUgzNjc3LTMsIE1INjEyMi0yLCBNSDc4NzUtMiwgTUg5NjY2LTEiLCJhNiI6IjcxNzgwLjU0IiwiYTciOiIxNiJ9LCJ0Ijp7ImExIjpbMzk3MTA3NiwzOTczOTUxXSwiYTIiOlszOTc4Mjg2LDM5NzgyODZdLCJhMyI6WzM5OTIwNTQsMzk5MjQ5MF0sImE0IjpbMzk5OTk0MSw0MDAxMjU0XSwiYTUiOls0MDEzNTI5LDQwMTM1MjldLCJhNiI6WzU3NDc4MDgsNTc0NzgwOF0sImE3IjpbNTc1NTAyOCw1NzU2NjUxXX0sImNyIjo0NjE5MjI1LCJnIjo2MzMwNTA4fQ.oxg4vy

# NOC Night Shift Handover Console & Streaming KPI Pipeline

A streaming, multi-worker telemetry ingestion pipeline and zero-login web operations console for processing 48 hours of mobile network cell performance data (`480` cells x `576` five-minute intervals = `276,480` grid slots).

---

## 1. How to Run It

### Prerequisites
* Python 3.10+ (uses only the Python standard library — no `pandas` or external packages required).
* Place the dataset CSV files (`kpi_5min.csv`, `cells.csv`, `maintenance.csv`, and `kpi_late.csv`) inside a local `data/` folder in the repository root.

### Run the Streaming CLI Pipeline & Benchmark
```bash
# Single-worker baseline
python src/pipeline.py --data-dir data --workers 1 --out output.json

# Multi-worker execution (4 workers) + save incremental state checkpoint
python src/pipeline.py --data-dir data --workers 4 --save-state --out output.json

# Incremental Change Request merge (streams only kpi_late.csv with 3-interval outage rule)
python src/pipeline.py --data-dir data --late-file data/kpi_late.csv --min-down 3 --out output.json
```

### Launch the NOC Web Console
```bash
python src/server.py --data-dir data --workers 4 --port 8000
```