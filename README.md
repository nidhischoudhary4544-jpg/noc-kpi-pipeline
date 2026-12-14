<!-- RECEIPT\_LINE\_1\_PLACEHOLDER: Paste your submission receipt on Line 1 once unlocked -->



\# NOC Night Shift Handover Console \& Streaming KPI Pipeline



A streaming, multi-worker telemetry ingestion pipeline and zero-login web operations console for processing 48 hours of mobile network cell performance data (`480` cells × `576` five-minute intervals = `276,480` grid slots).



\---



\## 1. Architecture \& Repository Layout



```text

noc-kpi-pipeline/

├── src/

│   ├── pipeline.py     # Streaming CSV reader, multi-worker deduplication, KPI \& sleeping cell detector

│   └── server.py       # Built-in ThreadingHTTPServer exposing /api/\* with handover\_ref contract

├── web/

│   └── index.html      # Interactive NOC Handover Console (KPIs, Sleeping Cells, 480x576 Canvas Map, Outages)

├── .gitignore          # Excludes local raw dataset (data/) and generated output files

└── README.md           # Documentation, anomaly write-up, benchmarks, and results

