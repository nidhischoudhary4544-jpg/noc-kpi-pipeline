import argparse
import csv
import json
import multiprocessing as mp
import os
import pickle
import time
import zlib
from collections import defaultdict
from datetime import datetime, timedelta, timezone

IST_OFFSET = timedelta(hours=5, minutes=30)
BASE_TS = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)
TOTAL_INTERVALS = 576  # 48 hours * 12 intervals/hour


def parse_utc(ts_str: str) -> datetime:
    return datetime.fromisoformat(ts_str.replace("Z", "+00:00"))


def parse_ist_to_utc(ist_str: str) -> datetime:
    dt_naive = datetime.strptime(ist_str.strip(), "%Y-%m-%d %H:%M")
    return dt_naive.replace(tzinfo=timezone.utc) - IST_OFFSET


def load_cells(cells_path: str) -> dict:
    cells = {}
    with open(cells_path, mode="r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            cid = row["cell_id"].strip()
            cells[cid] = {
                "cell_id": cid,
                "site_id": row["site_id"].strip(),
                "cluster": row["cluster"].strip(),
                "vendor": row["vendor"].strip(),
                "band_mhz": int(row["band_mhz"]),
                "status": row["status"].strip(),
                "decommissioned_at": row["decommissioned_at"].strip() or None,
            }
    return cells


def load_maintenance(maint_path: str) -> dict:
    by_site = defaultdict(list)
    with open(maint_path, mode="r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            site_id = row["site_id"].strip()
            by_site[site_id].append({
                "ticket": row["ticket"].strip(),
                "site_id": site_id,
                "activity": row["activity"].strip(),
                "start_ist": row["start_ist"].strip(),
                "end_ist": row["end_ist"].strip(),
                "start_utc": parse_ist_to_utc(row["start_ist"]),
                "end_utc": parse_ist_to_utc(row["end_ist"]),
            })
    return by_site


def evaluate_readings(cell_readings: dict, cells_meta: dict, maint_by_site: dict, min_down: int = 2) -> dict:
    """
    Computes traffic (R3), incidents (R4-R6 with configurable min_down),
    PRB stats (R7), sleeping cells, and heatmap rows from deduplicated readings.
    """
    clean_count = 0
    total_bytes = 0
    prb_sum = 0.0
    prb_count = 0
    cell_incidents = []
    sleeping_suspects = []
    heatmap_rows = {}

    for cid, ts_map in cell_readings.items():
        meta = cells_meta[cid]
        vendor = meta["vendor"]
        site_id = meta["site_id"]
        is_decomm = meta["status"] == "decommissioned"
        decomm_dt = parse_utc(meta["decommissioned_at"]) if meta["decommissioned_at"] else None

        sorted_items = sorted(ts_map.items(), key=lambda x: x[0])
        clean_count += len(sorted_items)

        prev_bytes = None
        down_streak = []
        tod_day1 = {}
        tod_day2 = {}

        grid = [0] * TOTAL_INTERVALS
        if is_decomm and decomm_dt:
            decomm_idx = int((decomm_dt - BASE_TS).total_seconds() // 300)
            for idx in range(max(0, decomm_idx), TOTAL_INTERVALS):
                grid[idx] = 4

        for ts_str, rec in sorted_items:
            seq, dl_bytes, prb_raw, rrc, drops, attempts, avail_sec = rec
            ts_dt = parse_utc(ts_str)
            slot_idx = int((ts_dt - BASE_TS).total_seconds() // 300)

            # R3: Traffic delta from running counter
            if prev_bytes is None:
                delta_bytes = 0
            elif dl_bytes < prev_bytes:
                delta_bytes = dl_bytes  # counter reset after restart
            else:
                delta_bytes = dl_bytes - prev_bytes
            prev_bytes = dl_bytes
            total_bytes += delta_bytes

            # R7: Normalize vendor PRB (CHARLIE sends 0-1 ratio; ALPHA & BRAVO send 0-100 %)
            prb_pct = None
            if prb_raw is not None:
                prb_pct = prb_raw * 100.0 if vendor == "CHARLIE" else prb_raw
                prb_sum += prb_pct
                prb_count += 1

            # R4 & R5: Down only when avail_sec == 0 (missing interval breaks streak)
            if avail_sec == 0:
                if down_streak and (ts_dt - down_streak[-1]) == timedelta(minutes=5):
                    down_streak.append(ts_dt)
                else:
                    if len(down_streak) >= min_down:
                        cell_incidents.append((site_id, cid, down_streak[0], down_streak[-1] + timedelta(minutes=5)))
                    down_streak = [ts_dt]
                if 0 <= slot_idx < TOTAL_INTERVALS:
                    grid[slot_idx] = 2
            else:
                if len(down_streak) >= min_down:
                    cell_incidents.append((site_id, cid, down_streak[0], down_streak[-1] + timedelta(minutes=5)))
                down_streak = []
                if 0 <= slot_idx < TOTAL_INTERVALS and grid[slot_idx] != 4:
                    grid[slot_idx] = 1

            tod = ts_str[11:16]
            entry = {
                "ts": ts_str,
                "slot_idx": slot_idx,
                "delta_bytes": delta_bytes,
                "prb_pct": prb_pct,
                "rrc": rrc,
                "avail_sec": avail_sec,
            }
            if ts_dt.day == 7:
                tod_day1[tod] = entry
            elif ts_dt.day == 8:
                tod_day2[tod] = entry

        if len(down_streak) >= min_down:
            cell_incidents.append((site_id, cid, down_streak[0], down_streak[-1] + timedelta(minutes=5)))

        if not is_decomm:
            sleep_slots = []
            for tod in sorted(tod_day2.keys()):
                d2 = tod_day2[tod]
                d1 = tod_day1.get(tod)
                if (
                    d1 is not None
                    and d2["avail_sec"] > 0
                    and d2["delta_bytes"] == 0
                    and d2["rrc"] == 0
                    and d1["delta_bytes"] > 10_000_000
                ):
                    sleep_slots.append((tod, d1, d2))

            if len(sleep_slots) >= 12:
                for _, _, d2 in sleep_slots:
                    if 0 <= d2["slot_idx"] < TOTAL_INTERVALS:
                        grid[d2["slot_idx"]] = 3

                d1_avg_mb = sum(x[1]["delta_bytes"] for x in sleep_slots) / len(sleep_slots) / 1e6
                d1_prbs = [x[1]["prb_pct"] for x in sleep_slots if x[1]["prb_pct"] is not None]
                d2_prbs = [x[2]["prb_pct"] for x in sleep_slots if x[2]["prb_pct"] is not None]
                sleeping_suspects.append({
                    "cell_id": cid,
                    "site_id": site_id,
                    "vendor": vendor,
                    "band_mhz": meta["band_mhz"],
                    "cluster": meta["cluster"],
                    "intervals": len(sleep_slots),
                    "window_utc": f"{sleep_slots[0][0]} - {sleep_slots[-1][0]} UTC",
                    "day1_avg_mb_per_5m": round(d1_avg_mb, 2),
                    "day2_avg_mb_per_5m": 0.0,
                    "day1_avg_prb_pct": round(sum(d1_prbs) / len(d1_prbs), 2) if d1_prbs else None,
                    "day2_avg_prb_pct": round(sum(d2_prbs) / len(d2_prbs), 2) if d2_prbs else None,
                    "day1_avg_rrc": round(sum(x[1]["rrc"] for x in sleep_slots) / len(sleep_slots), 1),
                    "day2_avg_rrc": 0.0,
                })

        heatmap_rows[cid] = grid

    # Merge overlapping cell incidents per site (R5) and classify Planned vs Unplanned (R6)
    by_site_inc = defaultdict(list)
    for site_id, cid, s_dt, e_dt in cell_incidents:
        by_site_inc[site_id].append((s_dt, e_dt, cid))

    site_incidents = []
    for site_id, items in by_site_inc.items():
        items.sort(key=lambda x: (x[0], x[1]))
        curr_s, curr_e, curr_cells = items[0][0], items[0][1], {items[0][2]}
        for s_dt, e_dt, cid in items[1:]:
            if s_dt < curr_e:
                curr_e = max(curr_e, e_dt)
                curr_cells.add(cid)
            else:
                site_incidents.append((site_id, curr_s, curr_e, sorted(curr_cells)))
                curr_s, curr_e, curr_cells = s_dt, e_dt, {cid}
        site_incidents.append((site_id, curr_s, curr_e, sorted(curr_cells)))

    formatted_incidents = []
    for site_id, s_dt, e_dt, affected_cells in site_incidents:
        planned = False
        ticket = None
        activity = None
        for m in maint_by_site.get(site_id, []):
            if s_dt >= m["start_utc"] and e_dt <= m["end_utc"]:
                planned = True
                ticket = m["ticket"]
                activity = m["activity"]
                break
        duration_min = int((e_dt - s_dt).total_seconds() // 60)
        formatted_incidents.append({
            "site_id": site_id,
            "cells": affected_cells,
            "start_utc": s_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "end_utc": e_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "start_ist": (s_dt + IST_OFFSET).strftime("%Y-%m-%d %H:%M IST"),
            "end_ist": (e_dt + IST_OFFSET).strftime("%Y-%m-%d %H:%M IST"),
            "duration_min": duration_min,
            "planned": planned,
            "ticket": ticket,
            "activity": activity,
        })

    return {
        "clean_count": clean_count,
        "total_bytes": total_bytes,
        "prb_sum": prb_sum,
        "prb_count": prb_count,
        "incidents": formatted_incidents,
        "sleeping_suspects": sleeping_suspects,
        "heatmap_rows": heatmap_rows,
    }


def worker_process(
    in_queue: mp.Queue,
    out_queue: mp.Queue,
    cells_meta: dict,
    maint_by_site: dict,
    min_down: int = 2,
    return_state: bool = False,
):
    cell_readings = defaultdict(dict)

    while True:
        batch = in_queue.get()
        if batch is None:
            break
        for row in batch:
            cid = row[2]
            ts = row[1]
            seq = int(row[0])
            existing = cell_readings[cid].get(ts)
            if existing is None or seq > existing[0]:
                prb_val = float(row[4]) if row[4] != "" else None
                cell_readings[cid][ts] = (
                    seq,
                    int(row[3]),
                    prb_val,
                    int(row[5]),
                    int(row[6]),
                    int(row[7]),
                    int(row[8]),
                )

    res = evaluate_readings(cell_readings, cells_meta, maint_by_site, min_down=min_down)
    if return_state:
        res["cell_readings"] = dict(cell_readings)
    out_queue.put(res)


def build_result(
    raw_rows: int,
    worker_results: list,
    cells_meta: dict,
    num_workers: int,
    elapsed: float,
    min_down: int,
    mode: str,
) -> dict:
    total_clean = 0
    total_bytes = 0
    prb_sum = 0.0
    prb_count = 0
    all_incidents = []
    all_sleeping = []
    heatmap = {}

    for res in worker_results:
        total_clean += res["clean_count"]
        total_bytes += res["total_bytes"]
        prb_sum += res["prb_sum"]
        prb_count += res["prb_count"]
        all_incidents.extend(res["incidents"])
        all_sleeping.extend(res["sleeping_suspects"])
        heatmap.update(res["heatmap_rows"])

    all_incidents.sort(key=lambda x: (x["start_utc"], x["site_id"]))
    all_sleeping.sort(key=lambda x: x["cell_id"])

    planned_count = sum(1 for x in all_incidents if x["planned"])
    unplanned_count = sum(1 for x in all_incidents if not x["planned"])

    ordered_cells = sorted(cells_meta.keys())
    heatmap_matrix = [heatmap.get(cid, [0] * TOTAL_INTERVALS) for cid in ordered_cells]

    return {
        "handover_ref": "NOC-9814",
        "mode": mode,
        "min_down_intervals": min_down,
        "metrics": {
            "raw_rows": raw_rows,
            "clean_readings": total_clean,
            "total_traffic_gb": round(total_bytes / 1_000_000_000.0, 2),
            "total_traffic_bytes": total_bytes,
            "mean_prb_pct": round(prb_sum / prb_count, 2) if prb_count else 0.0,
            "total_incidents": len(all_incidents),
            "planned_incidents": planned_count,
            "unplanned_incidents": unplanned_count,
            "sleeping_cells_count": len(all_sleeping),
            "decommissioned_cells_count": sum(1 for c in cells_meta.values() if c["status"] == "decommissioned"),
        },
        "benchmark": {
            "workers": num_workers,
            "elapsed_sec": round(elapsed, 3),
            "rows_per_sec": round(raw_rows / elapsed, 1) if elapsed > 0 else 0,
        },
        "incidents": all_incidents,
        "sleeping_cells": all_sleeping,
        "cells": [cells_meta[cid] for cid in ordered_cells],
        "heatmap": {
            "cell_ids": ordered_cells,
            "start_utc": "2026-12-07T00:00:00Z",
            "interval_minutes": 5,
            "intervals": TOTAL_INTERVALS,
            "matrix": heatmap_matrix,
        },
    }


def run_pipeline(
    data_dir: str = "data",
    num_workers: int = 4,
    batch_size: int = 1000,
    min_down: int = 2,
    state_file: str = "state.pkl",
    save_state: bool = False,
) -> dict:
    t0 = time.perf_counter()
    cells_meta = load_cells(os.path.join(data_dir, "cells.csv"))
    maint_by_site = load_maintenance(os.path.join(data_dir, "maintenance.csv"))

    in_queues = [mp.Queue(maxsize=64) for _ in range(num_workers)]
    out_queue = mp.Queue()

    workers = [
        mp.Process(
            target=worker_process,
            args=(in_queues[i], out_queue, cells_meta, maint_by_site, min_down, save_state),
        )
        for i in range(num_workers)
    ]
    for w in workers:
        w.start()

    buffers = [[] for _ in range(num_workers)]
    raw_rows = 0
    kpi_path = os.path.join(data_dir, "kpi_5min.csv")

    with open(kpi_path, mode="r", encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        next(reader)
        for row in reader:
            raw_rows += 1
            site_id = row[2].split("-")[0]
            worker_idx = zlib.crc32(site_id.encode("utf-8")) % num_workers
            buffers[worker_idx].append(row)
            if len(buffers[worker_idx]) >= batch_size:
                in_queues[worker_idx].put(buffers[worker_idx])
                buffers[worker_idx] = []

    for i in range(num_workers):
        if buffers[i]:
            in_queues[i].put(buffers[i])
        in_queues[i].put(None)

    worker_results = [out_queue.get() for _ in range(num_workers)]
    for w in workers:
        w.join()

    if save_state:
        merged_readings = {}
        for res in worker_results:
            merged_readings.update(res.pop("cell_readings"))
        with open(state_file, "wb") as sf:
            pickle.dump({"raw_rows": raw_rows, "cell_readings": merged_readings}, sf, protocol=pickle.HIGHEST_PROTOCOL)

    elapsed = time.perf_counter() - t0
    return build_result(raw_rows, worker_results, cells_meta, num_workers, elapsed, min_down, mode="full_stream")


def apply_late_incremental(
    data_dir: str = "data",
    late_file: str = "data/kpi_late.csv",
    state_file: str = "state.pkl",
    min_down: int = 3,
) -> dict:
    """
    Incremental change-request path: loads deduplicated state from state.pkl
    and streams ONLY kpi_late.csv (no re-reading of kpi_5min.csv).
    """
    t0 = time.perf_counter()
    if not os.path.exists(state_file):
        # Build base state once if checkpoint does not exist yet
        run_pipeline(data_dir=data_dir, num_workers=4, min_down=2, state_file=state_file, save_state=True)

    with open(state_file, "rb") as sf:
        state = pickle.load(sf)

    cell_readings = defaultdict(dict, state["cell_readings"])
    cells_meta = load_cells(os.path.join(data_dir, "cells.csv"))
    maint_by_site = load_maintenance(os.path.join(data_dir, "maintenance.csv"))

    late_rows = 0
    replaced_rows = 0
    gap_filled_rows = 0

    with open(late_file, mode="r", encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        next(reader)
        for row in reader:
            late_rows += 1
            cid = row[2]
            ts = row[1]
            seq = int(row[0])
            existing = cell_readings[cid].get(ts)
            if existing is None or seq > existing[0]:
                if existing is None:
                    gap_filled_rows += 1
                else:
                    replaced_rows += 1
                prb_val = float(row[4]) if row[4] != "" else None
                cell_readings[cid][ts] = (
                    seq,
                    int(row[3]),
                    prb_val,
                    int(row[5]),
                    int(row[6]),
                    int(row[7]),
                    int(row[8]),
                )

    res = evaluate_readings(cell_readings, cells_meta, maint_by_site, min_down=min_down)
    elapsed = time.perf_counter() - t0
    out = build_result(late_rows, [res], cells_meta, 1, elapsed, min_down, mode="incremental_late_merge")
    out["incremental_stats"] = {
        "late_rows_streamed": late_rows,
        "gap_filled_rows": gap_filled_rows,
        "replaced_rows": replaced_rows,
    }
    return out


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="NOC 5-min KPI Streaming Pipeline")
    parser.add_argument("--data-dir", default="data", help="Directory containing CSV files")
    parser.add_argument("--workers", type=int, default=4, help="Number of worker processes")
    parser.add_argument("--out", default="output.json", help="Output JSON file path")
    parser.add_argument("--min-down", type=int, default=2, help="Consecutive down intervals required for an incident")
    parser.add_argument("--state-file", default="state.pkl", help="Checkpoint file path for incremental updates")
    parser.add_argument("--save-state", action="store_true", help="Save deduplicated reading state checkpoint")
    parser.add_argument("--late-file", default=None, help="Path to late CSV (streams only late rows without re-reading kpi_5min.csv)")
    args = parser.parse_args()

    if args.late_file:
        result = apply_late_incremental(
            data_dir=args.data_dir,
            late_file=args.late_file,
            state_file=args.state_file,
            min_down=args.min_down,
        )
    else:
        result = run_pipeline(
            data_dir=args.data_dir,
            num_workers=args.workers,
            min_down=args.min_down,
            state_file=args.state_file,
            save_state=args.save_state,
        )

    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(result, f, indent=2)

    m = result["metrics"]
    b = result["benchmark"]
    print(f"Mode: {result['mode']} | Workers: {b['workers']} | Elapsed: {b['elapsed_sec']}s | Throughput: {b['rows_per_sec']:,.1f} rows/sec")
    if "incremental_stats" in result:
        inc = result["incremental_stats"]
        print(f"Late rows streamed: {inc['late_rows_streamed']} (Gaps filled: {inc['gap_filled_rows']}, Replaced: {inc['replaced_rows']})")
    print(f"A1 Clean readings:      {m['clean_readings']}")
    print(f"A2 Total traffic (GB):  {m['total_traffic_gb']}")
    print(f"A3 Unplanned incidents: {m['unplanned_incidents']} (Planned: {m['planned_incidents']})")
    print(f"A4 Mean PRB (%):        {m['mean_prb_pct']}")
    print(f"A5 Sleeping cells:      {', '.join(s['cell_id'] for s in result['sleeping_cells'])}")
    if args.late_file:
        print(f"A6 Traffic after CR (GB):     {m['total_traffic_gb']}")
        print(f"A7 Unplanned after CR:        {m['unplanned_incidents']} (Planned: {m['planned_incidents']})")