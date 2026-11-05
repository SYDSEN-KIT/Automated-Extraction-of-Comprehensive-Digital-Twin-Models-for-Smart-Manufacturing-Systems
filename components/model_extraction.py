import os
MODEL_EXTRACTION_PROCESS_OFF_VERSION = "PROCESS_EVENT_LOG_OFF_ATOMIC_BATCH_V9_2026_07_03"
print(f"[model_extraction] process-off version: {MODEL_EXTRACTION_PROCESS_OFF_VERSION}")
import re
import pandas as pd
import graphviz
from collections import defaultdict, Counter
from collections import Counter
from IPython.display import Image, display
import scipy.stats as st
import re
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
from collections import Counter
import xml.dom.minidom as md
import xml.etree.ElementTree as ET
from itertools import chain
from io import StringIO
import json
import csv
from pathlib import Path
from graphviz import Digraph
from subprocess import CalledProcessError
from normalize_EventLog import normalize_event_log

INPUT_DIR = Path("Event Logs")
OUTPUT_DIR = Path("Event Log Transformed")

INPUT_PATH = Path("Event Log.csv")
OUTPUT_PATH = OUTPUT_DIR / "Event Log - transformed.csv"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


def _list_event_logs(input_dir: Path):
    if not input_dir.exists():
        return []
    files = [p for p in input_dir.iterdir() if p.is_file() and p.suffix.lower() == ".csv"]
    return sorted(files, key=lambda p: p.name.lower())


def _transform_one(src: Path, dst: Path):
    normalize_event_log(src, dst, sep=";")

event_log_files = _list_event_logs(INPUT_DIR)

# If the folder doesn't exist or is empty, fall back to the legacy single file
if not event_log_files and INPUT_PATH.exists():
    event_log_files = [INPUT_PATH]

TRANSFORMED_FILES = []

for i, _src in enumerate(event_log_files):
    # Write per-log transformed file into OUTPUT_DIR
    _dst = OUTPUT_DIR / f"{_src.stem} - transformed.csv"
    _transform_one(_src, _dst)
    print(f'Done. Wrote: "{_dst}"')
    TRANSFORMED_FILES.append(_dst)

# For downstream steps that expect a single transformed path, keep behavior:
# - define LAST_TRANSFORMED_PATH as the last transformed file in OUTPUT_DIR
# - also write/overwrite the legacy OUTPUT_PATH ("Event Log - transformed.csv") with that last transformed content
if TRANSFORMED_FILES:
    LAST_TRANSFORMED_PATH = TRANSFORMED_FILES[-1]
    try:
        # Copy last transformed to the legacy path used later in the script
        Path(OUTPUT_PATH).write_text(Path(LAST_TRANSFORMED_PATH).read_text(encoding="utf-8"), encoding="utf-8")
    except Exception:
        # Fallback: re-transform directly to OUTPUT_PATH if copy fails for any reason
        _transform_one(event_log_files[-1], Path(OUTPUT_PATH))
    print(f'Done. Wrote: "{OUTPUT_PATH}"')
else:
    LAST_TRANSFORMED_PATH = OUTPUT_PATH


def load_runs(path, sep=";"):
    # 1) Slurp raw lines
    with open(path, "r", encoding="utf-8") as f:
        lines = f.readlines()

    # 2) Detect header‐lines by matching the exact first line
    header = lines[0]
    run_starts = [i for i, line in enumerate(lines) if line.strip() == header.strip()]
    run_starts.append(len(lines))  # sentinel for the end

    runs = {}
    for run_idx in range(len(run_starts) - 1):
        start = run_starts[run_idx]
        end = run_starts[run_idx + 1]
        chunk = "".join(lines[start:end])  # includes header + rows
        df_run = pd.read_csv(StringIO(chunk), sep=sep)
        # parse timestamps
        df_run["Time_Stamp"] = pd.to_datetime(
            df_run["Time_Stamp"],
            format="%d-%m-%Y %H:%M:%S:%f",
            dayfirst=True,
            errors="coerce"  # drop any bad header‐rows that snuck in
        )
        df_run.dropna(subset=["Time_Stamp"], inplace=True)
        df_run.sort_values(["ID", "Time_Stamp"], inplace=True)
        df_run.reset_index(drop=True, inplace=True)
        runs[run_idx + 1] = df_run

    return runs


# usage:
def load_all_transformed_runs(paths):
    """
    Load all transformed event logs as separate runs.
    This keeps the extraction data-driven and prevents one file from overwriting the others.
    """
    all_runs = {}
    next_run_id = 1

    for path in paths:
        sub_runs = load_runs(path)

        for _, df_run in sub_runs.items():
            df_run = df_run.copy()

            # Keep case IDs unique across different event-log files.
            # This prevents case ID 221 in file 1 and case ID 221 in file 2
            # from being treated as the same case.
            source_name = Path(path).stem
            df_run["Source_Log"] = source_name
            df_run["ID"] = source_name + "::" + df_run["ID"].astype(str)

            all_runs[next_run_id] = df_run
            next_run_id += 1

    return all_runs


if TRANSFORMED_FILES:
    run_lib = load_all_transformed_runs(TRANSFORMED_FILES)
else:
    run_lib = load_runs(OUTPUT_PATH)


# ==============================================================================
# PARALLEL EXECUTION DETECTION (before case filtering!)
# ==============================================================================
def detect_activity_execution_modes(run_lib):
    """
    Classify each timed activity into one of three execution modes:

      sequential:
        no overlap between activity intervals

      batch_same_interval:
        multiple case IDs have exactly the same Begin and End timestamp
        for the same activity. This means one physical batch operation
        moves several tokens together.

      parallel_timing:
        intervals overlap but do not have exactly the same start/end times.
        This represents true overlapping processing, e.g. conveyor/continuous flow.
    """
    from collections import defaultdict, Counter

    intervals_by_event = defaultdict(list)
    is_timed_map = {}
    immediate_events_all = set()
    timed_events_all = set()

    for run_id, df_run in run_lib.items():
        if df_run.empty:
            continue

        df_temp = df_run.copy()

        if "Base_Event" not in df_temp.columns:
            df_temp["Base_Event"] = (
                df_temp["Event"]
                .astype(str)
                .str.replace(r" (Begin|End)$", "", regex=True)
            )

        df_temp = df_temp.sort_values(["ID", "Time_Stamp"])

        open_begins = {}

        for _, row in df_temp.iterrows():
            event = str(row["Event"]).strip()
            base_event = str(row["Base_Event"]).strip()
            case_id = row["ID"]
            ts = row["Time_Stamp"]

            if pd.isna(ts):
                continue

            if event.endswith(" Begin"):
                open_begins[(case_id, base_event)] = ts
                timed_events_all.add(base_event)

            elif event.endswith(" End"):
                key = (case_id, base_event)
                if key in open_begins:
                    start_ts = open_begins.pop(key)
                    intervals_by_event[base_event].append({
                        "run_id": run_id,
                        "case_id": case_id,
                        "start": start_ts,
                        "end": ts,
                    })
                    timed_events_all.add(base_event)

            else:
                immediate_events_all.add(base_event)

    immediate_events_all = immediate_events_all - timed_events_all

    for ev in timed_events_all:
        is_timed_map[ev] = True

    for ev in immediate_events_all:
        is_timed_map[ev] = False

    def _sweep_max(intervals):
        sweep = []

        for item in intervals:
            sweep.append((item["start"], 1, item["case_id"]))
            sweep.append((item["end"], 0, item["case_id"]))

        # End before Begin at the same timestamp
        sweep.sort(key=lambda x: (x[0], x[1]))

        active = set()
        max_active = 0

        for ts, typ, case_id in sweep:
            if typ == 1:
                active.add(case_id)
                max_active = max(max_active, len(active))
            else:
                active.discard(case_id)

        return max_active

    def _has_staggered_overlap(intervals):
        """
        True if intervals overlap but are not exactly the same interval.
        This is the actual parallel_timing case.
        """
        intervals = sorted(intervals, key=lambda x: (x["start"], x["end"]))

        for i in range(len(intervals)):
            a = intervals[i]

            for j in range(i + 1, len(intervals)):
                b = intervals[j]

                # no further overlap possible
                if b["start"] >= a["end"]:
                    break

                overlap = a["start"] < b["end"] and b["start"] < a["end"]
                same_interval = a["start"] == b["start"] and a["end"] == b["end"]

                if overlap and not same_interval:
                    return True

        return False

    execution_mode_map = {}
    batch_multiplicity_map = {}
    max_parallel_map = {}
    parallel_timing_map = {}
    parallel_observed_map = {}

    for event, intervals in intervals_by_event.items():
        if not intervals:
            execution_mode_map[event] = "sequential"
            max_parallel_map[event] = 1
            parallel_timing_map[event] = False
            parallel_observed_map[event] = False
            continue

        # ------------------------------------------------------------
        # Max overlap must be computed inside each run separately.
        # Different event-log files / simulation runs are independent replications,
        # not parallel machines.
        # ------------------------------------------------------------
        intervals_by_run = defaultdict(list)
        for item in intervals:
            intervals_by_run[item.get("run_id", 0)].append(item)

        max_parallel_map[event] = max(
            (int(_sweep_max(run_intervals)) for run_intervals in intervals_by_run.values() if run_intervals),
            default=1
        )

        # exact same Begin/End groups, still separated by run_id
        same_interval_groups = defaultdict(list)

        for item in intervals:
            same_interval_groups[
                (item.get("run_id", 0), item["start"], item["end"])
            ].append(item["case_id"])

        # ------------------------------------------------------------
        # Robust batch detection across all observed physical intervals.
        #
        # Do not classify an activity as a batch operation because of
        # one exceptional same-time occurrence. A batch size must be
        # consistently observed across the activity's interval groups.
        # ------------------------------------------------------------
        group_sizes = [
            len(ids)
            for ids in same_interval_groups.values()
        ]

        batch_sizes = [
            size
            for size in group_sizes
            if size >= 2
        ]

        if batch_sizes:
            # Most frequently observed batch size
            candidate_batch_k = Counter(batch_sizes).most_common(1)[0][0]

            # How often this same batch size occurs among ALL physical
            # activity intervals, including ordinary single-case intervals.
            matching_batch_groups = sum(
                1 for size in group_sizes
                if size == candidate_batch_k
            )

            batch_support = (
                matching_batch_groups / len(group_sizes)
                if group_sizes else 0.0
            )

            # Require the batch behavior to be consistently observed.
            has_batch_same_interval = batch_support >= 0.80
        else:
            candidate_batch_k = 1
            batch_support = 0.0
            has_batch_same_interval = False

        # Staggered overlap must also be checked inside each run separately.
        has_staggered_overlap = any(
            _has_staggered_overlap(run_intervals)
            for run_intervals in intervals_by_run.values()
            if run_intervals
        )

        if has_staggered_overlap:
            execution_mode_map[event] = "parallel_timing"
            parallel_timing_map[event] = True
            parallel_observed_map[event] = True



        elif has_batch_same_interval:

            execution_mode_map[event] = "batch_same_interval"

            batch_k = int(candidate_batch_k)

            batch_multiplicity_map[event] = batch_k

            parallel_timing_map[event] = False

            parallel_observed_map[event] = True

            # V10 IMPORTANT:
            # batch_same_interval means one physical batch operation moves k
            # product/case tokens together. It is NOT true staggered parallel
            # execution of the same machine. Therefore the simulator must not
            # run k independent transition firings here, otherwise the physical
            # asset token is returned k times and extra idle/off tokens remain.
            #
            # Correct semantics:
            #   process arcs carry multiplicity k
            #   resource/asset arcs carry multiplicity 1
            #   the transition fires once as an atomic batch operation
            parallel_timing_map[event] = False
            parallel_observed_map[event] = True

        else:
            execution_mode_map[event] = "sequential"
            parallel_timing_map[event] = False
            parallel_observed_map[event] = False

    # Immediate events
    for event in immediate_events_all:
        execution_mode_map[event] = "immediate"
        max_parallel_map[event] = 0
        parallel_timing_map[event] = False
        parallel_observed_map[event] = False

    return (
        execution_mode_map,
        batch_multiplicity_map,
        parallel_timing_map,
        parallel_observed_map,
        max_parallel_map,
        is_timed_map,
    )


# Execute execution-mode detection on RAW data before filtering
print("\n" + "=" * 80)
print("ACTIVITY EXECUTION MODE DETECTION (on raw data before filtering)")
print("=" * 80)

(
    execution_mode_map,
    batch_multiplicity_map,
    parallel_timing_map,
    parallel_observed_map,
    max_parallel_map,
    is_timed_map,
) = detect_activity_execution_modes(run_lib)

globals()["execution_mode_map"] = execution_mode_map
globals()["batch_multiplicity_map"] = batch_multiplicity_map
globals()["parallel_timing_map"] = parallel_timing_map
globals()["parallel_observed_map"] = parallel_observed_map
globals()["max_parallel_map"] = max_parallel_map
globals()["is_timed_map"] = is_timed_map

print("\nACTIVITY EXECUTION MODES:")
for ev, mode in sorted(execution_mode_map.items()):
    if is_timed_map.get(ev, False):
        extra = f", max_parallel={max_parallel_map.get(ev, 1)}"
        if mode == "batch_same_interval":
            extra += f", batch_multiplicity={batch_multiplicity_map.get(ev, 1)}"
        print(f"  • {ev}: {mode}{extra}")
    else:
        print(f"  • {ev}: immediate")

# Summary statistics
timed_events = [e for e, t in is_timed_map.items() if t]
immediate_events = [e for e, t in is_timed_map.items() if not t]
parallel_timed = [e for e in timed_events if parallel_observed_map.get(e, False)]
sequential_timed = [e for e in timed_events if not parallel_observed_map.get(e, False)]

print("-" * 80)
print(f"Total: {len(is_timed_map)} events analyzed")
print(f"  TIMED events (Begin/End pairs): {len(timed_events)}")
print(f"    - {len(parallel_timed)} with parallel execution")
print(f"    - {len(sequential_timed)} sequential only (single resource)")
print(f"  IMMEDIATE events (instantaneous): {len(immediate_events)}")

if parallel_timed:
    print("\nTIMED events with parallel execution (multiple instances can run simultaneously):")
    for e in sorted(parallel_timed, key=lambda x: -max_parallel_map.get(x, 0)):
        print(f"  • {e} (max {max_parallel_map[e]} simultaneous)")

if sequential_timed:
    print("\nTIMED events with NO parallelism (single resource / bottleneck):")
    for e in sorted(sequential_timed):
        print(f"  • {e}")

print("=" * 80 + "\n")

# ==============================================================================
# END PARALLEL DETECTION
# ==============================================================================

print(f"Loaded {len(run_lib)} runs.")
for run_no, df_run in run_lib.items():
    print(f"Run {run_no}: {len(df_run)} events, {df_run.ID.nunique()} cases")

clean_run_lib = {}
total_bad_cases = 0

for run_no, df_run in run_lib.items():
    # (A) keep only cases that ended in one of the configured final events
    final_events = globals().get("FINAL_EVENTS", ["DiscardedBarrel", "Completed"])
    if isinstance(final_events, str):
        final_events = [final_events]

    ev = df_run["Event"].astype(str).str.strip()
    mask_final = pd.Series(False, index=df_run.index)

    for fe in final_events:
        fe = str(fe).strip()
        if not fe:
            continue
        mask_final |= (ev == fe) | ev.str.startswith(fe)

    valid_ids = df_run.loc[mask_final, "ID"].unique()
    df1 = df_run[df_run["ID"].isin(valid_ids)].copy()

    # (B) find cases with mismatched Begin/End
    bad_ids = set()
    bad_case_reasons = {}

    for case_id, grp in df1.groupby("ID"):
        begins = (
            grp.loc[grp["Event"].str.endswith(" Begin"), "Event"]
            .str.replace(" Begin", "", regex=False)
            .value_counts()
        )

        ends = (
            grp.loc[grp["Event"].str.endswith(" End"), "Event"]
            .str.replace(" End", "", regex=False)
            .value_counts()
        )

        mismatches = []

        for evt in sorted(set(begins.index) | set(ends.index)):
            b = int(begins.get(evt, 0))
            e = int(ends.get(evt, 0))

            if b != e:
                mismatches.append((evt, b, e))

        if mismatches:
            bad_ids.add(case_id)
            bad_case_reasons[case_id] = mismatches

    if bad_case_reasons:
        print("\n=== BAD CASES REMOVED: unmatched Begin/End ===")
        for cid, reasons in bad_case_reasons.items():
            print(f"Case {cid}:")
            for evt, b, e in reasons:
                print(f"  - {evt}: Begin={b}, End={e}")

    # (C) drop bad cases
    df_clean = df1[~df1["ID"].isin(bad_ids)].reset_index(drop=True)

    if "Base_Event" not in df_clean.columns:
        df_clean["Base_Event"] = (
            df_clean["Event"]
            .astype(str)
            .str.replace(r" (Begin|End)$", "", regex=True)
        )

    total_bad_cases += len(bad_ids)

    print(f"Run {run_no}: → {df_clean['ID'].nunique()} cases remain")
    clean_run_lib[run_no] = df_clean


# Use ALL cleaned event logs downstream, not only the last one.
if clean_run_lib:
    df = pd.concat(clean_run_lib.values(), ignore_index=True)
else:
    df = pd.DataFrame()

print("Dropped {} cases with unmatched Begin/End".format(total_bad_cases))


# Extract control-flow traces from ALL cleaned runs
# Keep Begin rows as activity occurrences.
# Drop End rows from the control-flow trace, but keep them in df/clean_run_lib
# for duration estimation, parallel-block detection, and multidimensional calculations.

def _base_event(ev):
    return re.sub(r" (Begin|End)$", "", str(ev).strip())


def _phase(ev):
    m = re.search(r" (Begin|End)$", str(ev).strip())
    return m.group(1) if m else ""


def deduplicate_consecutive(events):
    return [e for i, e in enumerate(events) if i == 0 or e != events[i - 1]]


trace_frames = []

for run_no, df_run in clean_run_lib.items():
    d = df_run.copy()

    d["Base_Event"] = d["Event"].astype(str).apply(_base_event)
    d["Phase"] = d["Event"].astype(str).apply(_phase)

    # For structure extraction:
    # - keep Begin rows
    # - keep immediate rows with no Begin/End suffix
    # - drop End rows
    d_trace = d[d["Phase"] != "End"].copy()

    trace_frames.append(d_trace)

    # Keep Base_Event and Phase in clean_run_lib for downstream code
    clean_run_lib[run_no] = d

if trace_frames:
    df_trace = pd.concat(trace_frames, ignore_index=True)
else:
    df_trace = pd.DataFrame(columns=list(df.columns) + ["Base_Event", "Phase"])

trace_per_case = (
    df_trace
    .sort_values(["ID", "Time_Stamp"])
    .groupby("ID")["Base_Event"]
    .apply(list)
    .apply(deduplicate_consecutive)
)

merged_traces_weighted = [tuple(t) for t in trace_per_case.tolist()]
merged_traces = set(merged_traces_weighted)

def _initial_buffer_tokens_for(first_event):
    """
    Estimate the initial buffer marking from the number of valid event-log cases.

    If multiple event logs are loaded, each event log is treated as one run.
    The default policy is max cases per run, not total cases across all runs.
    """

    # Optional manual override from main.py:
    # INITIAL_BUFFER_TOKENS = 3
    # or
    # INITIAL_BUFFER_TOKENS = {"Dispensing liquid components": 3}
    override = globals().get("INITIAL_BUFFER_TOKENS", None)

    if isinstance(override, dict):
        if first_event in override:
            return max(1, int(override[first_event]))

    elif override is not None:
        return max(1, int(override))

    counts_per_run = []

    crl = globals().get("clean_run_lib", {}) or {}

    for run_id, d0 in crl.items():
        if d0 is None or getattr(d0, "empty", True):
            continue

        d = d0.copy()

        if "Base_Event" not in d.columns:
            d["Base_Event"] = (
                d["Event"]
                .astype(str)
                .str.replace(r" (Begin|End)$", "", regex=True)
            )

        if "Phase" not in d.columns:
            d["Phase"] = (
                d["Event"]
                .astype(str)
                .str.extract(r" (Begin|End)$", expand=False)
                .fillna("")
            )

        # Use Begin rows and immediate rows only, same as trace extraction.
        d_trace = d[d["Phase"].astype(str).ne("End")].copy()

        if d_trace.empty:
            continue

        traces = (
            d_trace
            .sort_values(["ID", "Time_Stamp"])
            .groupby("ID")["Base_Event"]
            .apply(list)
            .apply(deduplicate_consecutive)
        )

        count = 0

        for seq in traces.tolist():
            if seq and str(seq[0]).strip() == str(first_event).strip():
                count += 1

        if count > 0:
            counts_per_run.append(int(count))

    if counts_per_run:
        policy = str(globals().get("INITIAL_BUFFER_TOKEN_POLICY", "max")).lower()

        if policy == "mode":
            return max(1, int(Counter(counts_per_run).most_common(1)[0][0]))

        # Default: max observed number of cases in one run.
        return max(1, int(max(counts_per_run)))

    # Fallback: use total cleaned cases if run-level counting failed.
    try:
        if "df" in globals() and isinstance(df, pd.DataFrame) and "ID" in df.columns:
            n = int(df["ID"].nunique())
            if n > 0:
                return n
    except Exception:
        pass

    return 1

# Debug: check whether immediate XOR decisions survived cleaning
all_trace_events = {ev for tr in merged_traces_weighted for ev in tr}

print("\n=== Immediate XOR decision check ===")
for ev in ["NIR Check Accepted", "NIR Check Rejected"]:
    print(f"{ev}: {'FOUND' if ev in all_trace_events else 'MISSING'}")

print("\n--- Control-flow traces used for PN extraction ---")
for i, trace in enumerate(sorted(merged_traces), 1):
    print(f"Trace {i}: {trace}")


# ============================================================
# OPTIONAL INITIAL BUFFER SUPPORT
# Example in main.py:
#     FIRST_EVENTS = [""]
#     Buffer_to_FIRST_EVENT = ["Dispensing liquid components"]
# ============================================================

def _configured_start_buffer_targets():
    raw = globals().get("Buffer_to_FIRST_EVENT", None)

    if raw is None:
        raw = globals().get("BUFFER_TO_FIRST_EVENT", [])

    if isinstance(raw, str):
        raw = [raw]

    return [str(x).strip() for x in raw if str(x).strip()]


def _next_p_index_from_map_local(p_label2var):
    nxt = 1
    for v in p_label2var.values():
        m = re.match(r"p(\d+)$", str(v))
        if m:
            nxt = max(nxt, int(m.group(1)) + 1)
    return nxt


def _ensure_start_buffer_places(p_label2var, label2var):
    """
    Ensure every configured Buffer_to_FIRST_EVENT target has a p# place
    with one initial token. This function is also used later by
    control_flow_construction.py through the shared globals().
    """
    targets = _configured_start_buffer_targets()

    if not targets:
        return {}

    place_tokens = globals().get("place_tokens") or globals().get("initial_marking") or {}
    globals()["place_tokens"] = place_tokens

    next_p_idx = _next_p_index_from_map_local(p_label2var)
    created = {}

    for first_event in targets:
        if first_event not in label2var:
            print(
                f"[WARNING] Buffer_to_FIRST_EVENT target '{first_event}' "
                f"does not exist in label2var, so no start buffer was created."
            )
            continue

        buffer_label = f"Buffer_to_{first_event}"

        if buffer_label not in p_label2var:
            p_label2var[buffer_label] = f"p{next_p_idx}"
            next_p_idx += 1

        p_var = p_label2var[buffer_label]
        created[buffer_label] = p_var

        buffer_tokens = _initial_buffer_tokens_for(first_event)

        place_tokens[buffer_label] = buffer_tokens
        place_tokens[p_var] = buffer_tokens

        print(
            f"[initial buffer] {buffer_label}: "
            f"{buffer_tokens} token(s) based on event-log cases"
        )

    return created


# ============================================================
# PARALLEL BLOCK DETECTION: AND-split / AND-join
# Formal pattern name:
#   AND-split / AND-join, also called a parallel gateway with synchronization.
#
# It detects overlapping timed activities inside the SAME case ID and corrects
# false sequential edges caused by sorting Begin events.
# ============================================================

def _local_pairs(seq):
    return [(seq[i], seq[i + 1]) for i in range(len(seq) - 1)]


def _local_uniq(seq):
    seen = set()
    out = []
    for x in seq:
        if x not in seen:
            seen.add(x)
            out.append(x)
    return out


def _is_waiting_event(ev):
    return str(ev).startswith("Waiting_")


def _event_phase(ev):
    m = re.search(r" (Begin|End)$", str(ev).strip())
    return m.group(1) if m else ""


def _build_intervals_by_case(clean_run_lib):
    intervals_by_case = {}

    for run_id, df_run in clean_run_lib.items():
        d = df_run.copy()

        if "Base_Event" not in d.columns:
            d["Base_Event"] = (
                d["Event"]
                .astype(str)
                .str.replace(r" (Begin|End)$", "", regex=True)
            )

        d["Phase"] = d["Event"].astype(str).apply(_event_phase)
        d = d.sort_values(["ID", "Time_Stamp"], kind="mergesort")

        open_begins = {}
        row_order = 0

        for _, row in d.iterrows():
            case_id = row["ID"]
            ev = str(row["Base_Event"]).strip()
            ph = row["Phase"]
            ts = row["Time_Stamp"]

            if pd.isna(ts):
                continue

            # Waiting events are explicit gaps, not process branches.
            if _is_waiting_event(ev):
                continue

            key = (case_id, ev)

            if ph == "Begin":
                open_begins[key] = ts

            elif ph == "End" and key in open_begins:
                start_ts = open_begins.pop(key)
                intervals_by_case.setdefault(case_id, [])
                intervals_by_case[case_id].append({
                    "event": ev,
                    "start": start_ts,
                    "end": ts,
                    "order": row_order,
                })
                row_order += 1

    for case_id in intervals_by_case:
        intervals_by_case[case_id] = sorted(
            intervals_by_case[case_id],
            key=lambda x: (x["start"], x["end"], x["order"])
        )

    return intervals_by_case


def detect_parallel_and_blocks(clean_run_lib):
    """
    Detect same-case nested-overlap patterns.

    Example:
        A ends
        B starts
        C, D, E happen while B is still open
        B ends
        F starts after both branches finish

    Correction:
        remove B -> C
        add    A -> C
        add    B -> F

    This creates:
        A -> B -> F
        A -> C -> D -> E -> F

    F requires tokens from both branches.
    """
    intervals_by_case = _build_intervals_by_case(clean_run_lib)

    additions = set()
    removals = set()
    blocks = []

    for case_id, intervals in intervals_by_case.items():
        n = len(intervals)

        # Start from 1 because we need a split source at i - 1.
        for i in range(1, n - 1):
            outer = intervals[i]

            # Activities after outer that start before outer ends.
            overlapping_indices = [
                j for j in range(i + 1, n)
                if intervals[j]["start"] < outer["end"]
            ]

            if not overlapping_indices:
                continue

            first_nested_idx = overlapping_indices[0]
            last_nested_idx = max(overlapping_indices)

            split_source = intervals[i - 1]["event"]
            outer_branch_head = outer["event"]
            nested_branch_head = intervals[first_nested_idx]["event"]
            nested_branch_tail = intervals[last_nested_idx]["event"]

            parallel_finished_at = max(
                outer["end"],
                max(intervals[j]["end"] for j in overlapping_indices)
            )

            # First activity after all parallel work is done is the join target.
            join_idx = None
            for k in range(last_nested_idx + 1, n):
                if intervals[k]["start"] >= parallel_finished_at:
                    join_idx = k
                    break

            if join_idx is None:
                continue

            join_target = intervals[join_idx]["event"]

            removals.add((outer_branch_head, nested_branch_head))
            additions.add((split_source, nested_branch_head))
            additions.add((outer_branch_head, join_target))

            blocks.append({
                "case_id": case_id,
                "split_source": split_source,
                "branch_1": outer_branch_head,
                "branch_2_start": nested_branch_head,
                "branch_2_end": nested_branch_tail,
                "join_target": join_target,
                "remove_false_sequential": (outer_branch_head, nested_branch_head),
                "add_pairs": [
                    (split_source, nested_branch_head),
                    (outer_branch_head, join_target),
                ],
            })

    return additions, removals, blocks


PARALLEL_PAIR_ADDITIONS, PARALLEL_PAIR_REMOVALS, PARALLEL_AND_BLOCKS = detect_parallel_and_blocks(clean_run_lib)

globals()["PARALLEL_PAIR_ADDITIONS"] = PARALLEL_PAIR_ADDITIONS
globals()["PARALLEL_PAIR_REMOVALS"] = PARALLEL_PAIR_REMOVALS
globals()["PARALLEL_AND_BLOCKS"] = PARALLEL_AND_BLOCKS

print("\n=== PARALLEL AND-blocks detected ===")
if PARALLEL_AND_BLOCKS:
    for b in PARALLEL_AND_BLOCKS:
        print(
            f"Case {b['case_id']}: "
            f"{b['split_source']} splits to "
            f"{b['branch_1']} and {b['branch_2_start']}...{b['branch_2_end']}; "
            f"join at {b['join_target']}"
        )
else:
    print("(none)")


def _effective_pair_triplets_from_traces(merged_traces):
    """
    Return normal trace pairs corrected by automatic AND-split / AND-join detection.
    """
    pair_triplets = []

    for tr in sorted(merged_traces):
        seq = list(tr)

        for a, b in _local_pairs(seq):
            if (a, b) in globals().get("PARALLEL_PAIR_REMOVALS", set()):
                continue

            pair_triplets.append((a, b, f"{a}_{b}"))

    for a, b in sorted(globals().get("PARALLEL_PAIR_ADDITIONS", set())):
        pair_triplets.append((a, b, f"{a}_{b}"))

    return _local_uniq(pair_triplets)


# ---------- First Petri-net figure ----------
dot_petri = graphviz.Digraph(
    format="png",
    engine="dot",
    graph_attr={"rankdir": "LR", "concentrate": "false"},
)

unique_edges = set()
unique_places = {}

merged_traces_unique = set(merged_traces_weighted)
merged_traces = merged_traces_unique


def build_petri_net(traces):
    for u, v, place_key in _effective_pair_triplets_from_traces(traces):
        if place_key not in unique_places:
            unique_places[place_key] = f"P_{place_key}"

        p = unique_places[place_key]

        if (u, p) not in unique_edges:
            dot_petri.node(p, shape="circle", width="0.4", height="0.4", label="")
            dot_petri.node(u, shape="box")
            dot_petri.node(v, shape="box")

            unique_edges.add((u, p))
            unique_edges.add((p, v))

            dot_petri.edge(u, p)
            dot_petri.edge(p, v)


build_petri_net(merged_traces)

# Optional: show extracted asset behaviors as separate visual clusters only.
# This does not change the core process PN.
if "ASSET_BEHAVIORS" in globals() and "add_asset_behavior_clusters" in globals():
    add_asset_behavior_clusters(dot_petri, ASSET_BEHAVIORS, connect=False)

# render and display
dot_petri_path = "figs/01-inductive_petri_net_run"
dot_petri.render(dot_petri_path, cleanup=True)
display(Image(dot_petri_path + ".png"))


# Keep these variables for old downstream code/debugging
df_sorted = df.sort_values(["ID", "Time_Stamp"], kind="mergesort").copy()
unique_traces = set(merged_traces)

print("\n--- Final DataFrame with Base_Event ---")
print(df_sorted)

print("\n--- Unique traces used downstream ---")
for i, trace in enumerate(sorted(unique_traces), 1):
    print(f"Trace {i}: {trace}")

## Sort events in 𝑀𝐸𝐿 by case ID & timestamp; remove incomplete traces, utilize the cleaned log in PM, store ordered traces in the set 𝑇𝑅, define the first events list; apply the same trace-extraction procedure to each asset’s MEL.
# Unique traces for ASSET LOGS → print like: "<asset>: Trace 1: ('Idle','Active')"
# Uses the files in "Assets Logs" (next to your notebook/script).
# Keeps literal "NA" values.
LOG_FOLDER = "Assets Logs"


def load_asset_logs(folder=LOG_FOLDER):
    frames = {}
    if not os.path.isdir(folder):
        print(f"[model_extraction] No asset log folder found: {folder}")
        return frames
    for fn in os.listdir(folder):
        if not fn.lower().endswith(".csv"):
            continue
        path = os.path.join(folder, fn)
        df = pd.read_csv(path, sep=";", dtype=str, na_filter=False)

        # normalize a few header variants
        ren = {}
        for c in df.columns:
            k = c.lower().replace(" ", "").replace("_", "")
            if k == "timestamp":
                ren[c] = "Time_Stamp"
            elif k == "event":
                ren[c] = "Event"
        if ren:
            df = df.rename(columns=ren)

        key = re.sub(r'^\d+[\.\-_ ]*', '', fn, flags=re.I)
        key = key.replace('event_log_', '').replace('.csv', '').strip().lower()
        key = re.sub(r'[^a-z0-9]+', '_', key).strip('_')
        frames[key] = df
    return frames


def to_dt(s):
    if pd.api.types.is_datetime64_any_dtype(s): return s
    return pd.to_datetime(s, format="%d-%m-%Y %H:%M:%S:%f", dayfirst=True, errors="coerce")


def asset_lifecycle_trace(df):
    # Expect Time_Stamp + Event; compute state sequence for the whole asset
    if "Time_Stamp" not in df.columns or "Event" not in df.columns:
        return tuple()

    d = df[["Time_Stamp", "Event"]].copy()
    d["Time_Stamp"] = to_dt(d["Time_Stamp"])
    d = d.dropna(subset=["Time_Stamp"]).sort_values("Time_Stamp")

    # Base event without trailing " Begin"/" End"
    base = d["Event"].astype(str).str.replace(r" (Begin|End)$", "", regex=True)

    # Keep only Idle/Active for asset logs
    base = base[base.isin(["Idle", "Active"])].tolist()
    if not base:
        return tuple()

    # Remove consecutive duplicates
    seq = [e for i, e in enumerate(base) if i == 0 or e != base[i - 1]]

    # Collapse to order-of-first-appearance (so you'll get ('Idle','Active') if both appear)
    ordered, seen = [], set()
    for e in seq:
        if e not in seen:
            ordered.append(e);
            seen.add(e)
    return tuple(ordered)


# ---- run ----
asset_dataframes = load_asset_logs()
asset_traces = {name: asset_lifecycle_trace(df) for name, df in asset_dataframes.items()}

for name in sorted(asset_traces):
    print(f"{name}: Trace 1: {asset_traces[name]}")

# ✅ Keep names → traces (drop empties); this is what you'll pass next
Asset_merged_traces = {
    name: trace for name, trace in asset_traces.items() if trace  # keep only non-empty traces
}

# (optional) quick view
print("\n--- Asset_merged_traces ---")
for name, trace in sorted(Asset_merged_traces.items()):
    print(f"{name}: Trace 1: {trace}")

# (optional) if you also want the set of unique states across all assets:
merged_asset_events = {e for trace in Asset_merged_traces.values() for e in trace}
# For every trace 𝑡∈𝑇𝑅, for every pair of consecutive events mapped to transitions (𝑇𝑖,𝑇𝑖+1): create a place P and add the arcs 𝑇𝑖→𝑃𝑖_𝑡𝑜_𝑖+1→𝑇𝑖+1.
PATH = OUTPUT_PATH

# 1) Load, preserving literal "NA"
df = pd.read_csv(PATH, sep=";", dtype=str, na_filter=False)

# 2) Parse timestamp for sorting (do not drop unparseable yet)
df["_ts"] = pd.to_datetime(
    df["Time_Stamp"],
    format="%d-%m-%Y %H:%M:%S:%f",
    dayfirst=True,
    errors="coerce"
)

# 3) Derive State from the Event suffix
df["State"] = (
    df["Event"]
    .astype(str)
    .str.extract(r"(Begin|End)$", expand=False)
    .map({"Begin": "Active", "End": "Idle"})
)

# 4) Build one internal Asset column from Asset / Asset1 / Asset2 / ...
#    This keeps the input event log wide, but makes the old downstream logic work.
_MISSING_ASSET_VALUES = {"", "NA", "N/A", "NAN", "NONE", "NULL", "-"}


def _asset_col_sort_key(col):
    s = str(col).strip()
    if s == "Asset":
        return 1
    m = re.fullmatch(r"Asset(\d+)", s, flags=re.IGNORECASE)
    if m:
        return int(m.group(1))
    return 10**9


def _asset_columns(frame):
    """
    Detect asset columns in both formats:
      - old: Asset
      - new: Asset1, Asset2, ..., AssetN
    """
    cols = []
    for c in frame.columns:
        s = str(c).strip()
        if s == "Asset":
            cols.append(c)
            continue
        if re.fullmatch(r"Asset\d+", s, flags=re.IGNORECASE):
            cols.append(c)
    return sorted(cols, key=_asset_col_sort_key)


def _is_real_asset_value(value):
    if value is None:
        return False
    try:
        if pd.isna(value):
            return False
    except Exception:
        pass
    s = str(value).strip()
    return bool(s) and s.upper() not in _MISSING_ASSET_VALUES


def _event_log_to_asset_long(frame, asset_cols):
    """
    Convert wide Asset1..AssetN columns to a long internal table:
      ID, Asset, Event, _ts, State, Event_Base

    This is internal only. It does NOT duplicate the process trace.
    It only lets resource/asset logic see every asset separately.
    """
    if not asset_cols:
        return pd.DataFrame(
            columns=["ID", "Asset", "Event", "_ts", "State", "Event_Base"]
        )

    parts = []
    valid_state = frame["State"].notna()

    for asset_col in asset_cols:
        tmp = frame.loc[
            valid_state,
            ["ID", "Event", "_ts", "State", asset_col]
        ].copy()
        tmp = tmp.rename(columns={asset_col: "Asset"})
        tmp["Asset"] = tmp["Asset"].astype(str).str.strip()
        tmp = tmp[tmp["Asset"].apply(_is_real_asset_value)]

        if tmp.empty:
            continue

        tmp["Event_Base"] = tmp["Event"].astype(str).str.replace(
            r" (Begin|End)$", "", regex=True
        )
        parts.append(tmp[["ID", "Asset", "Event", "_ts", "State", "Event_Base"]])

    if not parts:
        return pd.DataFrame(
            columns=["ID", "Asset", "Event", "_ts", "State", "Event_Base"]
        )

    return pd.concat(parts, ignore_index=True)


asset_cols_for_log = _asset_columns(df)
print(f"\nDetected asset columns: {asset_cols_for_log}")

df2 = _event_log_to_asset_long(df, asset_cols_for_log)

# 5) UNIQUE per ID: drop exact duplicates (ID, Asset, State, Event), keep earliest
if not df2.empty:
    df2 = df2.sort_values(["ID", "_ts", "Asset", "Event"], kind="mergesort")
    df_unique = df2.drop_duplicates(
        subset=["ID", "Asset", "State", "Event"],
        keep="first"
    ).copy()
else:
    df_unique = pd.DataFrame(columns=["ID", "Asset", "State", "Event", "Event_Base", "_ts"])

# 6) Number rows per ID starting from 1
if not df_unique.empty:
    df_unique["#"] = df_unique.groupby("ID").cumcount() + 1
else:
    df_unique["#"] = []

# 7) Final per-ID table
combined_unique_by_id = df_unique[["ID", "#", "Asset", "State", "Event"]].reset_index(drop=True)

# 8) Also prepare a dict of tables per ID
tables_by_id_unique = {
    id_val: sub_df[["#", "Asset", "State", "Event"]].reset_index(drop=True)
    for id_val, sub_df in combined_unique_by_id.groupby("ID", sort=False)
}

# 9) GLOBAL unique (across all IDs): first occurrence by time
if not df2.empty:
    glob = df2.drop_duplicates(subset=["Asset", "State", "Event_Base"], keep="first")
    global_unique_table = (
        glob.sort_values("_ts")[["Asset", "State", "Event_Base"]]
        .rename(columns={"Event_Base": "Event"})
        .reset_index(drop=True)
    )
else:
    global_unique_table = pd.DataFrame(columns=["Asset", "State", "Event"])

global_unique_table.insert(0, "#", range(1, len(global_unique_table) + 1))

print("\n=== GLOBAL UNIQUE (across all IDs) ===")
print(global_unique_table.to_string(index=False))


def _unique_by_first_seen(seq):
    seen, out = set(), []
    for x in seq:
        if x not in seen:
            seen.add(x)
            out.append(x)
    return out


def _flatten_events_first_seen(traces):
    flat = []
    for tr in sorted(traces):  # deterministic for sets
        flat.extend(tr)
    return _unique_by_first_seen(flat)


# ---------- collect labels ----------
# (1) Process-event labels
# Keep the original core PN logic: process events first, asset readiness second.
event_labels = _flatten_events_first_seen(merged_traces)

# (2) Asset "_ready" labels, using FULL asset names.
# Do not use asset-behavior states here. XOR / FALSE-AND must only see the core process/resource net.
assets_in_order = [
    str(a).strip()
    for a in global_unique_table["Asset"].drop_duplicates().tolist()
]


# ---------- Asset resource policy from extracted asset-behavior logs ----------
# If the real asset log has an idle/ready/standby/available state, keep the
# existing idle -> ready -> ready-buffer -> process logic.
# If the real asset log has no such state but has an "off" state, use that
# state itself as the capacity place: off -> process event -> off.  This avoids
# creating artificial *_idle and *_ready nodes for off/on equipment.
_ASSET_AVAILABLE_STATE_WORDS = {
    str(x).strip().lower()
    for x in globals().get("ASSET_AVAILABLE_STATES", ["Idle", "Ready", "Standby", "Available"])
}
_ASSET_OFF_STATE_WORDS = {
    str(x).strip().lower()
    for x in globals().get("ASSET_OFF_STATES", ["off"])
}


def _asset_norm_name(x):
    s = re.sub(r"[^a-z0-9]", "", str(x).lower())
    # Common suffix in INNO equipment asset logs.  Removing it lets
    # Dispensing_cabinet match Dispensing Cabinet Eqpt when needed.
    for suffix in ("equipment", "equip", "eqpt"):
        if s.endswith(suffix):
            s = s[:-len(suffix)]
    return s


def _asset_behavior_model_for_asset(asset):
    behaviors = globals().get("ASSET_BEHAVIORS", {}) or {}
    target = _asset_norm_name(asset)

    for raw_asset, model in behaviors.items():
        candidates = [raw_asset]
        try:
            candidates.extend(model.get("aliases", []) or [])
        except Exception:
            pass
        if any(_asset_norm_name(c) == target for c in candidates):
            return model

    return None


def _asset_behavior_states(asset):
    model = _asset_behavior_model_for_asset(asset)
    if not model:
        return []
    try:
        states = [str(st).strip() for st in model.get("states", []) if str(st).strip()]
    except Exception:
        states = []

    # Prefer chronological state order from intervals when available.
    try:
        intervals = model.get("intervals", None)
        if isinstance(intervals, pd.DataFrame) and not intervals.empty and "State" in intervals.columns:
            ordered = intervals.copy()
            if "Start" in ordered.columns and ordered["Start"].notna().any():
                ordered = ordered.sort_values("Start", kind="mergesort")
            chronological = []
            for st in ordered["State"].dropna().astype(str).tolist():
                st = st.strip()
                if st and st not in chronological:
                    chronological.append(st)
            for st in states:
                if st not in chronological:
                    chronological.append(st)
            if chronological:
                return chronological
    except Exception:
        pass

    return states


def _asset_state_norm(x):
    return str(x).strip().lower()


def _asset_state_is_available_label(state):
    """True for exact available labels and prefixed labels such as 'AGV1 Idle'."""
    s = _asset_state_norm(state)
    words = s.split()
    return s in _ASSET_AVAILABLE_STATE_WORDS or (bool(words) and words[-1] in _ASSET_AVAILABLE_STATE_WORDS)


def _asset_state_is_off_label(state):
    """True for exact off labels and prefixed labels such as 'Machine Off'."""
    s = _asset_state_norm(state)
    words = s.split()
    return s in _ASSET_OFF_STATE_WORDS or (bool(words) and words[-1] in _ASSET_OFF_STATE_WORDS)


def _asset_state_place_label(asset, state):
    safe_state = re.sub(r"[^A-Za-z0-9_]+", "_", str(state).strip()).strip("_")
    return f"{asset}_{safe_state}"


def _asset_initial_state(asset):
    """First real state observed in the asset log, e.g. off before idle."""
    states = _asset_behavior_states(asset)
    return states[0] if states else None


def _asset_available_state(asset):
    for st in _asset_behavior_states(asset):
        if _asset_state_is_available_label(st):
            return st
    return None


def _asset_has_real_idle_state(asset):
    states = _asset_behavior_states(asset)
    if not states:
        # No behavior log: keep the old abstraction.
        return True
    return _asset_available_state(asset) is not None


def _asset_direct_available_state(asset):
    """Return the real available/off state used directly as the resource place.

    None means: use the old *_idle + *_ready abstraction.
    """
    states = _asset_behavior_states(asset)
    if not states or _asset_has_real_idle_state(asset):
        return None

    # Prefer an explicit off state. If a no-idle behavior has no off state,
    # use the first observed state deterministically as the resource place.
    for s0 in states:
        if _asset_state_norm(s0) in _ASSET_OFF_STATE_WORDS:
            return str(s0).strip()
    return str(states[0]).strip() if states else None


def _asset_uses_ready_transition(asset):
    return _asset_direct_available_state(asset) is None


def _asset_resource_place_label(asset):
    direct_state = _asset_direct_available_state(asset)
    if direct_state is not None:
        return _asset_state_place_label(asset, direct_state)
    return f"{asset}_idle"



def _asset_process_window_for_ts(ts):
    ts = pd.to_datetime(ts, errors="coerce")
    if pd.isna(ts):
        return None

    crl = globals().get("clean_run_lib", {}) or {}
    windows = []

    for run_id, d0 in crl.items():
        if d0 is None or getattr(d0, "empty", True) or "Time_Stamp" not in d0.columns:
            continue
        d = d0.copy()
        d["_asset_tok_ts"] = pd.to_datetime(d["Time_Stamp"], errors="coerce")
        d = d.dropna(subset=["_asset_tok_ts"])
        if d.empty:
            continue
        windows.append({
            "start": d["_asset_tok_ts"].min(),
            "end": d["_asset_tok_ts"].max(),
        })

    if not windows:
        return None

    for w in windows:
        if w["start"] <= ts <= w["end"]:
            return w

    same_day = [w for w in windows if w["start"].date() == ts.date()]
    candidates = same_day if same_day else windows

    def _dist(w):
        return min(
            abs((ts - w["start"]).total_seconds()),
            abs((ts - w["end"]).total_seconds()),
        )

    return min(candidates, key=_dist)


def _asset_first_state_start(asset):
    model = _asset_behavior_model_for_asset(asset)
    if not model:
        return pd.NaT

    intervals = model.get("intervals", None)
    if not isinstance(intervals, pd.DataFrame) or intervals.empty:
        return pd.NaT

    d = intervals.copy()
    if "Start" not in d.columns or "State" not in d.columns:
        return pd.NaT

    d["Start"] = pd.to_datetime(d["Start"], errors="coerce")
    d = d.dropna(subset=["Start"])
    if d.empty:
        return pd.NaT

    if "Run_ID" not in d.columns:
        d["Run_ID"] = 0
    if "Interval_Order" not in d.columns:
        d["Interval_Order"] = range(len(d))

    d = d.sort_values(["Run_ID", "Start", "Interval_Order"], kind="mergesort")
    return d.iloc[0]["Start"]


def _asset_starts_after_process_start(asset):
    """
    True when the asset's first observed non-Off state starts after the main
    process window has already started.

    In this case the idle place must start with zero tokens. The Off place and
    process-triggered Off -> available gate are added later in
    control_flow_construction.py.
    """
    initial_state = _asset_initial_state(asset)
    if not initial_state or _asset_state_is_off_label(initial_state):
        return False

    first_start = _asset_first_state_start(asset)
    if pd.isna(first_start):
        return False

    win = _asset_process_window_for_ts(first_start)
    if not win or pd.isna(win.get("start")):
        return False

    margin_s = float(globals().get("PROCESS_TRIGGERED_OFF_START_MARGIN_S", 1.0))
    return first_start > (win["start"] + pd.to_timedelta(margin_s, unit="s"))


def _asset_initial_resource_tokens(asset):
    """Initial tokens for the resource-capacity place.

    If a behavior log exists, the token is placed in the first observed state.
    Therefore an idle place starts with 0 when the first observed state is off.
    No behavior log keeps the old assumption: idle starts with capacity tokens.
    """
    cap = int(asset_parallel_capacity.get(asset, 1)) if "asset_parallel_capacity" in globals() else 1
    states = _asset_behavior_states(asset)
    if not states:
        return cap

    initial_state = _asset_initial_state(asset)
    if initial_state is None:
        return cap

    if _asset_uses_ready_transition(asset):
        # If the first observed non-Off asset state starts after the main
        # process window has already started, the asset is not initially
        # available. Keep the idle place empty; control_flow_construction.py
        # will add the Off place and the process-triggered Off -> available gate.
        if _asset_starts_after_process_start(asset):
            return 0

        available_state = _asset_available_state(asset)
        if available_state is not None and (
            _asset_state_norm(initial_state) == _asset_state_norm(available_state)
            or (_asset_state_is_available_label(initial_state) and _asset_state_is_available_label(available_state))
        ):
            return cap
        return 0

    # no-idle/off-on asset: the direct resource place is the initial/off state.
    return cap


globals()["asset_resource_place_label"] = _asset_resource_place_label
globals()["asset_uses_ready_transition"] = _asset_uses_ready_transition
globals()["asset_direct_available_state"] = _asset_direct_available_state
globals()["asset_initial_state"] = _asset_initial_state
globals()["asset_available_state"] = _asset_available_state
globals()["asset_initial_resource_tokens"] = _asset_initial_resource_tokens

print("\n=== ASSET RESOURCE POLICY ===")
for _asset in assets_in_order:
    _direct = _asset_direct_available_state(_asset)
    if _direct is None:
        print(f"{_asset}: use idle/ready abstraction")
    else:
        print(f"{_asset}: no idle/standby state; use {_direct!r} directly as resource place")

assets_with_idle = {
    str(a).strip()
    for a in global_unique_table.loc[
        global_unique_table["State"].astype(str).str.strip() == "Idle",
        "Asset"
    ].tolist()
}

asset_ready_labels = [
    f"{asset}_ready"
    for asset in assets_in_order
    if asset in assets_with_idle and _asset_uses_ready_transition(asset)
]


# ---------- emit code: process events first, then asset readiness ----------
label2var = {}
lines = []
idx = 1

lines.append("# --- Process-event transitions ---")
for lbl in event_labels:
    var = f"t{idx}"
    idx += 1
    label2var[lbl] = var
    lines.append(f'{var} = transition({json.dumps(lbl)})')

lines.append("\n# --- Asset readiness transitions ---")
for lbl in asset_ready_labels:
    var = f"t{idx}"
    idx += 1
    label2var[lbl] = var
    lines.append(f'{var} = transition({json.dumps(lbl)})')

print("\n".join(lines))


def _pairs(seq):
    return [(seq[i], seq[i + 1]) for i in range(len(seq) - 1)]


def _uniq(seq):
    seen = set()
    out = []
    for x in seq:
        if x not in seen:
            seen.add(x)
            out.append(x)
    return out


def _base_event(ev: str) -> str:
    return re.sub(r" (Begin|End)$", "", str(ev))


def _append_unique(d, key, value):
    if value is None:
        return
    d.setdefault(key, [])
    if value not in d[key]:
        d[key].append(value)


def _active_event_to_asset_map(global_unique_table):
    """
    Build base-event -> tuple(assets) from the internal long resource table.

    global_unique_table always has one internal column named Asset, even when
    the input event log has Asset1, Asset2, ..., AssetN.
    """
    out = {}

    if global_unique_table is None or global_unique_table.empty:
        return out

    for _, r in global_unique_table.iterrows():
        state = str(r.get("State", "")).strip()
        asset = str(r.get("Asset", "")).strip()
        ev = _base_event(str(r.get("Event", "")).strip())

        if state != "Active":
            continue
        if not _is_real_asset_value(asset):
            continue
        if not ev:
            continue

        out.setdefault(ev, [])
        if asset not in out[ev]:
            out[ev].append(asset)

    return {ev: tuple(assets) for ev, assets in out.items()}


def _asset_blocks_from_traces(merged_traces, event_to_assets):
    """
    Detect per-asset occupation blocks while keeping assets separate.

    An asset enters at the first event where it appears. It returns to idle from
    the event in that same block with the latest End timestamp. This is needed
    for parallel/nested cases where trace order and real completion order differ.
    """

    def _case_sequences_and_end_times_from_clean_runs():
        case_items = []
        crl = globals().get("clean_run_lib", {})

        for _run_no, d0 in crl.items():
            d = d0.copy()

            if d.empty:
                continue

            if "Base_Event" not in d.columns:
                d["Base_Event"] = (
                    d["Event"].astype(str).str.replace(r" (Begin|End)$", "", regex=True)
                )

            d["Phase"] = d["Event"].astype(str).str.extract(r" (Begin|End)$", expand=False)
            d = d.sort_values(["ID", "Time_Stamp"], kind="mergesort")

            for case_id, g in d.groupby("ID", sort=False):
                begins = (
                    g[g["Phase"].astype(str).eq("Begin")]
                    .sort_values("Time_Stamp", kind="mergesort")
                    ["Base_Event"]
                    .astype(str)
                    .tolist()
                )

                seq = [e for i, e in enumerate(begins) if i == 0 or e != begins[i - 1]]

                end_time = {}
                ends = g[g["Phase"].astype(str).eq("End")].copy()
                for ev, sub in ends.groupby("Base_Event", sort=False):
                    ts = pd.to_datetime(sub["Time_Stamp"], errors="coerce").max()
                    if not pd.isna(ts):
                        end_time[str(ev)] = ts

                case_items.append({
                    "case_id": case_id,
                    "seq": seq,
                    "end_time": end_time,
                })

        return case_items

    def _close_asset_block(first_event, block_events, end_time, first_dict, last_dict, asset):
        if not first_event or not block_events:
            return

        _append_unique(first_dict, asset, first_event)

        release_event = None
        release_ts = None

        for ev in block_events:
            ts = end_time.get(ev)
            if ts is None or pd.isna(ts):
                continue
            if release_ts is None or ts > release_ts:
                release_ts = ts
                release_event = ev

        if release_event is None:
            release_event = block_events[-1]

        _append_unique(last_dict, asset, release_event)

    asset_block_first_events = {}
    asset_block_last_events = {}

    case_items = _case_sequences_and_end_times_from_clean_runs()

    if case_items:
        for item in case_items:
            seq = item["seq"]
            end_time = item["end_time"]

            assets_in_case = sorted({
                asset
                for ev in seq
                for asset in event_to_assets.get(ev, ())
            })

            for asset in assets_in_case:
                open_first = None
                open_events = []

                for ev in seq:
                    assets_now = set(event_to_assets.get(ev, ()))

                    if asset in assets_now:
                        if open_first is None:
                            open_first = ev
                            open_events = []
                        open_events.append(ev)
                    else:
                        if open_first is not None:
                            _close_asset_block(
                                open_first,
                                open_events,
                                end_time,
                                asset_block_first_events,
                                asset_block_last_events,
                                asset,
                            )
                            open_first = None
                            open_events = []

                if open_first is not None:
                    _close_asset_block(
                        open_first,
                        open_events,
                        end_time,
                        asset_block_first_events,
                        asset_block_last_events,
                        asset,
                    )

        return asset_block_first_events, asset_block_last_events

    # Fallback when clean_run_lib is unavailable.
    for tr in sorted(merged_traces):
        seq = list(tr)
        seq = [e for i, e in enumerate(seq) if i == 0 or e != seq[i - 1]]

        open_assets = {}
        prev_event = None

        for ev in seq:
            assets_now = set(event_to_assets.get(ev, ()))

            for asset in list(open_assets.keys()):
                if asset not in assets_now:
                    _append_unique(asset_block_last_events, asset, prev_event)
                    del open_assets[asset]

            for asset in sorted(assets_now):
                if asset not in open_assets:
                    open_assets[asset] = ev
                    _append_unique(asset_block_first_events, asset, ev)

            prev_event = ev

        for asset in list(open_assets.keys()):
            _append_unique(asset_block_last_events, asset, prev_event)
            del open_assets[asset]

    return asset_block_first_events, asset_block_last_events


# ---------- Build per-asset activation blocks ----------
event_to_asset = _active_event_to_asset_map(global_unique_table)

asset_block_first_events, asset_block_last_events = _asset_blocks_from_traces(
    merged_traces,
    event_to_asset
)

# Keep this old variable name for downstream compatibility.
# It now means: first event of the first block for each asset.
asset_first_activation = {
    asset: firsts[0]
    for asset, firsts in asset_block_first_events.items()
    if firsts
}

# New variable:
# the idle token returns only after these last events.
asset_release_events = asset_block_last_events

print("\n=== ASSET BLOCKS ===")
for asset in sorted(asset_block_first_events):
    print(f"{asset}:")
    for first_ev, last_ev in zip(
        asset_block_first_events.get(asset, []),
        asset_block_last_events.get(asset, [])
    ):
        print(f"  first={first_ev}  ->  last={last_ev}")


# ---------- Physical resource capacity per asset ----------
# Generalized rule:
#   - Default capacity is 1 per distinct asset label.
#   - If the event log shows true staggered parallel_timing for a timed process
#     transition using that asset, the asset idle place receives max_parallel tokens.
#   - batch_same_interval does NOT increase asset capacity; it is product-token
#     multiplicity, not resource multiplicity.

ASSET_CAPACITY_POLICY = str(
    globals().get("ASSET_CAPACITY_POLICY", "parallel_timing")
).strip().lower()

asset_parallel_capacity = {}

for _asset in assets_in_order:
    _asset = str(_asset).strip()
    if not _asset or _asset.upper() in {"NA", "N/A", "NAN", "NONE", "NULL", "-"}:
        continue
    asset_parallel_capacity[_asset] = 1

# If the user wants one token per distinct asset label only, they can set:
# ASSET_CAPACITY_POLICY = "distinct_asset_labels"
if ASSET_CAPACITY_POLICY != "distinct_asset_labels":
    event_to_assets_for_capacity = _active_event_to_asset_map(global_unique_table)

    for _event, _assets in event_to_assets_for_capacity.items():
        _event = str(_event).strip()

        if str(execution_mode_map.get(_event, "sequential")).strip() != "parallel_timing":
            continue

        try:
            _cap = int(float(max_parallel_map.get(_event, 1) or 1))
        except Exception:
            _cap = 1

        _cap = max(1, _cap)

        for _asset in _assets:
            _asset = str(_asset).strip()
            if not _asset or _asset.upper() in {"NA", "N/A", "NAN", "NONE", "NULL", "-"}:
                continue

            asset_parallel_capacity[_asset] = max(
                asset_parallel_capacity.get(_asset, 1),
                _cap
            )

globals()["asset_parallel_capacity"] = asset_parallel_capacity


# ---------- Idle places (pI#) and Ready-buffer places (pA#) ----------
pI_lines = []
pA_lines = []
pI_label2var = {}
pA_label2var = {}

i_idx = 1
a_idx = 1

for asset in assets_in_order:
    # Resource-capacity place.
    # Assets with real idle/standby keep <asset>_idle.
    # Assets without idle/standby, e.g. off/on equipment, use <asset>_off directly.
    if asset in assets_with_idle:
        pI_var = f"pI{i_idx}"
        i_idx += 1

        pI_label = _asset_resource_place_label(asset)
        idle_tokens = int(_asset_initial_resource_tokens(asset))
        pI_lines.append(f'{pI_var} = place({json.dumps(pI_label)}, n_tokens={idle_tokens})')
        pI_label2var[pI_label] = pI_var

        # Make token count explicit so drawing/export do not rely on *_idle suffix.
        place_tokens = globals().get("place_tokens") or globals().get("initial_marking") or {}
        globals()["place_tokens"] = place_tokens
        place_tokens[pI_label] = idle_tokens
        place_tokens[pI_var] = idle_tokens

    # Ready-buffer place only for assets that really use the ready transition.
    if not _asset_uses_ready_transition(asset):
        continue

    if "asset_block_first_events" in globals():
        first_events_for_asset = asset_block_first_events.get(asset, [])
    else:
        first_events_for_asset = []
        old_first = asset_first_activation.get(asset) if "asset_first_activation" in globals() else None
        if old_first:
            first_events_for_asset = [old_first]

    for act_event in first_events_for_asset:
        pA_var = f"pA{a_idx}"
        a_idx += 1

        pA_label = f"{asset}_Ready_{act_event}"
        pA_lines.append(f'{pA_var} = place({json.dumps(pA_label)})')
        pA_label2var[pA_label] = pA_var


print("# Idle places (pI#)")
print("\n".join(pI_lines))

print("\n# Ready places (pA#)")
print("\n".join(pA_lines))


# ---------- Between-event places (p#) ----------
pair_place_labels = [
    place_lbl
    for _, _, place_lbl in _effective_pair_triplets_from_traces(merged_traces)
]

pair_place_labels = _unique_by_first_seen(pair_place_labels)

p_label2var = {}
p_lines = []
p_idx = 1

for lbl in pair_place_labels:
    p_var = f"p{p_idx}"
    p_idx += 1

    p_lines.append(f'{p_var} = place({json.dumps(lbl)})')
    p_label2var[lbl] = p_var

# ---------- Optional initial buffer places ----------
start_buffer_label2var = {}

place_tokens = globals().get("place_tokens") or globals().get("initial_marking") or {}
globals()["place_tokens"] = place_tokens

for first_event in _configured_start_buffer_targets():
    if first_event not in label2var:
        print(
            f"[WARNING] Buffer_to_FIRST_EVENT target '{first_event}' "
            f"does not exist in label2var, so no start buffer was created."
        )
        continue

    buffer_label = f"Buffer_to_{first_event}"
    buffer_tokens = _initial_buffer_tokens_for(first_event)

    if buffer_label not in p_label2var:
        p_var = f"p{p_idx}"
        p_idx += 1

        p_label2var[buffer_label] = p_var
        p_lines.append(
            f'{p_var} = place({json.dumps(buffer_label)}, n_tokens={buffer_tokens})'
        )
    else:
        p_var = p_label2var[buffer_label]

    start_buffer_label2var[buffer_label] = p_var

    place_tokens[buffer_label] = buffer_tokens
    place_tokens[p_var] = buffer_tokens

    print(
        f"[initial buffer] {buffer_label}: "
        f"{buffer_tokens} token(s) based on event-log cases"
    )


def build_arcs(
    merged_traces,
    global_unique_table,
    label2var,
    p_label2var,
    pI_label2var,
    pA_label2var=None,
):
    # --- activation block info ---
    event_to_asset = _active_event_to_asset_map(global_unique_table)

    asset_block_first_events, asset_block_last_events = _asset_blocks_from_traces(
        merged_traces,
        event_to_asset,
    )

    # Route first events through asset_ready only for assets that have a real
    # idle/standby abstraction.  No-idle/off-on assets connect their resource
    # place directly to the process transition.
    activation_base_to_ready = {}

    for asset, first_events in asset_block_first_events.items():
        if not _asset_uses_ready_transition(asset):
            continue
        for ev_base in first_events:
            activation_base_to_ready[ev_base] = f"{asset}_ready"

    assets_in_order = [
        str(a).strip()
        for a in global_unique_table["Asset"].drop_duplicates().tolist()
    ]

    # --- A) between-event arcs, corrected for AND-split / AND-join ---
    pair_triplets = _effective_pair_triplets_from_traces(merged_traces)

    arcs_between = []
    seen_between = set()

    # Optional initial buffer -> configured first event
    for first_event in _configured_start_buffer_targets():
        buffer_label = f"Buffer_to_{first_event}"
        p_var = p_label2var.get(buffer_label)
        t_first = label2var.get(first_event)

        if not p_var or not t_first:
            continue

        s = f"input_arc({p_var}, {t_first})"

        if s not in seen_between:
            arcs_between.append(s)
            seen_between.add(s)

    for prev_lbl, next_lbl, place_lbl in pair_triplets:
        t_prev = label2var.get(prev_lbl)
        p_var = p_label2var.get(place_lbl)

        if not t_prev or not p_var:
            continue

        # prev transition -> place
        s1 = f"output_arc({t_prev}, {p_var})"

        if s1 not in seen_between:
            arcs_between.append(s1)
            seen_between.add(s1)

        # place -> next transition
        # If next is the first event of an asset block, route through asset_ready.
        next_target_label = activation_base_to_ready.get(next_lbl, next_lbl)
        t_next = label2var.get(next_target_label)

        if not t_next:
            continue

        s2 = f"input_arc({p_var}, {t_next})"

        if s2 not in seen_between:
            arcs_between.append(s2)
            seen_between.add(s2)

    # --- B) idle -> ready and last event of asset block -> idle ---
    arcs_idle_ready = []
    arcs_active_idle = []

    seen_ir = set()
    seen_ai = set()

    for asset in assets_in_order:
        pI_var = pI_label2var.get(_asset_resource_place_label(asset))

        if _asset_uses_ready_transition(asset):
            t_ready_var = label2var.get(f"{asset}_ready")

            # idle -> ready
            if pI_var and t_ready_var:
                s = f"input_arc({pI_var}, {t_ready_var})"

                if s not in seen_ir:
                    arcs_idle_ready.append(s)
                    seen_ir.add(s)
        else:
            # no idle/standby in real asset behavior: resource place goes directly
            # to the first process event of each asset block.
            for first_event in asset_block_first_events.get(asset, []):
                t_first_var = label2var.get(first_event)
                if pI_var and t_first_var:
                    s = f"input_arc({pI_var}, {t_first_var})"
                    if s not in seen_ir:
                        arcs_idle_ready.append(s)
                        seen_ir.add(s)

        # last event of each asset block -> resource place
        for release_event in asset_block_last_events.get(asset, []):
            t_release_var = label2var.get(release_event)

            if t_release_var and pI_var:
                s = f"output_arc({t_release_var}, {pI_var})"

                if s not in seen_ai:
                    arcs_active_idle.append(s)
                    seen_ai.add(s)

    # --- C) ready -> buffer -> first event of each asset block ---
    arcs_ready_buffer = []

    if pA_label2var:
        seen_rb = set()

        for asset in assets_in_order:
            if not _asset_uses_ready_transition(asset):
                continue
            for act in asset_block_first_events.get(asset, []):
                t_ready = label2var.get(f"{asset}_ready")
                t_active = label2var.get(act)
                pA_var = pA_label2var.get(f"{asset}_Ready_{act}")

                if t_ready and pA_var:
                    s = f"output_arc({t_ready}, {pA_var})"

                    if s not in seen_rb:
                        arcs_ready_buffer.append(s)
                        seen_rb.add(s)

                if pA_var and t_active:
                    s = f"input_arc({pA_var}, {t_active})"

                    if s not in seen_rb:
                        arcs_ready_buffer.append(s)
                        seen_rb.add(s)

    all_arc_lines = arcs_idle_ready + arcs_ready_buffer + arcs_active_idle + arcs_between

    return arcs_idle_ready, arcs_ready_buffer, arcs_active_idle, arcs_between, all_arc_lines


# ---- build them now (unchanged call) ----
arcs_idle_ready, arcs_ready_buffer, arcs_active_idle, arcs_between, all_arc_lines = build_arcs(
    merged_traces,
    global_unique_table,
    label2var,
    p_label2var,
    pI_label2var,
    pA_label2var if 'pA_label2var' in globals() else None
)

print("# idle → ready");
print("\n".join(arcs_idle_ready))
print("\n# ready → buffer → active");
print("\n".join(arcs_ready_buffer))
print("\n# active → idle");
print("\n".join(arcs_active_idle))
print("\n# between-event");
print("\n".join(arcs_between))


def _edges_from_strings(lines):
    """Parse 'output_arc(x, y)' / 'input_arc(x, y)' into (x,y) tuples."""
    edges = []
    for s in lines:
        m = re.findall(r'\(([^,]+),\s*([^)]+)\)', s)
        if m:
            edges.append((m[0][0].strip(), m[0][1].strip()))
    return edges


def draw_petri(arcs_idle_ready, arcs_ready_buffer, arcs_active_idle, arcs_between,
               label2var, p_label2var, pI_label2var, pA_label2var=None,
               out_base="figs/02-Petri_Net_First_Step", rankdir="LR", dpi=110):
    # Ensure output folder exists
    Path(out_base).parent.mkdir(parents=True, exist_ok=True)

    # Build node label maps
    tvar2lbl = {v: k for k, v in label2var.items()}
    place_maps = {}
    place_maps.update(p_label2var)
    place_maps.update(pI_label2var)
    if pA_label2var:
        place_maps.update(pA_label2var)
    pvar2lbl = {v: k for k, v in place_maps.items()}

    g = Digraph("PN", engine="dot")
    g.attr(rankdir=rankdir, splines="true", dpi=str(dpi),
           overlap="false", concentrate="false", pack="true", packmode="graph",
           nodesep="0.35", ranksep="0.8")

    g.attr("node", fontname="Helvetica", penwidth="1.0")
    g.attr("edge", fontname="Helvetica")

    def _sortvars(keys):
        return sorted(keys, key=lambda x: int(re.sub(r'\D+', '', str(x)) or 0))

    # ---------- NODES ----------
    # Transitions: tall, thin bars; label outside
    for t in _sortvars(tvar2lbl.keys()):
        g.node(
            t,
            label="",  # no text inside the bar
            xlabel=tvar2lbl[t],  # label outside the node
            shape="box",
            style="filled",
            fillcolor="#efefef",
            fixedsize="true",  # make width / height respected
            width="0.15",  # narrow
            height="0.8"  # tall
        )

    # Places: circles with token markings, label outside
    def _place_tokens_for_label(lbl):
        token_map = globals().get("place_tokens") or globals().get("initial_marking") or {}

        if isinstance(token_map, dict) and lbl in token_map:
            return int(token_map[lbl])

        if str(lbl).startswith("Buffer_to_"):
            return 1

        if str(lbl).endswith("_idle"):
            asset = str(lbl)[:-5]
            return int(asset_parallel_capacity.get(asset, 1))

        return 0

    for p in _sortvars(pvar2lbl.keys()):
        lbl = pvar2lbl[p]
        n_tok = _place_tokens_for_label(lbl)
        if n_tok <= 0:
            token_label = ""
        elif n_tok <= 3:
            token_label = "●" * n_tok
        else:
            token_label = str(n_tok)

        g.node(
            p,
            label=token_label,  # token marking inside the circle
            xlabel=lbl,         # outside label
            shape="circle",
            style="filled",
            fillcolor="white",
            width="0.45",
            height="0.45"
        )

    # ---------- EDGES ----------
    g.attr('edge', color="#1f77b4")
    for e in _edges_from_strings(arcs_idle_ready):
        g.edge(*e)

    g.attr('edge', color="#2ca02c")
    for e in _edges_from_strings(arcs_ready_buffer):
        g.edge(*e)

    g.attr('edge', color="#ff7f0e")
    for e in _edges_from_strings(arcs_active_idle):
        g.edge(*e)

    g.attr('edge', color="black")
    for e in _edges_from_strings(arcs_between):
        g.edge(*e)

    # Optional: show extracted asset behaviors as separate visual clusters only.
    # This does not change arcs_idle_ready/arcs_ready_buffer/arcs_active_idle/arcs_between.
    if "ASSET_BEHAVIORS" in globals() and "add_asset_behavior_clusters" in globals():
        add_asset_behavior_clusters(g, ASSET_BEHAVIORS, connect=False)

    try:
        png_path = g.render(out_base, format="png", cleanup=True)
        print(f"Saved PNG: {png_path}")
        return png_path
    except CalledProcessError as e:
        raise RuntimeError("PNG render failed. Check Graphviz installation or graph size.") from e


# ---- draw it (PNG only, into figs/) ----
draw_petri(
    arcs_idle_ready,
    arcs_ready_buffer,
    arcs_active_idle,
    arcs_between,
    label2var,
    p_label2var,
    pI_label2var,
    pA_label2var if 'pA_label2var' in globals() else None,
    out_base="figs/02-Petri_Net_First_Step"
)
# a.For every transition 𝑇𝑖 and each case 𝑗∶ 𝑐ompute 𝛥𝑖=Σ tj,i−min (𝑡𝑗,𝑖−1,𝑡𝑗_𝑒𝑛𝑎𝑏𝑙𝑒𝑑)𝑚𝑗=1.
# b.If 𝛥𝑖=0: no inhibitor check is needed.
# c. Otherwise: remove outliers outside the 15th–85th percentiles and set the median 𝑡𝑚𝑒𝑑 ; compute the expected timestamp 𝑡𝑗𝑒𝑥𝑝𝑒𝑐𝑡𝑒𝑑= 𝑡𝑗𝑒𝑛𝑎𝑏𝑙𝑒𝑑+ 𝑡𝑚𝑒𝑑; If 𝛥𝑖,𝑗 >𝑡𝑗_𝑒𝑥𝑝𝑒𝑐𝑡𝑒𝑑 and 𝐸𝑖+1 is enabled: Mark inhibi
if 'Base_Event' not in df.columns:
    df = df.copy()
    df['Base_Event'] = df['Event'].str.replace(r' (Begin|End)$', '', regex=True)

df_sorted = df.sort_values(['ID', 'Time_Stamp'])


def dedupe(seq):
    return [e for i, e in enumerate(seq) if i == 0 or e != seq[i - 1]]


def _phase_from_event_label(event_label):
    m = re.search(r" (Begin|End)$", str(event_label).strip())
    return m.group(1) if m else ""


def _begin_trace_per_case(frame):
    """
    Build one clean control-flow trace per case using ONLY Begin rows.

    This is important for overlapping timed activities. If we use both Begin
    and End rows, a long activity such as Liquid Blending appears twice in the
    case sequence: once at Begin and once at End. That made the old
    multiplicity detector think there were two Liquid Blending tokens, which
    incorrectly damaged the AND-split / AND-join model.
    """
    d = frame.copy()

    if 'Base_Event' not in d.columns:
        d['Base_Event'] = d['Event'].astype(str).str.replace(r' (Begin|End)$', '', regex=True)

    if 'Phase' not in d.columns:
        d['Phase'] = d['Event'].astype(str).apply(_phase_from_event_label)

    d = d.sort_values(['ID', 'Time_Stamp'], kind='mergesort')
    d = d[d['Phase'].astype(str).eq('Begin')]

    return (
        d.groupby('ID')['Base_Event']
         .apply(list)
         .apply(dedupe)
         .tolist()
    )


# Use Begin-only traces from here onward for timed/immediate and multiplicity logic.
# Do NOT use all Begin+End rows here, because overlapping timed activities would
# appear twice and create false arc multiplicities.
trace_per_case = _begin_trace_per_case(df_sorted)

# --- 1) Timed vs immediate transitions ---
all_events = df['Event']

begins = (
    all_events[all_events.str.endswith(" Begin")]
    .str.replace(" Begin", "", regex=False)
    .unique()
)
ends = (
    all_events[all_events.str.endswith(" End")]
    .str.replace(" End", "", regex=False)
    .unique()
)

timed_by_pair = set(begins).intersection(ends)

# Timed transitions:
#   1) activities with Begin/End pairs
#   2) explicitly configured input/start transitions from main.py
#
# Events without Begin/End remain immediate unless they are explicitly listed
# as FIRST_EVENTS or BUFFER_TO_FIRST_EVENT.
configured_first_events = globals().get("FIRST_EVENTS", [])

if isinstance(configured_first_events, str):
    configured_first_events = [configured_first_events]

buffer_first_events = globals().get(
    "BUFFER_TO_FIRST_EVENT",
    globals().get("Buffer_to_FIRST_EVENT", [])
)

if isinstance(buffer_first_events, str):
    buffer_first_events = [buffer_first_events]

start_events = {
    str(x).strip()
    for x in list(configured_first_events) + list(buffer_first_events)
    if str(x).strip()
}

timed_transitions = set(timed_by_pair).union(start_events)

all_base_events = set(df["Base_Event"].astype(str).str.strip().unique())
immediate_transitions = all_base_events.difference(timed_transitions)


# --- 2) Transition counts across runs (fallback to df if clean_run_lib missing) ---
transition_counts = defaultdict(Counter)

if 'clean_run_lib' not in globals() or not clean_run_lib:
    clean_run_lib = {1: df}

for run_id, df_run in clean_run_lib.items():
    dfr = df_run.copy()
    if 'Base_Event' not in dfr.columns:
        dfr['Base_Event'] = dfr['Event'].str.replace(r' (Begin|End)$', '', regex=True)

    # Use the same Begin-only trace logic as above. Using Begin+End rows here
    # creates false multiplicities for overlapping timed activities.
    traces = _begin_trace_per_case(dfr)

    for events in traces:
        for a, b in zip(events, events[1:]):
            # Do not use the artificial parallel-correction pairs for
            # multiplicity estimation. They are AND-split / AND-join structure,
            # not repeated tokens.
            if (a, b) in globals().get('PARALLEL_PAIR_ADDITIONS', set()):
                continue
            if (a, b) in globals().get('PARALLEL_PAIR_REMOVALS', set()):
                continue
            transition_counts[a][b] += 1

print("----------------------------------Timed transitions----------------------------------")
print("Timed transitions:", sorted(timed_transitions))
print("----------------------------------Immediate transition----------------------------------")
print("Immediate transitions:", sorted(immediate_transitions))
# Do not overwrite timed_transitions using only the first run and Begin-only traces.
# The timed/immediate classification was already computed above using all cleaned
# runs and configured/full first-event evidence.
timed_transitions = sorted(set(timed_transitions))
immediate_transitions = sorted(set(immediate_transitions))

# -------------------------------------------------------------------
# STEP A: Pool durations for each timed transition across *all* runs
# -------------------------------------------------------------------
pooled_duration_dict = defaultdict(list)
intervals_by_transition = defaultdict(list)  # added by meryem
for run_id, df_run in clean_run_lib.items():
    for t in timed_transitions:
        for case_id, group in df_run.groupby('ID'):
            begin = group[group['Event'] == f"{t} Begin"]
            end = group[group['Event'] == f"{t} End"]
            if not begin.empty and not end.empty:
                delta = (end.iloc[0]['Time_Stamp']
                         - begin.iloc[0]['Time_Stamp']).total_seconds()
                pooled_duration_dict[t].append(delta)

# -------------------------------------------------------------------
# STEP B: Detect inhibitors & plot pooled histograms
# -------------------------------------------------------------------
# Duration outliers are only inhibitor CANDIDATES.
# A long duration alone is not sufficient evidence for an inhibitor arc.
timed_inhibitor_candidates = []

for t, vals in pooled_duration_dict.items():
    ser = pd.Series(vals)
    if ser.empty:
        continue

    # 20th–80th percentile IQR
    q1, q3 = ser.quantile(0), ser.quantile(0.80)
    iqr = q3 - q1
    lower, upper = q1 - 1.5 * iqr, q3 + 1.5 * iqr

    # identify any upper‐tail outliers
    upper_outs = ser[ser > upper]
    if not upper_outs.empty:
        timed_inhibitor_candidates.append(t)

    # print summary
    print(f"\nTransition: {t}")
    print(f"  Total count (all runs): {len(ser)}")
    print(f"  Mean:   {ser.mean():.2f} s")
    print(f"  Median: {ser.median():.2f} s")
    print(f"  Q1: {q1:.2f} s, Q3: {q3:.2f} s, IQR: {iqr:.2f} s")
    print(f"  Outlier thresholds: < {lower:.2f}  or > {upper:.2f}")
    print(f"  Upper‐tail outliers: {upper_outs.tolist()}")

    # plot pooled histogram
    dist_dir = os.path.join('figs', 'distributions')
    os.makedirs(dist_dir, exist_ok=True)
    safe_t = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(t))
    outpath = os.path.join(dist_dir, safe_t + '_pooled_duration_hist.png')

    plt.figure()
    plt.hist(ser, bins=10, edgecolor='black')
    plt.title(f"Pooled Duration Histogram for '{t}'")
    plt.xlabel("Duration (seconds)")
    plt.ylabel("Frequency")
    plt.tight_layout()
    plt.savefig(outpath, dpi=150, bbox_inches='tight')
    plt.close()
    print(f"  Saved distribution plot: {outpath}")

print("\nTimed-transition inhibitor candidates from duration outliers:")
print(timed_inhibitor_candidates)

# IMPORTANT:
# Duration outliers alone do NOT create inhibitor arcs.
# Confirmed inhibitors require enabling/output-place occupancy evidence.
estimated_timed_inhibitors = []
estimated_timed_inhibitor = []

# Explicitly overwrite globals as this code may run in a persistent notebook kernel.
globals()["estimated_timed_inhibitors"] = []
globals()["estimated_timed_inhibitor"] = []



def compute_immediate_inhibitors(clean_run_lib, immediate_transitions):
    """
    For each immediate transition t, collect positive delays across all runs:
      delay = time(t) - time(previous event in same case)
    Any t with at least one positive delay is flagged as an inhibitor.

    This version:
      - does NOT drop rows,
      - only masks invalid timestamps at the moment of subtraction,
      - creates Base_Event on the fly if missing,
      - assumes runs in `clean_run_lib` already have Time_Stamp parsed
        (your load_runs() already does that).
    """
    pooled_delays = defaultdict(list)

    # Accept a single DataFrame too
    run_source = clean_run_lib if isinstance(clean_run_lib, dict) else {1: clean_run_lib}

    for run_id, df_run in run_source.items():
        d = df_run.copy()

        # If someone fed us strings again, coerce to datetime (no dropping)
        if not pd.api.types.is_datetime64_any_dtype(d['Time_Stamp']):
            d['Time_Stamp'] = pd.to_datetime(
                d['Time_Stamp'],
                format="%d-%m-%Y %H:%M:%S:%f",
                dayfirst=True,
                errors="coerce"  # keep bad ones as NaT; we’ll mask later
            )

        # Ensure Base_Event exists (no dropping)
        if 'Base_Event' not in d.columns:
            d['Base_Event'] = d['Event'].str.replace(r' (Begin|End)$', '', regex=True)

        # Sort so "previous event" is meaningful
        d = d.sort_values(['ID', 'Time_Stamp'], kind='mergesort')

        # Previous timestamp per case
        d['Prev_Time'] = d.groupby('ID')['Time_Stamp'].shift(1)
        d['Prev_Event'] = d.groupby('ID')['Base_Event'].shift(1)

        # Only at use-time: mask out invalid timestamp pairs
        valid_pair_mask = d['Time_Stamp'].notna() & d['Prev_Time'].notna()

        for t in immediate_transitions:
            sub = d.loc[(d['Base_Event'] == t) & valid_pair_mask, ['Time_Stamp', 'Prev_Time']]
            if sub.empty:
                continue

            # timedelta -> seconds
            delays = (sub['Time_Stamp'] - sub['Prev_Time']).dt.total_seconds()

            # Keep strictly positive delays only
            pos = delays[delays > 0]
            if not pos.empty:
                pooled_delays[t].extend(pos.tolist())

    estimated = sorted([t for t, vals in pooled_delays.items() if len(vals) > 0])
    return estimated, pooled_delays


# -------------------------------------------------------------------
# Immediate transitions are not classified as inhibitor-affected
# from timestamp delays.
#
# A positive time difference between the previous logged event and an
# immediate transition is not sufficient evidence of inhibition.
# Inhibitor arcs require explicit enabling/output-place occupancy evidence.
# -------------------------------------------------------------------
estimated_immediate_inhibitors = []
immediate_delays = {}

print(
    "Estimated immediate-transition inhibitors:",
    estimated_immediate_inhibitors
)
# In every trace 𝐸𝑖→ 𝐸𝑖+1: for input arc multiplicity, assign the number of occurrences 𝐸𝑖 before first 𝐸𝑖+1 ; for output arc multiplicity, assign the number of occurrences 𝐸𝑖+1 after first 𝐸𝑖.
# Multiplicity detection + mapping to places / transitions

input_multiplicities = []  # (src_label, dst_label, k)
output_multiplicities = []  # (src_label, dst_label, k)

# For later arc-updates:
#   input:  place -> transition
#   output: transition -> place
input_mult_by_arc = {}  # (place_var, trans_var) -> k
output_mult_by_arc = {}  # (trans_var, place_var) -> k

for src, dst_counter in transition_counts.items():
    for dst in dst_counter:
        # Parallel corrections are structural AND-split / AND-join relations.
        # They must not be converted to arc multiplicities.
        if (src, dst) in globals().get('PARALLEL_PAIR_ADDITIONS', set()):
            continue
        if (src, dst) in globals().get('PARALLEL_PAIR_REMOVALS', set()):
            continue

        # ---------- INPUT multiplicity: how many 'src' before first 'dst'
        counts_before = []
        for events in trace_per_case:
            if dst in events:
                idx_dst = events.index(dst)
                counts_before.append(events[:idx_dst].count(src))
        if counts_before:
            k = min(counts_before)
            if k >= 2:
                input_multiplicities.append((src, dst, k))

                # map to place + transition (src -> dst)
                place_label = f"{src}_{dst}"
                pvar = p_label2var.get(place_label)
                tvar = label2var.get(dst)
                if pvar and tvar:
                    input_mult_by_arc[(pvar, tvar)] = k

        # ---------- OUTPUT multiplicity: how many 'dst' after first 'src'
        counts_after = []
        for events in trace_per_case:
            if src in events:
                idx_src = events.index(src)
                counts_after.append(events[idx_src + 1:].count(dst))
        if counts_after:
            k = min(counts_after)
            if k >= 2:
                output_multiplicities.append((src, dst, k))

                # map to transition + place (src -> dst)
                place_label = f"{src}_{dst}"
                pvar = p_label2var.get(place_label)
                tvar = label2var.get(src)
                if pvar and tvar:
                    output_mult_by_arc[(tvar, pvar)] = k
# ------------------------------------------------------------
# Batch movement multiplicity
# ------------------------------------------------------------
# V10 rule:
#   batch_same_interval is product-token multiplicity, not resource capacity.
#
# One physical asset token can process a batch of k product tokens. Therefore:
#   - the process-control input into the batch operation uses multiplicity k;
#   - the process-control outputs from the batch operation use multiplicity k;
#   - physical resource arcs stay multiplicity 1:
#         idle/off -> active or idle -> ready
#         active -> idle/off
#
# This fixes the previous over-modeling where batch_k=3 was also used as
# asset capacity, creating places with extra remaining tokens.
# ------------------------------------------------------------

def _batch_process_input_place_labels(act_event):
    """Return p_label2var labels that carry process tokens into act_event.

    Do not include pI/pA resource maps here. p_label2var contains only process
    control places, so resource arcs remain multiplicity 1.
    """
    labels = []
    target_suffix = f"_{act_event}"
    buffer_label = f"Buffer_to_{act_event}"

    for place_label in p_label2var.keys():
        s = str(place_label)
        if s == buffer_label or s.endswith(target_suffix):
            labels.append(place_label)

    return labels


def _batch_process_output_place_labels(act_event):
    """Return p_label2var labels that receive product tokens from act_event."""
    labels = []
    prefix = f"{act_event}_"

    for place_label in p_label2var.keys():
        s = str(place_label)
        if s.startswith(prefix):
            labels.append(place_label)

    return labels


def _ready_targets_for_batch_event(act_event):
    """Ready transitions that stand between process control and act_event."""
    targets = []
    for asset, first_event in asset_first_activation.items():
        if str(first_event) != str(act_event):
            continue
        ready_label = f"{asset}_ready"
        if ready_label in label2var:
            targets.append(ready_label)
    return targets


for act_event, batch_k in sorted(batch_multiplicity_map.items()):
    try:
        k = int(batch_k)
    except Exception:
        k = 1

    if k < 2:
        continue

    t_active = label2var.get(act_event)
    ready_targets = _ready_targets_for_batch_event(act_event)

    # A) Product tokens entering the batch operation.
    # If the activity is ready-gated, the process control place feeds *_ready.
    # Otherwise it feeds the active transition directly.
    for place_label in _batch_process_input_place_labels(act_event):
        pvar = p_label2var.get(place_label)
        if not pvar:
            continue

        if ready_targets:
            for ready_label in ready_targets:
                t_ready = label2var.get(ready_label)
                if t_ready:
                    input_mult_by_arc[(pvar, t_ready)] = k
                    input_multiplicities.append((str(place_label), ready_label, k))
        else:
            if t_active:
                input_mult_by_arc[(pvar, t_active)] = k
                input_multiplicities.append((str(place_label), act_event, k))

    # B) Product tokens leaving the batch operation.
    # Only process-control places get multiplicity k. Resource-return arcs are
    # not in p_label2var and therefore remain multiplicity 1.
    if t_active:
        for place_label in _batch_process_output_place_labels(act_event):
            pvar = p_label2var.get(place_label)
            if pvar:
                output_mult_by_arc[(t_active, pvar)] = k
                output_multiplicities.append((act_event, str(place_label), k))

print("Input multiplicities (src, dst, k, place, arc):")
for src, dst, k in input_multiplicities:
    place_label = f"{src}_{dst}"
    pvar = p_label2var.get(place_label, "?")
    tvar = label2var.get(dst, "?")
    print(f"  {src} -> {dst}, k={k}, via place '{place_label}' ({pvar}) -> transition {tvar}")
    if pvar != "?" and tvar != "?":
        print(f"    arc: input_arc({pvar}, {tvar})")

print("\nOutput multiplicities (src, dst, k, place, arc):")
for src, dst, k in output_multiplicities:
    place_label = f"{src}_{dst}"
    pvar = p_label2var.get(place_label, "?")
    tvar = label2var.get(src, "?")
    print(f"  {src} -> {dst}, k={k}, from transition {src} ({tvar}) -> place '{place_label}' ({pvar})")
    if pvar != "?" and tvar != "?":
        print(f"    arc: output_arc({tvar}, {pvar})")


def apply_multiplicity_to_arcs(arcs, input_mult_by_arc, output_mult_by_arc):
    """
    Take a list like ['input_arc(p3, t7)', 'output_arc(t7, p5)', ...]
    and, if an arc matches a multiplicity entry, append multiplicity=k:
      input_arc(p3, t7, multiplicity=2)
    """
    if not arcs:
        return arcs  # nothing to do

    new_arcs = []
    for s in arcs:
        s_str = s.strip()

        # simple pattern: input_arc(x, y) or output_arc(x, y)
        m = re.match(r'^(input_arc|output_arc)\(([^,]+),\s*([^)]+)\)$', s_str)
        if not m:
            new_arcs.append(s)
            continue

        kind = m.group(1)
        src_var = m.group(2).strip()
        dst_var = m.group(3).strip()

        if kind == "input_arc":
            k = input_mult_by_arc.get((src_var, dst_var))
        else:  # output_arc
            k = output_mult_by_arc.get((src_var, dst_var))

        if k is not None:
            new_arcs.append(f"{kind}({src_var}, {dst_var}, multiplicity={k})")
        else:
            new_arcs.append(s)

    return new_arcs


# Apply to all arc groups (only if non-empty)
if arcs_idle_ready:
    arcs_idle_ready = apply_multiplicity_to_arcs(arcs_idle_ready, input_mult_by_arc, output_mult_by_arc)
if arcs_ready_buffer:
    arcs_ready_buffer = apply_multiplicity_to_arcs(arcs_ready_buffer, input_mult_by_arc, output_mult_by_arc)
if arcs_active_idle:
    arcs_active_idle = apply_multiplicity_to_arcs(arcs_active_idle, input_mult_by_arc, output_mult_by_arc)
if arcs_between:
    arcs_between = apply_multiplicity_to_arcs(arcs_between, input_mult_by_arc, output_mult_by_arc)

# Rebuild flat list if you still use it
all_arc_lines = (arcs_idle_ready or []) + (arcs_ready_buffer or []) + (arcs_active_idle or []) + (arcs_between or [])

# Quick check
print("# idle → ready");
print("\n".join(arcs_idle_ready))
print("\n# ready → buffer → active");
print("\n".join(arcs_ready_buffer))
print("\n# active → idle");
print("\n".join(arcs_active_idle))
print("\n# between-event");
print("\n".join(arcs_between))