# components/asset_behavior_extraction.py
ASSET_BEHAVIOR_EXTRACTION_VERSION = "PROCESS_EVENT_LOG_OFF_POLICY_2026_07_02"
print(f"[asset_behavior_extraction] version: {ASSET_BEHAVIOR_EXTRACTION_VERSION}")
#
# Safe asset-behavior extraction/drawing.
# This file extracts asset state behavior and draws it as separate clusters.
# It does NOT change the core Petri-net arcs, XOR logic, FALSE-AND logic, or PNML export.

from pathlib import Path
from collections import defaultdict, Counter
from subprocess import CalledProcessError
import re
import pandas as pd
from graphviz import Digraph


# ------------------------------------------------------------
# Configuration
# ------------------------------------------------------------
ASSET_LOG_DIRS = globals().get("ASSET_LOG_DIRS", [
    Path("Assets Logs"),
    Path("Asset Logs"),
    Path("."),
])

ASSET_LOG_PATTERNS = globals().get("ASSET_LOG_PATTERNS", [
    "*.csv",
])

PROCESS_CAPABLE_STATES = set(globals().get("PROCESS_CAPABLE_STATES", ["Active", "Operation"]))

# If an asset-log file contains several merged behavior logs, a row whose
# Event label contains this all-caps marker starts a new independent asset run.
# The marker row itself is ignored for state extraction.
ASSET_NEW_RUN_MARKER = str(globals().get("ASSET_NEW_RUN_MARKER", "NEW"))

# Pattern used to parse state lifecycle events such as "Idle Begin" and "Idle End".
STATE_PHASE_RE = re.compile(r"^(?P<label>.+?)\s+(?P<phase>Begin|End)$", re.IGNORECASE)



# ------------------------------------------------------------
# Helpers
# ------------------------------------------------------------
def _norm(x):
    return re.sub(r"[^a-z0-9]", "", str(x).lower())


def _parse_float(x):
    try:
        s = str(x).strip().replace(",", ".")
        if not s or s.upper() in {"NA", "NAN", "NONE", "-"}:
            return float("nan")
        return float(s)
    except Exception:
        return float("nan")


def _is_new_asset_run_marker(event_text):
    """Return True when Event contains the all-caps NEW run marker.

    This intentionally checks the exact all-caps marker, not case-insensitive
    "new". Examples that match: "NEW", "NEW RUN", "--- NEW ---",
    "NEW_202". The marker row is a separator and is not treated as a state.
    """
    marker = str(globals().get("ASSET_NEW_RUN_MARKER", ASSET_NEW_RUN_MARKER)).strip()
    if not marker:
        return False

    s = str(event_text)
    # Exact all-caps marker as a token/separator. This avoids matching lowercase
    # "new" and also avoids accidental matches inside normal words.
    return re.search(rf"(^|[^A-Za-z0-9]){re.escape(marker)}([^A-Za-z0-9]|$)", s) is not None


def _assign_asset_run_ids(df):
    """Assign independent run ids inside a possibly merged asset-log file.

    Rule: every row whose Event contains all-caps NEW starts a new run.
    Run ids are assigned in the original file order before timestamp sorting,
    so overlapping timestamps across merged logs cannot interleave the runs.
    """
    out = df.copy()
    current_run = 0
    run_ids = []
    marker_flags = []

    events = out["Event"].astype(str).tolist() if "Event" in out.columns else []
    for event_text in events:
        is_marker = _is_new_asset_run_marker(event_text)
        if is_marker:
            current_run += 1
        marker_flags.append(is_marker)
        run_ids.append(current_run)

    out["Asset_Run_ID"] = run_ids
    out["Is_New_Run_Marker"] = marker_flags
    return out


def _display_asset_from_filename(path: Path):
    """Return the process/resource name used by the core PN.

    The older MOL asset logs use file names such as event_log_XRay1.csv,
    while the process log uses resource names such as "XRayAnalysis MPL01".
    The battery-aware logs already use names such as AGVHigh/AGVLow/CELL 1.
    Keeping this mapping here makes the asset-behavior layer compatible with
    both datasets without changing model_extraction.py.
    """
    raw = path.stem
    name = re.sub(r"^\d+[\.\-_ ]*", "", raw, flags=re.IGNORECASE)
    name = re.sub(r"^event[_\s-]*log[_\s-]*", "", name, flags=re.IGNORECASE)
    name = re.sub(r"[_\s-]*asset[_\s-]*log$", "", name, flags=re.IGNORECASE)
    name = re.sub(r"[_\s-]*behavior[_\s-]*log$", "", name, flags=re.IGNORECASE)
    name = name.replace("_", " ").replace("-", " ").strip()

    compact = _norm(name)

    explicit = {
        # Battery-aware case
        "agvhigh": "AGVHigh",
        "agvlow": "AGVLow",
        "cellhigh": "CELL 1",
        "cell1": "CELL 1",

        # MOL / dairy case
        "xray1": "XRayAnalysis MPL01",
        "xray01": "XRayAnalysis MPL01",
        "xray2": "XRayAnalysis MPL02",
        "xray02": "XRayAnalysis MPL02",
        "xray3": "XRayAnalysis MPL03",
        "xray03": "XRayAnalysis MPL03",
        "chemicaltreatment": "PICDEC_Chemical M",
        "exlabel": "ELabelM",
    }
    if compact in explicit:
        return explicit[compact]

    # Pack asset logs are named Pack FRESC01, Pack CAV01, etc.; the process
    # model uses Pack_FRESC01 M, Pack_CAV01 M, ...
    m = re.match(r"^pack\s+([a-z]+)\s*([0-9]+)$", name, flags=re.IGNORECASE)
    if m:
        return f"Pack_{m.group(1).upper()}{m.group(2)} M"

    # Keep STR and ETIC names as-is but normalize spacing/case.
    m = re.match(r"^(str|etic)\s*([0-9]+)$", name, flags=re.IGNORECASE)
    if m:
        return f"{m.group(1).upper()}{m.group(2)}"

    # Normalize common spacing in AGV / CELL names only for display.
    name = re.sub(r"\bAGV\s+High\b", "AGVHigh", name, flags=re.IGNORECASE)
    name = re.sub(r"\bAGV\s+Low\b", "AGVLow", name, flags=re.IGNORECASE)
    name = re.sub(r"\bCell\s+High\b", "CELL 1", name, flags=re.IGNORECASE)

    return name or raw



def _asset_name_from_df(df, fallback):
    """Prefer the actual Asset column from the log when it is usable.

    This avoids hard-coded filename mappings when the data already contains the
    process/resource name used by the core Petri net. It still falls back to the
    filename mapper for older or incomplete asset logs.
    """
    if hasattr(df, "columns") and "Asset" in df.columns:
        vals = []
        for v in df["Asset"].dropna().astype(str).tolist():
            vv = v.strip()
            if not vv or vv.upper() in {"NA", "N/A", "NAN", "NONE", "NULL", "-"}:
                continue
            if vv.lower() in {"start", "begin", "end", "finish", "complete", "completed"}:
                continue
            vals.append(vv)
        if vals:
            return Counter(vals).most_common(1)[0][0]
    return fallback

def _asset_name_aliases(path: Path, asset_name: str):
    raw = path.stem
    stripped = re.sub(r"^\d+[\.\-_ ]*", "", raw, flags=re.IGNORECASE)
    stripped = re.sub(r"^event[_\s-]*log[_\s-]*", "", stripped, flags=re.IGNORECASE)
    stripped = re.sub(r"[_\s-]*asset[_\s-]*log$", "", stripped, flags=re.IGNORECASE)
    stripped = re.sub(r"[_\s-]*behavior[_\s-]*log$", "", stripped, flags=re.IGNORECASE)
    variants = {raw, stripped, stripped.replace("_", " ").replace("-", " "), asset_name}
    return sorted({_norm(v) for v in variants if str(v).strip()} | {asset_name})


def _canonical_columns(df):
    rename = {}
    for c in df.columns:
        n = _norm(c)
        if n in {"timestamp", "time", "timestmp", "timesamp", "timesamtp", "timestampms", "time_stamp"}:
            rename[c] = "Time_Stamp"
        elif n in {"asset", "resource", "machine", "station"}:
            rename[c] = "Asset"
        elif n in {"event", "events", "activity", "transition"}:
            rename[c] = "Event"
        elif n in {"state", "status"}:
            rename[c] = "State"
        elif n in {"energytype", "energy_type", "batterytype", "battery_type"}:
            rename[c] = "EnergyType"
        elif n in {"energystamp", "energy", "battery", "batterystamp", "batteryvalue", "energylevel", "batterylevel"}:
            rename[c] = "EnergyStamp"

    return df.rename(columns=rename)


def _read_asset_log(path: Path):
    df = pd.read_csv(path, sep=";", dtype=str, na_filter=False, engine="python")
    df.columns = [str(c).strip() for c in df.columns]
    df = _canonical_columns(df)

    if "Time_Stamp" not in df.columns:
        raise ValueError(f"{path.name}: could not detect Time_Stamp column")

    if "Event" not in df.columns:
        raise ValueError(f"{path.name}: could not detect Event column")

    if "EnergyType" not in df.columns:
        df["EnergyType"] = ""

    if "EnergyStamp" not in df.columns:
        df["EnergyStamp"] = ""

    # Keep original order for events with exactly the same timestamp.
    # This is important because logs often contain Request / Begin / End / Idle Begin
    # at the same timestamp.
    df["Row_Order"] = range(len(df))

    raw_ts = df["Time_Stamp"].copy()
    parsed = pd.to_datetime(raw_ts, format="%d-%m-%Y %H:%M:%S:%f", dayfirst=True, errors="coerce")

    if parsed.isna().all():
        parsed = pd.to_datetime(raw_ts, dayfirst=True, errors="coerce")

    df["Parsed_Time"] = parsed
    df["Energy_Value_Num"] = df["EnergyStamp"].apply(_parse_float)

    # Split merged asset logs into independent runs before sorting.
    # Without this, the last state interval of one merged run can be connected
    # to the first state interval of the next merged run, creating false behavior.
    df = _assign_asset_run_ids(df)

    if df["Parsed_Time"].notna().any():
        df = df.sort_values(["Asset_Run_ID", "Parsed_Time", "Row_Order"], kind="mergesort")
    else:
        df = df.sort_values(["Asset_Run_ID", "Row_Order"], kind="mergesort")

    df = df.reset_index(drop=True)

    return df



def _candidate_raw_energy_paths(asset_log_path: Path, asset_name=""):
    """Find raw energy CSVs belonging to an asset-log file.

    Fully data-driven:
      1) try the energy-file name implied by the asset-log name;
      2) search configured raw-energy folders;
      3) accept files whose normalized name contains "energy" and matches
         the asset name or the asset-log stem.

    No asset names are hard-coded.
    """
    asset_log_path = Path(asset_log_path)
    folder = asset_log_path.parent
    stem = asset_log_path.stem

    search_dirs = []

    def _add_dir(x):
        try:
            q = Path(x)
        except Exception:
            return
        if q not in search_dirs:
            search_dirs.append(q)

    _add_dir(folder)
    _add_dir(folder.parent)

    for d in globals().get("RAW_ENERGY_LOG_DIRS", []):
        _add_dir(d)
    for d in globals().get("ASSET_RAW_ENERGY_DIRS", []):
        _add_dir(d)

    # Common project folders. These are folder names, not asset names.
    for d in [
        "Raw Energy Logs",
        "Energy Logs",
        "Input data",
        "Input Data",
        "Assets Logs",
        "Asset Logs",
        ".",
    ]:
        _add_dir(d)

    expected_stems = set()

    base1 = re.sub(r"[_\-\s]*asset[_\-\s]*log$", "_energy", stem, flags=re.IGNORECASE)
    expected_stems.add(_norm(base1))
    expected_stems.add(_norm(f"{stem}_energy"))
    expected_stems.add(_norm(f"{stem.replace('_asset_log', '')}_energy"))
    expected_stems.add(_norm(f"{stem.replace(' asset log', '')} energy"))

    asset_norm = _norm(asset_name)
    asset_norm_no_eqpt = asset_norm
    for suf in ("equipment", "equip", "eqpt"):
        if asset_norm_no_eqpt.endswith(suf):
            asset_norm_no_eqpt = asset_norm_no_eqpt[:-len(suf)]

    stem_norm = _norm(stem)
    stem_base_norm = _norm(re.sub(r"[_\-\s]*asset[_\-\s]*log$", "", stem, flags=re.IGNORECASE))

    candidates = []

    # Exact implied names in the asset-log folder first.
    for st in expected_stems:
        if st:
            for ext in [".csv", ".CSV"]:
                candidates.append(folder / f"{st}{ext}")

    # Search configured folders.
    for d in search_dirs:
        d = Path(d)
        if not d.exists() or not d.is_dir():
            continue

        # Non-recursive first.
        files = list(d.glob("*.csv"))

        # Optional recursive search, useful when raw energy files are in a
        # subfolder. Kept configurable to avoid scanning very large projects.
        if bool(globals().get("RAW_ENERGY_RECURSIVE_SEARCH", True)):
            try:
                files.extend(d.rglob("*.csv"))
            except Exception:
                pass

        for q in files:
            qn = _norm(q.stem)
            if "energy" not in qn:
                continue

            exact_match = qn in expected_stems
            asset_match = asset_norm and asset_norm in qn
            asset_no_eqpt_match = asset_norm_no_eqpt and asset_norm_no_eqpt in qn
            stem_match = stem_base_norm and stem_base_norm in qn

            if exact_match or asset_match or asset_no_eqpt_match or stem_match:
                candidates.append(q)

    seen = set()
    out = []
    for c in candidates:
        c = Path(c)
        key = str(c.resolve()) if c.exists() else str(c)
        if key in seen:
            continue
        seen.add(key)
        if c.exists() and c.is_file():
            out.append(c)

    if bool(globals().get("DEBUG_INITIAL_OFF_INFERENCE", False)):
        print(f"[initial-off] {asset_name}: raw energy candidates -> {[str(x) for x in out]}")

    return out


def _read_raw_energy_for_initial_off(asset_log_path: Path, asset_name=""):
    """Read raw high-frequency energy data for initial-Off inference.

    Returns a normalized table with:
      Parsed_Time, Energy_Value_Num, APower_Num, EnergyType, Row_Order

    Also keeps Parsed_Time_UTC_Naive when the source timestamp has a timezone,
    so the inference step can try several UTC offsets if needed.
    """
    paths = _candidate_raw_energy_paths(Path(asset_log_path), asset_name=asset_name)
    if not paths:
        if bool(globals().get("DEBUG_INITIAL_OFF_INFERENCE", False)):
            print(f"[initial-off] {asset_name}: no raw energy file found.")
        return None

    def _num_series(raw, col, default=float("nan")):
        if col is None:
            return pd.Series([default] * len(raw), index=raw.index, dtype="float64")
        return pd.to_numeric(raw[col].astype(str).str.replace(",", ".", regex=False), errors="coerce")

    for path in paths:
        try:
            raw = pd.read_csv(path, dtype=str, na_filter=False, engine="python")
        except Exception as e:
            if bool(globals().get("DEBUG_INITIAL_OFF_INFERENCE", False)):
                print(f"[initial-off] skipped raw energy {path}: {e}")
            continue

        if raw is None or raw.empty:
            continue

        raw.columns = [str(c).strip().lstrip("\ufeff") for c in raw.columns]
        cmap = {_norm(c): c for c in raw.columns}

        ts_col = None
        for key in [
            "timestamp", "time", "time_stamp", "timesamp", "timestmp",
            "datetime", "date_time", "createdat", "created_at", "ts"
        ]:
            if key in cmap:
                ts_col = cmap[key]
                break

        # Fallback: first column whose normalized name contains "time".
        if ts_col is None:
            for k, c in cmap.items():
                if "time" in k or "date" in k:
                    ts_col = c
                    break

        if ts_col is None:
            continue

        energy_col = None
        for key in [
            "aenergy", "energy", "energystamp", "totalenergy",
            "emeter0total", "emeter1total", "emeter2total",
            "meter0total", "meter1total", "meter2total",
            "compressor1total", "compressor2total",
        ]:
            if key in cmap:
                energy_col = cmap[key]
                break

        # Fallback: a column containing energy or total, but not power.
        if energy_col is None:
            for k, c in cmap.items():
                if ("energy" in k or "total" in k) and "power" not in k:
                    energy_col = c
                    break

        apower_col = None
        for key in ["apower", "activepower", "power", "p", "watt"]:
            if key in cmap:
                apower_col = cmap[key]
                break

        # Fallback: a column containing power.
        if apower_col is None:
            for k, c in cmap.items():
                if "power" in k:
                    apower_col = c
                    break

        if energy_col is None and apower_col is None:
            continue

        out = pd.DataFrame()
        ts_raw = raw[ts_col].astype(str).str.strip()
        has_tz_hint = ts_raw.str.contains(r"(Z$|[+-]\d{2}:?\d{2}$)", regex=True, na=False).any()

        if has_tz_hint:
            parsed_utc = pd.to_datetime(ts_raw, errors="coerce", utc=True)
            utc_naive = parsed_utc.dt.tz_convert(None)
            out["Parsed_Time_UTC_Naive"] = utc_naive

            offset_h = globals().get("LOCAL_UTC_OFFSET_HOURS", None)
            if offset_h is None:
                # Keep old default as only a first guess; inference will also
                # try candidate offsets 0, 1, 2, 3.
                offset_h = 1
            offset_h = float(offset_h)
            out["Parsed_Time"] = utc_naive + pd.to_timedelta(offset_h, unit="h")
            out["Parsed_Time_Offset_Hours"] = offset_h
        else:
            out["Parsed_Time"] = pd.to_datetime(ts_raw, errors="coerce", dayfirst=True)

        out["Energy_Value_Num"] = _num_series(raw, energy_col)
        out["APower_Num"] = _num_series(raw, apower_col, default=0.0).fillna(0.0)
        out["EnergyType"] = "Grid"
        out["Row_Order"] = range(len(out))
        out["Raw_Energy_File"] = str(path)

        out = out.dropna(subset=["Parsed_Time"])
        if out.empty:
            continue

        if bool(globals().get("DEBUG_INITIAL_OFF_INFERENCE", False)):
            print(
                f"[initial-off] {asset_name}: using raw energy {path}, "
                f"time_col={ts_col}, energy_col={energy_col}, power_col={apower_col}"
            )

        return out.sort_values(["Parsed_Time", "Row_Order"], kind="mergesort").reset_index(drop=True)

    if bool(globals().get("DEBUG_INITIAL_OFF_INFERENCE", False)):
        print(f"[initial-off] {asset_name}: no readable raw energy table among candidates.")
    return None

def _strip_asset_prefix(label: str, asset_name: str):
    label = str(label).strip()
    asset_name = str(asset_name).strip()

    if not asset_name:
        return label

    label_tokens = label.split()

    for k in range(len(label_tokens), 0, -1):
        prefix = " ".join(label_tokens[:k])
        rest = " ".join(label_tokens[k:]).strip()
        if rest and _norm(prefix) == _norm(asset_name):
            return rest

    return label


def _phase_from_event(event_text):
    s = str(event_text).strip().lower()
    if s in {"start", "begin"}:
        return "Begin"
    if s in {"end", "finish", "complete", "completed"}:
        return "End"
    return None


def _extract_state_and_phase(row, asset_name=""):
    """
    General parser.

    Supports:
      Event = "Idle Begin"
      Event = "AGVHigh Idle Begin"
      Event = "AGV High Charging Begin"
      Event = "Start" / "End" with Asset or State column carrying the state label
    """
    event_text = str(getattr(row, "Event", "")).strip()

    m = STATE_PHASE_RE.match(event_text)
    if m:
        label = m.group("label").strip()
        phase = m.group("phase").title()
        state = _strip_asset_prefix(label, asset_name).strip()
        return (state, phase) if state else (None, None)

    phase = _phase_from_event(event_text)
    if phase:
        # If Event is only Start/End, take the state label from State first, then Asset.
        state_label = ""
        if hasattr(row, "State"):
            state_label = str(getattr(row, "State", "")).strip()
        if not state_label and hasattr(row, "Asset"):
            state_label = str(getattr(row, "Asset", "")).strip()

        state = _strip_asset_prefix(state_label, asset_name).strip()
        return (state, phase) if state else (None, None)

    return None, None


def _mode_clean(values):
    vals = [
        str(v).strip()
        for v in values
        if str(v).strip() and str(v).strip() not in {"-", "NA", "nan", "None"}
    ]
    if not vals:
        return ""
    return Counter(vals).most_common(1)[0][0]


# ------------------------------------------------------------
# Initial-Off inference from energy evidence
# ------------------------------------------------------------
def _available_state_words_for_initial_off():
    return {
        str(x).strip().lower()
        for x in globals().get("ASSET_AVAILABLE_STATES", ["Idle", "Ready", "Standby", "Available"])
    }


def _off_state_words_for_initial_off():
    return {
        str(x).strip().lower()
        for x in globals().get("ASSET_OFF_STATES", ["Off"])
    }


def _is_available_state_for_initial_off(state):
    s = str(state).strip().lower()
    words = s.split()
    available_words = _available_state_words_for_initial_off()
    return s in available_words or (bool(words) and words[-1] in available_words)


def _is_off_state_for_initial_off(state):
    s = str(state).strip().lower()
    words = s.split()
    off_words = _off_state_words_for_initial_off()
    return s in off_words or (bool(words) and words[-1] in off_words)



def _infer_initial_off_intervals_from_energy(asset_df, intervals, asset_name="", raw_energy_df=None):
    """
    Data-driven initial-Off inference.

    If the first extracted state of an asset run is Idle/Ready/Standby, but the
    energy meter is flat or power is zero at the beginning and starts moving
    later inside that first available-state interval, split the interval as:

        Off  : first_available_start -> first_energy_or_power_movement
        Idle : first_energy_or_power_movement -> original_available_end

    Generic rules:
      - no asset names are hard-coded;
      - raw energy data is preferred when available;
      - APower-only raw data is accepted;
      - timezone offsets are tried automatically for UTC-stamped raw files.
    """
    if not bool(globals().get("INFER_INITIAL_OFF_FROM_FLAT_ENERGY", True)):
        return intervals

    if intervals is None or intervals.empty:
        return intervals

    if asset_df is None or getattr(asset_df, "empty", True):
        return intervals

    required_interval_cols = {"Run_ID", "State", "Start", "End"}
    if not required_interval_cols.issubset(set(intervals.columns)):
        return intervals

    required_asset_cols = {"Asset_Run_ID", "Parsed_Time", "Energy_Value_Num"}
    if not required_asset_cols.issubset(set(asset_df.columns)):
        return intervals

    eps = float(globals().get("INITIAL_OFF_ENERGY_EPS", 1e-9))
    apower_eps = float(globals().get("INITIAL_OFF_APOWER_EPS", 1e-6))
    min_duration_s = float(globals().get("INITIAL_OFF_MIN_DURATION_S", 1.0))

    out = intervals.copy()

    if "Interval_Order" not in out.columns:
        out["Interval_Order"] = range(len(out))

    out["Start"] = pd.to_datetime(out["Start"], errors="coerce")
    out["End"] = pd.to_datetime(out["End"], errors="coerce")

    asset_rows_all = asset_df.copy()
    asset_rows_all["Parsed_Time"] = pd.to_datetime(asset_rows_all["Parsed_Time"], errors="coerce")

    if "Is_New_Run_Marker" in asset_rows_all.columns:
        asset_rows_all = asset_rows_all[~asset_rows_all["Is_New_Run_Marker"].astype(bool)]

    energy_rows_all = None
    if raw_energy_df is not None and not getattr(raw_energy_df, "empty", True):
        energy_rows_all = raw_energy_df.copy()
        if "Energy_Value_Num" not in energy_rows_all.columns:
            energy_rows_all["Energy_Value_Num"] = float("nan")
        if "APower_Num" not in energy_rows_all.columns:
            energy_rows_all["APower_Num"] = 0.0
        if "Row_Order" not in energy_rows_all.columns:
            energy_rows_all["Row_Order"] = range(len(energy_rows_all))
        energy_rows_all["Parsed_Time"] = pd.to_datetime(energy_rows_all["Parsed_Time"], errors="coerce")
        if "Parsed_Time_UTC_Naive" in energy_rows_all.columns:
            energy_rows_all["Parsed_Time_UTC_Naive"] = pd.to_datetime(
                energy_rows_all["Parsed_Time_UTC_Naive"], errors="coerce"
            )
        energy_rows_all = energy_rows_all.dropna(subset=["Parsed_Time"])

    def _candidate_offset_hours():
        vals = []
        raw = globals().get("LOCAL_UTC_OFFSET_HOURS", None)
        if raw is not None:
            try:
                vals.append(float(raw))
            except Exception:
                pass

        raw_list = globals().get("LOCAL_UTC_OFFSET_HOURS_CANDIDATES", None)
        if raw_list is not None:
            try:
                for x in list(raw_list):
                    vals.append(float(x))
            except Exception:
                pass

        # Generic fallback candidates. This avoids hard-coding an asset name;
        # it only handles UTC/local-time conventions.
        vals.extend([0.0, 1.0, 2.0, 3.0, -1.0])

        seen = set()
        out_vals = []
        for v in vals:
            key = round(float(v), 6)
            if key not in seen:
                seen.add(key)
                out_vals.append(float(v))
        return out_vals

    def _rows_in_window(first_start, first_end, run_id):
        candidates = []

        if energy_rows_all is not None and not energy_rows_all.empty:
            # First try the already-parsed time.
            candidates.append(("raw_default", energy_rows_all.copy()))

            # If source had timezone, try several UTC offsets too.
            if "Parsed_Time_UTC_Naive" in energy_rows_all.columns:
                base = energy_rows_all.dropna(subset=["Parsed_Time_UTC_Naive"]).copy()
                for off_h in _candidate_offset_hours():
                    shifted = base.copy()
                    shifted["Parsed_Time"] = shifted["Parsed_Time_UTC_Naive"] + pd.to_timedelta(off_h, unit="h")
                    candidates.append((f"raw_utc_offset_{off_h:g}", shifted))
        else:
            candidates.append(("asset_log", asset_rows_all[asset_rows_all["Asset_Run_ID"].eq(run_id)].copy()))

        best = None
        best_name = None
        best_score = -1

        for name, cand in candidates:
            cand = cand.dropna(subset=["Parsed_Time"]).copy()
            cand = cand[
                (cand["Parsed_Time"] >= first_start)
                & (cand["Parsed_Time"] <= first_end)
            ].copy()

            if cand.empty:
                continue

            if "Row_Order" in cand.columns:
                cand = cand.sort_values(["Parsed_Time", "Row_Order"], kind="mergesort")
            else:
                cand = cand.sort_values("Parsed_Time", kind="mergesort")

            # Score by number of rows and whether there is power/energy evidence.
            has_power = False
            try:
                has_power = bool((cand["APower_Num"].abs() > apower_eps).any())
            except Exception:
                pass

            has_energy = False
            try:
                ev = pd.to_numeric(cand["Energy_Value_Num"], errors="coerce").dropna()
                has_energy = bool(len(ev) >= 2 and abs(float(ev.iloc[-1]) - float(ev.iloc[0])) > eps)
            except Exception:
                pass

            score = len(cand) + (100000 if has_power or has_energy else 0)
            if score > best_score:
                best = cand
                best_name = name
                best_score = score

        if bool(globals().get("DEBUG_INITIAL_OFF_INFERENCE", False)):
            if best is None:
                print(f"[initial-off] {asset_name}: no energy rows in first interval {first_start} -> {first_end}")
            else:
                print(f"[initial-off] {asset_name}: selected {best_name} with {len(best)} rows in first interval")

        return best

    new_rows = []

    for run_id, g in out.groupby("Run_ID", sort=False):
        g = g.sort_values(["Start", "Interval_Order"], kind="mergesort")
        if g.empty:
            continue

        first_idx = g.index[0]
        first = out.loc[first_idx].copy()
        first_state = str(first.get("State", "")).strip()

        # Only infer Off before an available/idle-like first state.
        if not _is_available_state_for_initial_off(first_state):
            continue
        if _is_off_state_for_initial_off(first_state):
            continue

        first_start = first.get("Start", pd.NaT)
        first_end = first.get("End", pd.NaT)
        if pd.isna(first_start) or pd.isna(first_end) or first_end <= first_start:
            continue

        # Do not insert if this run already has an Off interval at the beginning.
        already_has_initial_off = False
        for _, rr in g.iterrows():
            st = rr.get("State", "")
            if not _is_off_state_for_initial_off(st):
                continue
            st_start = pd.to_datetime(rr.get("Start", pd.NaT), errors="coerce")
            if pd.notna(st_start) and st_start <= first_start:
                already_has_initial_off = True
                break
        if already_has_initial_off:
            continue

        run_asset_rows = _rows_in_window(first_start, first_end, run_id)
        if run_asset_rows is None or run_asset_rows.empty:
            continue

        # Baseline energy at the beginning of the first available interval.
        ev_series = pd.to_numeric(run_asset_rows.get("Energy_Value_Num", pd.Series(dtype=float)), errors="coerce")
        has_energy_values = bool(ev_series.notna().any())

        if has_energy_values:
            baseline_value = float(ev_series.dropna().iloc[0])
        else:
            baseline_value = 0.0

        inside = run_asset_rows[
            (run_asset_rows["Parsed_Time"] > first_start)
            & (run_asset_rows["Parsed_Time"] <= first_end)
        ].copy()

        if inside.empty:
            continue

        on_row = None
        for _, rr in inside.iterrows():
            try:
                val = float(rr.get("Energy_Value_Num"))
            except Exception:
                val = float("nan")

            try:
                apower = float(rr.get("APower_Num", 0.0))
            except Exception:
                apower = 0.0

            energy_moved = False
            if pd.notna(val) and has_energy_values:
                energy_moved = (
                    abs(val - baseline_value) > eps
                    or (abs(baseline_value) <= eps and abs(val) > eps)
                )

            power_on = abs(apower) > apower_eps

            if power_on or energy_moved:
                on_row = rr
                break

        if on_row is None:
            continue

        off_end = pd.to_datetime(on_row.get("Parsed_Time"), errors="coerce")
        if pd.isna(off_end) or off_end <= first_start or off_end >= first_end:
            continue

        off_duration = (off_end - first_start).total_seconds()
        if off_duration < min_duration_s:
            continue

        try:
            on_value = float(on_row.get("Energy_Value_Num"))
        except Exception:
            on_value = baseline_value

        if not pd.notna(on_value):
            on_value = baseline_value

        on_energy_type = str(on_row.get("EnergyType", first.get("EnergyType", ""))).strip()
        if not on_energy_type:
            on_energy_type = str(first.get("EnergyType", "")).strip()

        off_row = first.copy()
        off_row["State"] = "Off"
        off_row["Start"] = first_start
        off_row["End"] = off_end
        off_row["Duration_s"] = off_duration
        off_row["EnergyType"] = str(first.get("EnergyType", on_energy_type)).strip() or on_energy_type
        off_row["Begin_Value"] = baseline_value
        off_row["End_Value"] = on_value
        off_row["Delta_Value"] = on_value - baseline_value
        off_row["Request_Time"] = pd.NaT
        off_row["Request_EnergyType"] = ""
        off_row["Request_Value"] = float("nan")
        off_row["Exit_Time"] = pd.NaT
        off_row["Exit_EnergyType"] = ""
        off_row["Exit_Value"] = float("nan")
        off_row["Interval_Order"] = float(first.get("Interval_Order", 0)) - 0.5
        off_row["Initial_Off_Inferred"] = True
        off_row["Initial_Off_Source"] = "energy_or_power_flat_until_first_movement"
        new_rows.append(off_row)

        if bool(globals().get("DEBUG_INITIAL_OFF_INFERENCE", False)):
            print(
                f"[initial-off] {asset_name}: inserted Off "
                f"{first_start} -> {off_end} before {first_state}"
            )

        # Shift the original first available interval to start when the asset really turns on.
        out.at[first_idx, "Start"] = off_end
        out.at[first_idx, "Duration_s"] = (first_end - off_end).total_seconds()
        out.at[first_idx, "Begin_Value"] = on_value
        try:
            end_value = float(out.at[first_idx, "End_Value"])
            out.at[first_idx, "Delta_Value"] = end_value - on_value
        except Exception:
            pass

        if not str(out.at[first_idx, "EnergyType"]).strip():
            out.at[first_idx, "EnergyType"] = on_energy_type

    if not new_rows:
        return out

    out = pd.concat([pd.DataFrame(new_rows), out], ignore_index=True, sort=False)
    out = out.sort_values(["Run_ID", "Start", "Interval_Order"], kind="mergesort")
    return out.reset_index(drop=True)


def _infer_available_off_splits_from_energy(asset_df, intervals, asset_name="", raw_energy_df=None):
    """
    Data-driven Off/available splitting from raw power evidence.

    This generalizes the initial-Off rule:
      - If an available state (Idle/Ready/Standby/Available) starts while raw
        power is zero/flat, the beginning of that interval is treated as Off.
      - If raw power becomes zero again before the available interval ends, the
        ending part is treated as Off.

    It is not hard-coded for NIR, Tablet Press, or any other asset.
    It only uses state labels, timestamps, and raw power/energy movement.
    """
    if not bool(globals().get("INFER_OFF_FROM_RAW_POWER", True)):
        return intervals

    if intervals is None or getattr(intervals, "empty", True):
        return intervals

    required_cols = {"Run_ID", "State", "Start", "End"}
    if not required_cols.issubset(set(intervals.columns)):
        return intervals

    # Prefer raw high-frequency energy data. If it is not available, keep the
    # original intervals unchanged; generated asset logs do not contain enough
    # information to split a long Idle interval internally.
    if raw_energy_df is None or getattr(raw_energy_df, "empty", True):
        return intervals

    # If the asset log already contains explicit non-available operational
    # states such as Initialisation or Preheat, keep those observed states as
    # authoritative. This prevents raw meter noise/gaps from inserting extra
    # Off loops into already detailed behavior models such as Granulator.
    process_capable = {str(x).strip().lower() for x in globals().get("PROCESS_CAPABLE_STATES", ["Active", "Operation"])}
    available_words = _available_state_words_for_initial_off()
    off_words = _off_state_words_for_initial_off()
    explicit_non_available_states = set()
    for st in intervals["State"].dropna().astype(str).tolist():
        s = st.strip().lower()
        words = s.split()
        last = words[-1] if words else s
        if s in process_capable or last in process_capable:
            continue
        if s in available_words or last in available_words:
            continue
        if s in off_words or last in off_words:
            continue
        explicit_non_available_states.add(s)

    if explicit_non_available_states:
        if bool(globals().get("DEBUG_INITIAL_OFF_INFERENCE", False)):
            print(
                f"[initial/off-power] {asset_name}: skipped raw-power Off inference "
                f"because explicit asset states exist: {sorted(explicit_non_available_states)}"
            )
        return intervals

    eps_power = float(globals().get("INITIAL_OFF_APOWER_EPS", 1e-6))
    eps_energy = float(globals().get("INITIAL_OFF_ENERGY_EPS", 1e-9))
    min_duration_s = float(globals().get("INITIAL_OFF_MIN_DURATION_S", 1.0))

    energy_rows = raw_energy_df.copy()

    # Use one dataset-level timestamp convention. Do not auto-select among
    # several offsets based on row counts, because that can align the wrong
    # local time window. Default is +1 hour, matching the generated INO logs.
    if "Parsed_Time_UTC_Naive" in energy_rows.columns:
        offset_h = float(globals().get("LOCAL_UTC_OFFSET_HOURS", 1))
        energy_rows["Parsed_Time"] = (
            pd.to_datetime(energy_rows["Parsed_Time_UTC_Naive"], errors="coerce")
            + pd.to_timedelta(offset_h, unit="h")
        )
    else:
        energy_rows["Parsed_Time"] = pd.to_datetime(energy_rows.get("Parsed_Time"), errors="coerce")

    if "APower_Num" not in energy_rows.columns:
        energy_rows["APower_Num"] = 0.0
    if "Energy_Value_Num" not in energy_rows.columns:
        energy_rows["Energy_Value_Num"] = float("nan")
    if "Row_Order" not in energy_rows.columns:
        energy_rows["Row_Order"] = range(len(energy_rows))

    energy_rows = energy_rows.dropna(subset=["Parsed_Time"]).copy()
    if energy_rows.empty:
        return intervals

    intervals2 = intervals.copy()
    intervals2["Start"] = pd.to_datetime(intervals2["Start"], errors="coerce")
    intervals2["End"] = pd.to_datetime(intervals2["End"], errors="coerce")

    if "Interval_Order" not in intervals2.columns:
        intervals2["Interval_Order"] = range(len(intervals2))

    def _clean_num(v, default=float("nan")):
        try:
            return float(v)
        except Exception:
            return default

    def _state_segments_from_power(rows, start, end):
        """Return [(state_kind, seg_start, seg_end, begin_value, end_value)].

        state_kind is either "Off" or "Available".
        """
        rows = rows.copy()
        rows = rows[(rows["Parsed_Time"] >= start) & (rows["Parsed_Time"] <= end)].copy()
        if rows.empty:
            return None

        rows = rows.sort_values(["Parsed_Time", "Row_Order"], kind="mergesort").reset_index(drop=True)

        power = pd.to_numeric(rows["APower_Num"], errors="coerce").fillna(0.0).abs()
        energy = pd.to_numeric(rows["Energy_Value_Num"], errors="coerce")

        # Primary signal: APower.
        if power.notna().any() and bool((power > eps_power).any()):
            is_on = power > eps_power
        else:
            # Fallback: cumulative energy movement. This supports raw tables that
            # have total energy but no reliable APower column.
            ev = energy.copy()
            if ev.notna().sum() >= 2:
                diff = ev.ffill().diff().abs().fillna(0.0)
                is_on = diff > eps_energy
                # Mark a point after movement as on too, so a single changing
                # sample does not create a zero-length available segment.
                is_on = is_on | is_on.shift(-1, fill_value=False)
            else:
                return None

        if not bool(is_on.any()):
            begin_value = _clean_num(energy.dropna().iloc[0]) if energy.notna().any() else float("nan")
            end_value = _clean_num(energy.dropna().iloc[-1]) if energy.notna().any() else begin_value
            return [("Off", start, end, begin_value, end_value)]

        # Build event points at interval boundaries and at every observed on/off change.
        points = []
        first_row = rows.iloc[0]
        first_state_on = bool(is_on.iloc[0])
        points.append((start, first_state_on, _clean_num(first_row.get("Energy_Value_Num"))))

        prev = first_state_on
        for i in range(1, len(rows)):
            cur = bool(is_on.iloc[i])
            if cur != prev:
                rr = rows.iloc[i]
                points.append((rr["Parsed_Time"], cur, _clean_num(rr.get("Energy_Value_Num"))))
                prev = cur

        last_row = rows.iloc[-1]
        points.append((end, None, _clean_num(last_row.get("Energy_Value_Num"))))

        segments = []
        for i in range(len(points) - 1):
            seg_start, seg_is_on, begin_val = points[i]
            seg_end, _next_state, end_val = points[i + 1]
            if pd.isna(seg_start) or pd.isna(seg_end) or seg_end <= seg_start:
                continue
            if (seg_end - seg_start).total_seconds() < min_duration_s:
                continue
            kind = "Available" if seg_is_on else "Off"
            segments.append((kind, seg_start, seg_end, begin_val, end_val))

        return segments or None

    out_rows = []
    added_any = False

    for _, row in intervals2.iterrows():
        state = str(row.get("State", "")).strip()
        start = row.get("Start", pd.NaT)
        end = row.get("End", pd.NaT)

        if pd.isna(start) or pd.isna(end) or end <= start:
            out_rows.append(row)
            continue

        if not _is_available_state_for_initial_off(state) or _is_off_state_for_initial_off(state):
            out_rows.append(row)
            continue

        segments = _state_segments_from_power(energy_rows, start, end)
        if not segments:
            out_rows.append(row)
            continue

        # If the whole interval remains available, keep the original row.
        if len(segments) == 1 and segments[0][0] == "Available":
            out_rows.append(row)
            continue

        base_order = float(row.get("Interval_Order", 0))
        segment_index = 0
        for kind, seg_start, seg_end, begin_val, end_val in segments:
            new_row = row.copy()
            if kind == "Off":
                new_row["State"] = "Off"
                new_row["Inferred_Off_From_Raw_Power"] = True
                added_any = True
            else:
                new_row["State"] = state
                new_row["Inferred_Off_From_Raw_Power"] = False

            new_row["Start"] = seg_start
            new_row["End"] = seg_end
            new_row["Duration_s"] = (seg_end - seg_start).total_seconds()
            new_row["Begin_Value"] = begin_val
            new_row["End_Value"] = end_val
            try:
                new_row["Delta_Value"] = float(end_val) - float(begin_val)
            except Exception:
                new_row["Delta_Value"] = float("nan")

            new_row["Interval_Order"] = base_order + (segment_index / 10.0)
            segment_index += 1
            out_rows.append(new_row)

        if bool(globals().get("DEBUG_INITIAL_OFF_INFERENCE", False)):
            pretty = ", ".join(
                f"{kind}:{seg_start}->{seg_end}" for kind, seg_start, seg_end, _bv, _ev in segments
            )
            print(f"[initial/off-power] {asset_name}: split {state} {start}->{end} into {pretty}")

    if not added_any:
        return intervals2.reset_index(drop=True)

    result = pd.DataFrame(out_rows)
    sort_cols = ["Run_ID", "Start"]
    if "Interval_Order" in result.columns:
        sort_cols.append("Interval_Order")
    result = result.sort_values(sort_cols, kind="mergesort").reset_index(drop=True)
    return result

def _build_state_intervals(asset_df, asset_name, raw_energy_df=None):
    open_stacks = defaultdict(list)
    pending_requests = defaultdict(list)
    intervals = []

    def _state_from_request_event(event_text):
        """
        Example:
          AGV1 Charging Request -> AGV1 Charging
          AGV2 Charging Request -> AGV2 Charging
        """
        s = str(event_text).strip()
        m = re.match(r"^(?P<label>.+?)\s+Request$", s, flags=re.IGNORECASE)
        if not m:
            return None

        label = m.group("label").strip()
        state = _strip_asset_prefix(label, asset_name).strip()
        return state or None

    def _next_available_battery_row(after_ts, run_id=None):
        """
        For Charging -> Idle, find the first following available-state Begin row
        with a battery-like energy type. This captures the battery level when
        the asset leaves charging.

        If the asset log is split by NEW markers, search only inside the same
        asset run so a charging interval cannot look into the next merged run.
        """
        if pd.isna(after_ts):
            return None

        candidates = asset_df[
            (asset_df["Parsed_Time"].notna())
            & (asset_df["Parsed_Time"] >= after_ts)
        ].copy()

        if run_id is not None and "Asset_Run_ID" in candidates.columns:
            candidates = candidates[candidates["Asset_Run_ID"] == run_id]

        if "Is_New_Run_Marker" in candidates.columns:
            candidates = candidates[~candidates["Is_New_Run_Marker"].astype(bool)]

        for rr in candidates.itertuples(index=False):
            state, phase = _extract_state_and_phase(rr, asset_name=asset_name)

            if not state or phase != "Begin":
                continue

            words = state.lower().split()
            is_available = state.lower() in {"idle", "ready", "standby", "available"} or (
                bool(words) and words[-1] in {"idle", "ready", "standby", "available"}
            )

            etype = str(getattr(rr, "EnergyType", "")).strip()
            if is_available and "battery" in etype.lower():
                return rr

        return None

    last_run_id = None

    for row in asset_df.itertuples(index=False):
        event_text = str(getattr(row, "Event", "")).strip()
        run_id = getattr(row, "Asset_Run_ID", 0)

        # NEW is a hard run boundary inside a merged asset-log file.
        # Do not keep open intervals or requests across this boundary.
        if bool(getattr(row, "Is_New_Run_Marker", False)) or _is_new_asset_run_marker(event_text):
            open_stacks.clear()
            pending_requests.clear()
            last_run_id = run_id
            continue

        if last_run_id is not None and run_id != last_run_id:
            open_stacks.clear()
            pending_requests.clear()
        last_run_id = run_id

        ts = getattr(row, "Parsed_Time", pd.NaT)
        energy_type = getattr(row, "EnergyType", "")
        energy_value = getattr(row, "Energy_Value_Num", float("nan"))

        # Immediate request event, not an interval itself:
        #   AGV1 Charging Request
        request_state = _state_from_request_event(event_text)
        if request_state:
            pending_requests[request_state].append((ts, energy_type, energy_value))
            continue

        state, phase = _extract_state_and_phase(row, asset_name=asset_name)

        if not state:
            continue

        if phase == "Begin":
            request_info = None

            # Attach the most recent matching request to a Charging interval.
            if "charging" in state.lower() and pending_requests.get(state):
                request_info = pending_requests[state].pop(0)

            open_stacks[state].append((ts, energy_type, energy_value, request_info))

        elif phase == "End":
            if open_stacks[state]:
                start_ts, start_energy, start_energy_value, request_info = open_stacks[state].pop(0)

                duration_s = float("nan")
                if pd.notna(start_ts) and pd.notna(ts):
                    duration_s = (ts - start_ts).total_seconds()

                end_energy_value = energy_value
                delta_value = float("nan")

                try:
                    if pd.notna(start_energy_value) and pd.notna(end_energy_value):
                        delta_value = float(end_energy_value) - float(start_energy_value)
                except Exception:
                    delta_value = float("nan")

                request_ts = pd.NaT
                request_energy_type = ""
                request_energy_value = float("nan")

                if request_info is not None:
                    request_ts, request_energy_type, request_energy_value = request_info

                exit_ts = pd.NaT
                exit_energy_type = ""
                exit_energy_value = float("nan")

                if "charging" in state.lower():
                    exit_row = _next_available_battery_row(ts, run_id=run_id)
                    if exit_row is not None:
                        exit_ts = getattr(exit_row, "Parsed_Time", pd.NaT)
                        exit_energy_type = getattr(exit_row, "EnergyType", "")
                        exit_energy_value = getattr(exit_row, "Energy_Value_Num", float("nan"))

                intervals.append({
                    "Run_ID": run_id,
                    "State": state,
                    "Start": start_ts,
                    "End": ts,
                    "Duration_s": duration_s,
                    "EnergyType": start_energy or energy_type,
                    "Begin_Value": start_energy_value,
                    "End_Value": end_energy_value,
                    "Delta_Value": delta_value,

                    # Request-based battery values for Charging logic.
                    "Request_Time": request_ts,
                    "Request_EnergyType": request_energy_type,
                    "Request_Value": request_energy_value,

                    # Battery value/source when charging ends and the asset returns to idle.
                    "Exit_Time": exit_ts,
                    "Exit_EnergyType": exit_energy_type,
                    "Exit_Value": exit_energy_value,
                })

    if not intervals:
        return pd.DataFrame(columns=[
            "Run_ID", "State", "Start", "End", "Duration_s",
            "EnergyType", "Begin_Value", "End_Value", "Delta_Value",
            "Request_Time", "Request_EnergyType", "Request_Value",
            "Exit_Time", "Exit_EnergyType", "Exit_Value",
        ])

    out = pd.DataFrame(intervals)
    if "Run_ID" not in out.columns:
        out["Run_ID"] = 0

    # Keep the observed asset-state intervals unchanged.
    # Process-triggered Off/Idle integration is handled later in
    # control_flow_construction.py using the main process event log and this
    # asset-state interval table. We intentionally do not split asset intervals
    # using raw energy/power files here.

    if "Start" in out.columns and out["Start"].notna().any():
        sort_cols = ["Run_ID", "Start"]
        if "Interval_Order" in out.columns:
            sort_cols.append("Interval_Order")
        out = out.sort_values(sort_cols, kind="mergesort")
    else:
        out = out.sort_values(["Run_ID"], kind="mergesort")
    return out.reset_index(drop=True)


def _discover_asset_log_paths(asset_log_dirs=None, patterns=None):
    if asset_log_dirs is None:
        asset_log_dirs = ASSET_LOG_DIRS
    if patterns is None:
        patterns = ASSET_LOG_PATTERNS

    paths = []
    for folder in asset_log_dirs:
        folder = Path(folder)
        if not folder.exists():
            continue

        for pattern in patterns:
            for p in folder.glob(pattern):
                if not p.is_file() or p.suffix.lower() != ".csv":
                    continue

                lname = p.name.lower()

                # Avoid reading main process logs.
                if lname in {"event log.csv", "event log - transformed.csv"}:
                    continue
                if "transformed" in lname:
                    continue

                # In root folder, accept likely asset logs only.
                if folder == Path(".") and "event_log" not in lname and "asset" not in lname:
                    continue

                paths.append(p)

    return sorted(set(paths), key=lambda x: str(x).lower())


def extract_asset_behaviors(asset_log_dirs=None, patterns=None):
    behaviors = {}
    paths = _discover_asset_log_paths(asset_log_dirs, patterns)

    if not paths:
        print("[asset_behavior_extraction] No asset logs found.")
        return behaviors

    for path in paths:
        try:
            df = _read_asset_log(path)
        except Exception as e:
            print(f"[asset_behavior_extraction] Skipped {path.name}: {e}")
            continue

        # Prefer the resource name from the asset log itself. If it is missing,
        # fall back to the filename mapping. This keeps both MOL and
        # battery-aware logs compatible without hard-coding new names.
        asset_name = _asset_name_from_df(df, _display_asset_from_filename(path))

        # Process each file as one asset behavior. This avoids confusing state labels
        # in the Event column with the asset name.
        #
        # IMPORTANT:
        # Off-state integration is based only on the main process event log and
        # the asset state log. Do not infer Off states from raw/high-frequency
        # energy files here.
        raw_energy_df = None
        intervals = _build_state_intervals(df, asset_name=asset_name, raw_energy_df=raw_energy_df)

        if intervals.empty:
            # Keep empty behavior only for diagnostics; drawing skips it.
            behaviors[asset_name] = {
                "states": [],
                "intervals": intervals,
                "edges": [],
                "energy_by_state": {},
                "process_capable_states": sorted(PROCESS_CAPABLE_STATES),
                "source_file": str(path),
                "aliases": _asset_name_aliases(path, asset_name),
            }
            continue

        states = sorted(intervals["State"].dropna().astype(str).str.strip().unique())

        edge_counts = Counter()
        ordered = intervals.copy()
        if "Run_ID" not in ordered.columns:
            ordered["Run_ID"] = 0
        if "Start" in ordered.columns and ordered["Start"].notna().any():
            ordered = ordered.sort_values(["Run_ID", "Start"], kind="mergesort")
        else:
            ordered = ordered.sort_values(["Run_ID"], kind="mergesort")
        ordered = ordered.reset_index(drop=True)

        # Build asset-behavior edges inside each independent asset run only.
        # Never connect the last interval before a NEW marker to the first
        # interval after the marker.
        for _run_id, run_ordered in ordered.groupby("Run_ID", sort=False):
            run_ordered = run_ordered.reset_index(drop=True)
            for i in range(len(run_ordered) - 1):
                s1 = str(run_ordered.loc[i, "State"]).strip()
                s2 = str(run_ordered.loc[i + 1, "State"]).strip()
                if s1 and s2 and s1 != s2:
                    edge_counts[(s1, s2)] += 1

        edges = [
            {"source": src, "target": dst, "count": cnt}
            for (src, dst), cnt in edge_counts.items()
        ]

        energy_by_state = {
            st: _mode_clean(ordered.loc[ordered["State"] == st, "EnergyType"].tolist())
            for st in states
        }

        behaviors[asset_name] = {
            "states": states,
            "intervals": ordered,
            "edges": edges,
            "energy_by_state": energy_by_state,
            "process_capable_states": sorted(PROCESS_CAPABLE_STATES),
            "source_file": str(path),
            "asset_run_count": int(ordered["Run_ID"].nunique()) if "Run_ID" in ordered.columns else 1,
            "aliases": _asset_name_aliases(path, asset_name),
        }

    return behaviors


# ------------------------------------------------------------
# Drawing
# ------------------------------------------------------------
def _state_node_id(asset_name, state):
    return f'ab_p_{_norm(asset_name)}_{_norm(state)}'


def _trans_node_id(asset_name, src, dst, i):
    return f'ab_t_{_norm(asset_name)}_{_norm(src)}_{_norm(dst)}_{i}'


def draw_single_asset_behavior(asset_name, model, out_base):
    g = Digraph(comment=f"{asset_name} behavior")
    g.attr(rankdir="LR", splines="true", concentrate="false")
    g.attr("node", fontname="Helvetica")
    g.attr("edge", fontname="Helvetica")

    for state in model.get("states", []):
        nid = _state_node_id(asset_name, state)
        attrs = {
            "shape": "circle",
            "label": state,
            "width": "0.8",
            "height": "0.8",
        }
        if state in PROCESS_CAPABLE_STATES:
            attrs["peripheries"] = "2"

        energy = model.get("energy_by_state", {}).get(state, "")
        if energy:
            attrs["xlabel"] = energy

        g.node(nid, **attrs)

    for i, edge in enumerate(model.get("edges", []), start=1):
        src = edge["source"]
        dst = edge["target"]
        cnt = edge["count"]

        tid = _trans_node_id(asset_name, src, dst, i)
        g.node(tid, label="", shape="box", width="0.15", height="0.45")
        g.edge(_state_node_id(asset_name, src), tid)
        g.edge(tid, _state_node_id(asset_name, dst), xlabel=str(cnt))

    try:
        png_path = g.render(out_base, format="png", cleanup=True, quiet=True)
        print(f"Saved PNG: {png_path}")
        return png_path
    except CalledProcessError:
        pdf_path = g.render(out_base, format="pdf", cleanup=True, quiet=True)
        print(f"Saved PDF (Graphviz PNG unavailable): {pdf_path}")
        return pdf_path


def draw_all_asset_behaviors(asset_behaviors, out_dir=Path("figs") / "asset_behaviors"):
    out_dir.mkdir(parents=True, exist_ok=True)

    outputs = {}
    for asset_name, model in asset_behaviors.items():
        if not model.get("states"):
            continue
        out_base = out_dir / f"{_norm(asset_name)}_behavior"
        outputs[asset_name] = draw_single_asset_behavior(asset_name, model, str(out_base))

    return outputs


def add_asset_behavior_clusters(dot, asset_behaviors, asset_anchor_map=None, connect=False):
    """
    Add asset behavior mini-graphs into an existing Graphviz graph.

    connect=False keeps these as visual overlays only.
    No core PN arcs are changed.
    """
    if not asset_behaviors:
        return

    asset_anchor_map = asset_anchor_map or {}

    for idx, (asset_name, model) in enumerate(asset_behaviors.items(), start=1):
        if not model.get("states"):
            continue

        cluster_name = f"cluster_asset_behavior_{idx}"
        with dot.subgraph(name=cluster_name) as c:
            c.attr(label=f"{asset_name} behavior", color="gray70", style="rounded")

            # A weak rank hint only.
            if idx % 2 == 1:
                c.attr(rank="source")
            else:
                c.attr(rank="sink")

            for state in model["states"]:
                nid = _state_node_id(asset_name, state)
                attrs = {
                    "shape": "circle",
                    "label": state,
                    "width": "0.6",
                    "height": "0.6",
                }
                if state in PROCESS_CAPABLE_STATES:
                    attrs["peripheries"] = "2"

                energy = model.get("energy_by_state", {}).get(state, "")
                if energy:
                    attrs["xlabel"] = energy

                c.node(nid, **attrs)

            for j, edge in enumerate(model.get("edges", []), start=1):
                src = edge["source"]
                dst = edge["target"]
                tid = _trans_node_id(asset_name, src, dst, j)
                c.node(tid, label="", shape="box", width="0.12", height="0.35")
                c.edge(_state_node_id(asset_name, src), tid)
                c.edge(tid, _state_node_id(asset_name, dst), xlabel=str(edge["count"]))

        # Optional invisible/dashed layout edge. Disabled unless anchor is explicitly passed.
        anchor = asset_anchor_map.get(asset_name, {})
        main_anchor_node = anchor.get("anchor_node")
        process_state = next((st for st in model["states"] if st in PROCESS_CAPABLE_STATES), None)

        if main_anchor_node and process_state:
            asset_state_node = _state_node_id(asset_name, process_state)
            if connect:
                dot.edge(asset_state_node, main_anchor_node, style="dashed", arrowhead="none")
            else:
                dot.edge(asset_state_node, main_anchor_node, style="invis", weight="5")


# ------------------------------------------------------------
# Execute in pipeline
# ------------------------------------------------------------
ASSET_BEHAVIORS = extract_asset_behaviors()

# Maps normalized aliases to the canonical asset/resource name used by the PN.
# Later pipeline stages may use this without needing to know file-name variants.
ASSET_BEHAVIOR_NAME_MAP = {}
for _asset_name, _model in ASSET_BEHAVIORS.items():
    ASSET_BEHAVIOR_NAME_MAP[_norm(_asset_name)] = _asset_name
    for _alias in _model.get("aliases", []):
        ASSET_BEHAVIOR_NAME_MAP[_norm(_alias)] = _asset_name

ASSET_BEHAVIOR_FIGS = draw_all_asset_behaviors(ASSET_BEHAVIORS)

print("\n--- Asset behaviors extracted ---")
for asset_name, model in ASSET_BEHAVIORS.items():
    print(f"{asset_name}: states={model['states']}")
