# components/time_at_risk_dimension.py
TIME_AT_RISK_DIMENSION_VERSION = "TIME_AT_RISK_RATE_DIMENSION_2026_07_15"
print(f"[time_at_risk_dimension] version: {TIME_AT_RISK_DIMENSION_VERSION}")

from pathlib import Path
import re
import os
import pandas as pd

# -----------------------------------------------------------------------------
# Purpose
# -----------------------------------------------------------------------------
# If the event log contains a column named Time_at_Risk, add a new MDSPN
# dimension named Time_at_Risk.
#
# Rule:
#   Time_at_Risk = 1 for an activity  -> Time_at_Risk C, Rate, 1.0
#   Time_at_Risk = 0 for an activity  -> no contribution
#
# Run this component AFTER multidimensional.py and BEFORE mdpnml_generation.py.
# -----------------------------------------------------------------------------

TIME_AT_RISK_COLUMN = str(globals().get("TIME_AT_RISK_COLUMN", "Time_at_Risk")).strip()
TIME_AT_RISK_DIMENSION = str(globals().get("TIME_AT_RISK_DIMENSION", "Time at Risk")).strip()
TIME_AT_RISK_RATE = float(globals().get("TIME_AT_RISK_RATE", 1.0))

# Optional explicit source files/folders if the normalized df does not contain the column.
# Example in main.py:
#   TIME_AT_RISK_SOURCE_DIRS = ["05- Time at Risk"]
# or
#   TIME_AT_RISK_SOURCE_FILES = ["05- Time at Risk/my_event_log.csv"]
TIME_AT_RISK_SOURCE_DIRS = globals().get(
    "TIME_AT_RISK_SOURCE_DIRS",
    [
        "05- Time at Risk",
        "01-Process Event Logs",
        "Event Logs",
        ".",
    ],
)
TIME_AT_RISK_SOURCE_FILES = globals().get("TIME_AT_RISK_SOURCE_FILES", [])


def _tar_norm_col(x):
    return re.sub(r"[^a-z0-9]", "", str(x).lower())


def _tar_base_event(event_name):
    return re.sub(r"\s+(Begin|End)$", "", str(event_name).strip(), flags=re.IGNORECASE).strip()


def _tar_truthy(value):
    s = str(value).strip()
    if not s:
        return False
    if s.lower() in {"nan", "none", "na", "n/a", "null", "-", "false", "no"}:
        return False
    try:
        return float(s.replace(",", ".")) != 0.0
    except Exception:
        return s.lower() in {"true", "yes", "y", "risk", "at_risk"}


def _tar_find_col(frame, wanted):
    target = _tar_norm_col(wanted)
    for c in frame.columns:
        if _tar_norm_col(c) == target:
            return c
    return None


def _tar_find_event_col(frame):
    for wanted in ["Event", "Activity", "Transition"]:
        col = _tar_find_col(frame, wanted)
        if col is not None:
            return col
    return None


def _tar_risk_map_from_frame(frame, source_name="df"):
    """Return {Base_Event: True} for activities whose Time_at_Risk is 1 anywhere."""
    if frame is None or getattr(frame, "empty", True):
        return {}

    d = frame.copy()
    risk_col = _tar_find_col(d, TIME_AT_RISK_COLUMN)
    if risk_col is None:
        return {}

    if "Base_Event" not in d.columns:
        event_col = _tar_find_event_col(d)
        if event_col is None:
            return {}
        d["Base_Event"] = d[event_col].astype(str).apply(_tar_base_event)

    risk_map = {}
    for _, row in d.iterrows():
        ev = str(row.get("Base_Event", "")).strip()
        if not ev:
            continue
        if _tar_truthy(row.get(risk_col, 0)):
            risk_map[ev] = True

    if risk_map:
        print(f"[time_at_risk_dimension] detected {len(risk_map)} at-risk activities from {source_name}")

    return risk_map


def _tar_read_csv_safely(path):
    path = Path(path)
    for sep in [";", ",", "\t"]:
        try:
            d = pd.read_csv(path, sep=sep, dtype=str, na_filter=False, engine="python")
            d.columns = [str(c).strip().lstrip("\ufeff") for c in d.columns]
            if _tar_find_col(d, TIME_AT_RISK_COLUMN) is not None and _tar_find_event_col(d) is not None:
                return d
        except Exception:
            pass
    return None


def _tar_candidate_files():
    files = []

    raw_files = TIME_AT_RISK_SOURCE_FILES
    if isinstance(raw_files, (str, os.PathLike)):
        raw_files = [raw_files]

    for p in raw_files or []:
        q = Path(p)
        if q.exists() and q.is_file() and q.suffix.lower() == ".csv":
            files.append(q)

    raw_dirs = TIME_AT_RISK_SOURCE_DIRS
    if isinstance(raw_dirs, (str, os.PathLike)):
        raw_dirs = [raw_dirs]

    for d in raw_dirs or []:
        q = Path(d)
        if not q.exists() or not q.is_dir():
            continue
        files.extend(sorted(q.glob("*.csv"), key=lambda x: x.name.lower()))

    # Last fallback: transformed files if the normalizer was changed to keep Time_at_Risk.
    for d in ["Event Log Transformed", "output files"]:
        q = Path(d)
        if q.exists() and q.is_dir():
            files.extend(sorted(q.glob("*.csv"), key=lambda x: x.name.lower()))

    seen = set()
    out = []
    for p in files:
        key = str(p.resolve()) if p.exists() else str(p)
        if key in seen:
            continue
        seen.add(key)
        out.append(p)
    return out


def _tar_risk_map_from_source_files():
    combined = {}
    checked = 0
    used = 0

    for path in _tar_candidate_files():
        checked += 1
        d = _tar_read_csv_safely(path)
        if d is None:
            continue
        m = _tar_risk_map_from_frame(d, source_name=str(path))
        if m:
            combined.update(m)
            used += 1

    if not combined:
        print(
            f"[time_at_risk_dimension] no Time_at_Risk values found in df/clean_run_lib "
            f"or source files. Checked {checked} CSV file(s)."
        )
    elif used:
        print(f"[time_at_risk_dimension] used {used} source file(s) for Time_at_Risk")

    return combined


def _tar_collect_risk_map():
    # 1) Prefer current extracted dataframe if the column survived normalization.
    risk_map = _tar_risk_map_from_frame(globals().get("df", None), source_name="global df")
    if risk_map:
        return risk_map

    # 2) Try cleaned run library.
    crl = globals().get("clean_run_lib", {}) or {}
    if isinstance(crl, dict):
        combined = {}
        for run_id, d in crl.items():
            combined.update(_tar_risk_map_from_frame(d, source_name=f"clean_run_lib[{run_id}]"))
        if combined:
            return combined

    # 3) Fallback to raw/source CSV files.
    return _tar_risk_map_from_source_files()


def _tar_insert_after(cols, new_cols, after_col):
    cols = [c for c in cols if c not in new_cols]
    if after_col in cols:
        idx = cols.index(after_col) + 1
    else:
        idx = len(cols)
    return cols[:idx] + new_cols + cols[idx:]


def _tar_apply_to_mtt(risk_map):
    if "multidim_transition_table" not in globals():
        raise RuntimeError(
            "multidim_transition_table is not defined. "
            "Run time_at_risk_dimension.py after multidimensional.py."
        )

    mtt = globals()["multidim_transition_table"].copy()

    if "Transition" not in mtt.columns:
        raise RuntimeError("multidim_transition_table has no Transition column.")

    dim_col = TIME_AT_RISK_DIMENSION
    ctype_col = f"{dim_col}_C_Type"
    value_col = f"{dim_col}_Value"

    for col in [dim_col, ctype_col, value_col]:
        if col not in mtt.columns:
            mtt[col] = "-"

    transition_base = mtt["Transition"].astype(str).apply(_tar_base_event)
    risk_events = {str(k).strip() for k, v in risk_map.items() if v}
    risk_mask = transition_base.isin(risk_events)

    # Reset only this dimension, then mark at-risk activities.
    mtt[dim_col] = "-"
    mtt[ctype_col] = "-"
    mtt[value_col] = "-"

    mtt.loc[risk_mask, dim_col] = "C"
    mtt.loc[risk_mask, ctype_col] = "Rate"
    mtt.loc[risk_mask, value_col] = TIME_AT_RISK_RATE

    # Place columns directly after the dimension column.
    cols = list(mtt.columns)
    cols = _tar_insert_after(cols, [ctype_col, value_col], dim_col)
    mtt = mtt[cols]

    globals()["multidim_transition_table"] = mtt

    # Update dimension globals used by the drawing and MDPNML exporter.
    if "dimension_cols" in globals():
        dc = list(globals().get("dimension_cols", []))
        if dim_col not in dc:
            dc.append(dim_col)
        globals()["dimension_cols"] = dc

    if "dim_map" in globals() and isinstance(globals().get("dim_map"), dict):
        globals()["dim_map"][dim_col] = TIME_AT_RISK_COLUMN

    print(
        f"[time_at_risk_dimension] added dimension '{dim_col}' "
        f"with Rate={TIME_AT_RISK_RATE} for {int(risk_mask.sum())} transition row(s)."
    )

    if int(risk_mask.sum()) > 0:
        affected = mtt.loc[risk_mask, "Transition"].astype(str).tolist()
        print("[time_at_risk_dimension] affected transitions:")
        for x in affected:
            print(f"  - {x}")

    return mtt


def _tar_save_outputs():
    mtt = globals().get("multidim_transition_table")
    if mtt is None:
        return

    out_dir = Path(globals().get("OUTPUT_FILES_DIR", "output files"))
    out_dir.mkdir(parents=True, exist_ok=True)

    try:
        mtt.to_excel(out_dir / "Multidimensional Transition Table.xlsx", index=False)
        mtt.to_csv(out_dir / "Multidimensional Transition Table.csv", index=False)
        print(f"[time_at_risk_dimension] saved updated MTT to: {out_dir}")
    except Exception as e:
        print(f"[time_at_risk_dimension] could not save updated MTT: {e}")

    # Redraw figure if multidimensional.py already defined the drawing function.
    try:
        if "draw_petri_multidim" in globals():
            Path("figs").mkdir(exist_ok=True)
            draw_petri_multidim(out_base=str(Path("figs") / "06-MDSPN"))
            print("[time_at_risk_dimension] redrew figs/06-MDSPN")
    except Exception as e:
        print(f"[time_at_risk_dimension] could not redraw MDSPN figure: {e}")


_risk_map = _tar_collect_risk_map()

if _risk_map:
    _tar_apply_to_mtt(_risk_map)
    _tar_save_outputs()
else:
    print("[time_at_risk_dimension] Time_at_Risk dimension was not added because no at-risk event was found.")
