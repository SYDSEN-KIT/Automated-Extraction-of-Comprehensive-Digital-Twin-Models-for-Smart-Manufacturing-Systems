from pathlib import Path
MDPNML_GENERATION_PROCESS_OFF_VERSION = "BATCH_ATOMIC_NO_PARALLEL_TIMING_V10_2026_07_03"
print(f"[mdpnml_generation] process-off version: {MDPNML_GENERATION_PROCESS_OFF_VERSION}")
import os
import re
import html
import pandas as pd
import xml.etree.ElementTree as ET

# Strict file locations.
# By default this uses the final CSVs in "output files" and writes MDPNML there.
# You may override from main.py before exec():
#     MDPNML_INPUT_DIR = "output files"
#     MDPNML_OUTPUT_DIR = "output files"
MDPNML_INPUT_DIR = Path(globals().get("MDPNML_INPUT_DIR", "output files"))
MDPNML_OUTPUT_DIR = Path(globals().get("MDPNML_OUTPUT_DIR", "output files"))

def _input_csv_path(filename):
    candidates = [MDPNML_INPUT_DIR / filename, Path(filename)]
    for p in candidates:
        if p.exists():
            print(f"[MDPNML] using {filename}: {p}")
            return p
    raise FileNotFoundError(
        f"Could not find {filename}. Checked: " + ", ".join(str(p) for p in candidates)
    )

# -----------------------------------------------------------------------------
# MDPNML generation from:
#   - multidim_transition_table (MTT)
#   - output files/final_places.csv
#   - output files/final_transitions.csv
#   - output files/final_arcs.csv
#
# IMPORTANT:
# This exporter is driven by the Multidimensional Transition Table.
# Every dimension whose MTT flag is C is written to MDPNML.
# Battery charge transitions are special only structurally: the Battery C is
# encoded by the charge distribution + battery_dim, while Electricity remains a
# normal rate impact.
# -----------------------------------------------------------------------------

_MISSING = {"", "-", "nan", "none", "na", "null"}
_BASE_COLS = {
    "transition_id", "transition", "associated_transition_names",
    "time", "distribution", "weight", "condition"
}
_SUFFIXES = (
    "_c_type", "_value", "source", "_source", " c type", " value", " source"
)


def _clean(v, default="-"):
    if v is None:
        return default
    try:
        if pd.isna(v):
            return default
    except Exception:
        pass
    s = str(v).strip()
    if s.lower() in _MISSING:
        return default
    return s


def _is_c(v):
    return _clean(v, "-").upper() == "C"


def _to_float(v, default=None):
    s = _clean(v, None)
    if s is None:
        return default
    try:
        return float(s)
    except Exception:
        return default


def _norm_dim(d):
    d = _clean(d, "")
    if not d:
        return d
    dl = d.lower().strip()
    if dl == "time":
        return "time"
    if dl.startswith("batter"):
        return "Battery"
    return d.strip()


def _xml(s):
    return html.escape(str(s), quote=True)


def _col_map(df):
    return {str(c).strip().lower(): c for c in df.columns}


def _find_col(df, *names):
    cmap = _col_map(df)
    for n in names:
        key = str(n).strip().lower()
        if key in cmap:
            return cmap[key]
    return None


def _find_existing_path(*candidates):
    for c in candidates:
        p = Path(c)
        if p.exists():
            return p
    # return first candidate for a clear file-not-found later
    return Path(candidates[0])


def _row_get(row, col, default="-"):
    if col is None:
        return default
    try:
        return row.get(col, default)
    except Exception:
        return default


def _get_mtt_col(cols, dim, kind=None):
    """Return actual MTT column for a dimension/kind.

    kind None      -> flag column, e.g. Battery
    kind c_type    -> Battery_C_Type
    kind value     -> Battery_Value
    kind source    -> BatterySource / Battery_Source
    """
    keys = {str(c).strip().lower(): c for c in cols}
    dim_norm = _norm_dim(dim)
    aliases = [dim_norm]
    if dim_norm == "Battery":
        aliases += ["Batter"]
    for base in aliases:
        forms = [base, base.replace(" ", "_")]
        if kind is None:
            for cand in forms:
                if cand.lower() in keys:
                    return keys[cand.lower()]
        elif kind == "c_type":
            for cand in [f"{base}_C_Type", f"{base} C Type", f"{base}_CType", f"{base}CType"]:
                if cand.lower() in keys:
                    return keys[cand.lower()]
        elif kind == "value":
            for cand in [f"{base}_Value", f"{base} Value", f"{base}Value"]:
                if cand.lower() in keys:
                    return keys[cand.lower()]
        elif kind == "source":
            for cand in [f"{base}Source", f"{base}_Source", f"{base} Source"]:
                if cand.lower() in keys:
                    return keys[cand.lower()]
    return None


def parse_distribution_string(s):
    s = _clean(s, "-")
    if s == "-":
        return None, []
    parts = [p.strip() for p in str(s).split(",")]
    if not parts:
        return None, []
    dist_name = parts[0].strip().strip('"\'')
    params = []
    for p in parts[1:]:
        try:
            params.append(float(p))
        except Exception:
            pass
    return dist_name, params


def _tnum(tid):
    m = re.match(r"t(\d+)$", str(tid).strip())
    return int(m.group(1)) if m else 10**9


def _split_associated(v):
    s = _clean(v, "-")
    if s == "-":
        return []
    return [x.strip() for x in re.split(r"[,;\s]+", s) if x.strip()]


def _matches_any(label, patterns):
    label = str(label).strip()
    for p in patterns or []:
        p = str(p).strip()
        if not p:
            continue
        if label == p:
            return True
    return False


def _infer_source_from_label(label, dim="Battery"):
    lab = str(label)
    if dim == "Battery":
        if "AGVHigh" in lab or "AGV2" in lab:
            return "BatteryH"
        if "AGVLow" in lab or "AGV1" in lab:
            return "BatteryL"
    if dim == "Electricity":
        return "Electricity"
    return "-"


def _condition_parts(condition_text, dim="Battery", source="-"):
    cond = _clean(condition_text, "-")
    if cond == "-":
        return None
    op = "<="
    val = None
    m = re.search(r"(<=|>=|<|>|==|=)\s*([-+]?\d+(?:\.\d+)?)", cond)
    if m:
        op = m.group(1)
        val = m.group(2)
    if val is None:
        val = ""
    m2 = re.match(r"\s*([A-Za-z][A-Za-z0-9_ ]*)\s*(<=|>=|<|>|==|=)", cond)
    if m2 and _clean(source, "-") == "-":
        source = m2.group(1).strip()
    source = _clean(source, "-")
    if source != "-" and source.lower().startswith("battery"):
        dim = "Battery"
    return dim, source, op, val, cond


def _detect_dimensions_and_sources(mtt):
    """Return ordered parent dimensions and subdimension map from MTT columns/values."""
    dims = []
    subdims = {}

    def add_dim(d):
        d = _norm_dim(d)
        if d and d not in dims:
            dims.append(d)

    if "dim_map" in globals():
        try:
            for d in list(dim_map.keys()):
                add_dim(d)
        except Exception:
            pass

    for c in mtt.columns:
        cl = str(c).strip().lower()
        if cl in _BASE_COLS:
            continue
        if any(cl.endswith(suf) for suf in _SUFFIXES):
            continue
        if cl.endswith("id") or cl in {"associated_transition_names"}:
            continue
        add_dim(c)

    if "time" not in [d.lower() for d in dims]:
        dims.insert(0, "time")
    dims = ["time" if d.lower() == "time" else _norm_dim(d) for d in dims]
    dims = ["time"] + [d for d in dims if d.lower() != "time"]

    for d in list(dims):
        if d.lower() == "time":
            continue
        src_col = _get_mtt_col(mtt.columns, d, "source")
        if src_col is not None:
            for v in mtt[src_col].dropna().tolist():
                src = _clean(v, "-")
                if src == "-" or src == d:
                    continue
                parent = "Battery" if src.lower().startswith("battery") else d
                if parent not in dims:
                    dims.append(parent)
                subdims.setdefault(parent, [])
                if src not in subdims[parent]:
                    subdims[parent].append(src)

    if "Battery" in subdims:
        preferred = ["BatteryH", "BatteryL"]
        rest = [x for x in subdims["Battery"] if x not in preferred]
        subdims["Battery"] = [x for x in preferred if x in subdims["Battery"]] + rest
    return dims, subdims


def _build_mtt_indexes(mtt):
    by_label = {}
    by_tid = {}
    trans_col = _find_col(mtt, "Transition")
    assoc_col = _find_col(mtt, "Associated_Transition_Names", "Associated Transition Names")
    for _, r in mtt.iterrows():
        if trans_col is not None:
            lbl = _clean(r.get(trans_col), "-")
            if lbl != "-":
                by_label[lbl] = r
        if assoc_col is not None:
            for tid in _split_associated(r.get(assoc_col)):
                by_tid[tid] = r
    return by_label, by_tid


def _get_md_row(label, tid, by_label, by_tid):
    if label in by_label:
        return by_label[label]
    if tid in by_tid:
        return by_tid[tid]
    return None


def _row_dim_flag(row, dim, cols):
    c = _get_mtt_col(cols, dim, None)
    return _is_c(_row_get(row, c, "-"))


def _row_dim_source(row, dim, cols, label=""):
    c = _get_mtt_col(cols, dim, "source")
    src = _clean(_row_get(row, c, "-"), "-")
    if src == "-":
        src = _infer_source_from_label(label, _norm_dim(dim))
    return src


def _row_dim_impact(row, dim, cols):
    ctype_col = _get_mtt_col(cols, dim, "c_type")
    value_col = _get_mtt_col(cols, dim, "value")
    ctype = _clean(_row_get(row, ctype_col, "-"), "-")
    value = _to_float(_row_get(row, value_col, "-"), None)
    return ctype, value


def _value_direction_from_data(value):
    """Use the sign of the extracted value to set PNML direction.

    Negative values are exported as direction=decrease with an absolute
    impactValue. Positive values are exported as direction=increase.
    No manual Battery/Electricity direction rule is used here.
    """
    try:
        numeric = float(value)
    except Exception:
        return value, "increase"

    if numeric < 0:
        return abs(numeric), "decrease"
    return abs(numeric), "increase"


def _battery_direction(dim, ctype, dist_name=None):
    if _norm_dim(dim) != "Battery":
        return "increase"
    if dist_name and str(dist_name).strip().lower() in {"charge", "charging"}:
        return "increase"
    if str(ctype).strip().lower() == "rate":
        return "decrease"
    return "increase"


# -----------------------------------------------------------------------------
# Inputs from the current extraction namespace
# -----------------------------------------------------------------------------
if "multidim_transition_table" not in globals():
    raise RuntimeError("multidim_transition_table is not defined before MDPNML export.")

mtt = multidim_transition_table.copy()
cols = list(mtt.columns)
dimensions, subdimensions = _detect_dimensions_and_sources(mtt)
by_label, by_tid = _build_mtt_indexes(mtt)

_FIRST_EVENTS_RAW = globals().get("FIRST_EVENTS", None)
_BUFFER_TO_FIRST_EVENT_RAW = globals().get(
    "BUFFER_TO_FIRST_EVENT",
    globals().get("Buffer_to_FIRST_EVENT", []),
)
_FINAL_EVENTS_RAW = globals().get("FINAL_EVENTS", globals().get("LAST_EVENTS", None))
_START_EVENT = globals().get("start_event", None)


def _clean_event_list(value):
    """Normalize event-list globals and remove blank placeholders.

    Some models use FIRST_EVENTS = [""] intentionally when the initial
    process token is held in Buffer_to_<first_event>. In that special case,
    BUFFER_TO_FIRST_EVENT is the real input-transition list for MDPNML.
    """
    if value is None:
        return []
    if isinstance(value, str):
        value = [value]
    try:
        values = list(value)
    except TypeError:
        values = [value]
    return [str(x).strip() for x in values if str(x).strip()]


_FIRST_EVENTS = _clean_event_list(_FIRST_EVENTS_RAW)
_BUFFER_TO_FIRST_EVENT = _clean_event_list(_BUFFER_TO_FIRST_EVENT_RAW)
_FINAL_EVENTS = _clean_event_list(_FINAL_EVENTS_RAW)

# Normal case: FIRST_EVENTS names the input transition(s).
# Buffered-start case: FIRST_EVENTS may be blank, and the real input
# transition(s) are the target(s) in BUFFER_TO_FIRST_EVENT.
if not _FIRST_EVENTS:
    _FIRST_EVENTS = list(_BUFFER_TO_FIRST_EVENT)

# Last fallback for older scripts that only provide start_event.
if not _FIRST_EVENTS and _START_EVENT:
    _FIRST_EVENTS = [str(_START_EVENT).strip()]


# -----------------------------------------------------------------------------
# Dimensions header
# -----------------------------------------------------------------------------
xml_lines = [
    '<?xml version="1.0" encoding="UTF-8"?>',
    '<pnml xmlns="http://www.pnml.org/version-2009/grammar/pnml">',
    '  <net id="heatSeal_multi" type="http://www.pnml.org/version-2009/grammar/ptnet">',
    '    <page id="page0">',
    '',
    '      <!-- Declared dimensions -->',
    '      <dimensions>',
]

for dim in dimensions:
    if dim in subdimensions:
        init = 0.0
        xml_lines.append(f'        <dimension name="{_xml(dim)}" initialValue="{init}">')
        for child in subdimensions[dim]:
            child_init = 100.0 if dim == "Battery" else 0.0
            xml_lines.append(f'          <subdimension name="{_xml(child)}" initialValue="{child_init}"/>')
        xml_lines.append('        </dimension>')
    else:
        init = 0.0
        xml_lines.append(f'        <dimension name="{_xml(dim)}" initialValue="{init}"/>')

xml_lines += ['      </dimensions>', '']
mdpnml_header = "\n".join(xml_lines)
print(mdpnml_header)


# -----------------------------------------------------------------------------
# Places
# -----------------------------------------------------------------------------
places_path = _input_csv_path("final_places.csv")
places_df = pd.read_csv(places_path)
pcols = {str(c).lower(): c for c in places_df.columns}
place_id_col = pcols.get("place_var") or pcols.get("place_id") or pcols.get("id") or pcols.get("place")
place_name_col = pcols.get("place_label") or pcols.get("place_name") or pcols.get("name") or place_id_col
tokens_col = pcols.get("tokens") or pcols.get("n_tokens") or pcols.get("initial_tokens")
role_col = pcols.get("role")

if place_id_col is None:
    raise ValueError("Could not infer a place ID column from final_places.csv")

# Asset idle -> dimension source from conditions in the MTT.
idle_source_by_asset = {}
condition_col = _find_col(mtt, "Condition")
trans_col = _find_col(mtt, "Transition")
for _, r in mtt.iterrows():
    lbl = _clean(r.get(trans_col), "-") if trans_col is not None else "-"
    cond = _clean(r.get(condition_col), "-") if condition_col is not None else "-"
    if lbl == "-" or cond == "-":
        continue
    parts = _condition_parts(cond)
    if not parts:
        continue
    _, src, _, _, _ = parts
    m = re.match(r"(.+?)_Idle_to_", lbl)
    if m and src != "-":
        idle_source_by_asset[m.group(1)] = src

place_lines = []
for _, row in places_df.iterrows():
    pid = str(row[place_id_col])
    name = str(row[place_name_col]) if place_name_col is not None else pid

    if tokens_col is not None and tokens_col in row and pd.notna(row[tokens_col]):
        try:
            tokens = int(float(row[tokens_col]))
        except Exception:
            tokens = 0
    else:
        tokens = 1 if name.endswith("_idle") else 0

    is_idle = False
    if role_col is not None and role_col in row:
        is_idle = str(row[role_col]).strip().lower() == "idle"
    if not is_idle:
        is_idle = pid.startswith("pI") or name.endswith("_idle")

    attrs = [f'id="{_xml(pid)}"']
    if is_idle:
        tracked = "-"
        for asset, src in idle_source_by_asset.items():
            if name == f"{asset}_idle" or name.startswith(asset):
                tracked = src
                break
        if tracked == "-":
            tracked = _infer_source_from_label(name, "Battery")
        if tracked == "-" and "CELL" in name.upper():
            tracked = "Electricity"

        # Generic fallback for non-battery models.
        # Example MOL/Grid case: dimensions are [time, Grid], so every idle
        # asset place must track Grid, just as the old MOL PNML tracked Energy.
        if tracked == "-":
            non_time_dims = [d for d in dimensions if str(d).lower() != "time"]
            if len(non_time_dims) == 1:
                only_dim = non_time_dims[0]
                if only_dim not in subdimensions:
                    tracked = only_dim
            elif "Grid" in non_time_dims:
                tracked = "Grid"
            elif "Energy" in non_time_dims:
                tracked = "Energy"

        if tracked != "-":
            attrs.append(f'dimensionTracked="{_xml(tracked)}"')
            attrs.append('DoT="1"')

    place_lines.append(f'      <place {" ".join(attrs)}>')
    place_lines.append(f'        <name><text>{_xml(name)}</text></name>')
    place_lines.append(f'        <initialMarking><text>{tokens}</text></initialMarking>')
    place_lines.append('      </place>')

places_xml = "\n".join(place_lines)
print(places_xml)


# -----------------------------------------------------------------------------
# Transitions
# -----------------------------------------------------------------------------
transitions_path = _input_csv_path("final_transitions.csv")
transitions_df = pd.read_csv(transitions_path)
tcols = {str(c).lower(): c for c in transitions_df.columns}
trans_id_col = tcols.get("trans_var") or tcols.get("transition_id") or tcols.get("id")
trans_label_col = tcols.get("trans_label") or tcols.get("transition") or tcols.get("label") or trans_id_col
parallel_obs_col = tcols.get("parallel_observed") or tcols.get("parallel observed")
parallel_timing_col = tcols.get("parallel_timing") or tcols.get("parallel timing")
execution_mode_col = tcols.get("execution_mode") or tcols.get("execution mode")
batch_multiplicity_col = tcols.get("batch_multiplicity") or tcols.get("batch multiplicity")
asset_level_col = tcols.get("asset_level") or tcols.get("asset level")
transition_type_col = tcols.get("type") or tcols.get("transition_type") or tcols.get("transition type")

if trans_id_col is None:
    raise ValueError("Could not infer transition id column from final_transitions.csv")

transitions_df = transitions_df.copy()
transitions_df["_tnum"] = transitions_df[trans_id_col].apply(_tnum)
transitions_df = transitions_df.sort_values("_tnum").drop(columns=["_tnum"])

trans_lines = []
for _, row in transitions_df.iterrows():
    tvar = str(row[trans_id_col])
    lbl = str(row[trans_label_col])
    md_row = _get_md_row(lbl, tvar, by_label, by_tid)

    time_flag = "C" if (md_row is not None and _row_dim_flag(md_row, "time", cols)) else "-"

    # MTT is the source of truth for multidimensional timing.
    # If Time == C in the MTT, export the transition as timed even if
    # final_transitions.csv still says immediate.
    row_type = ""
    if transition_type_col is not None and transition_type_col in transitions_df.columns:
        row_type = _clean(row.get(transition_type_col, ""), "").lower()

    if time_flag == "C":
        t_type = "T"
    elif row_type in {"timed", "t"}:
        t_type = "T"
    elif row_type in {"immediate", "i"}:
        t_type = "I"
    else:
        t_type = "I"

    dist_col = _find_col(mtt, "Distribution")
    weight_col = _find_col(mtt, "Weight")
    cond_col = _find_col(mtt, "Condition")
    dist_str = _row_get(md_row, dist_col, "-") if md_row is not None else "-"
    weight = _row_get(md_row, weight_col, "-") if md_row is not None else "-"
    cond = _row_get(md_row, cond_col, "-") if md_row is not None else "-"
    dist_name, dist_params = parse_distribution_string(dist_str)
    dist_name_l = str(dist_name or "").strip().lower()

    asset_level = False
    if asset_level_col is not None and asset_level_col in transitions_df.columns:
        asset_level = _clean(row.get(asset_level_col, False), "false").lower() in {"true", "1", "yes", "y"}

    # Prefer final_transitions.parallel_timing.  Fallback to parallel_observed only
    # for older CSVs.  Asset-level transitions must never use parallel timing.
    is_parallel = False
    if parallel_timing_col is not None and parallel_timing_col in transitions_df.columns:
        v = row.get(parallel_timing_col, False)
        if not pd.isna(v):
            is_parallel = str(v).strip().lower() in {"true", "1", "yes", "y"}
    elif parallel_obs_col is not None and parallel_obs_col in transitions_df.columns:
        v = row.get(parallel_obs_col, False)
        if not pd.isna(v):
            is_parallel = str(v).strip().lower() not in {"", "0", "false", "none", "nan"}
    if asset_level:
        is_parallel = False

    # V10 safety: exact same-interval batches are atomic batch operations,
    # represented by arc multiplicity, not by parallel_timing. This guard makes
    # the MDPNML export robust even if an older final_transitions.csv still has
    # parallel_timing=True for batch_same_interval.
    row_execution_mode = ""
    if execution_mode_col is not None and execution_mode_col in transitions_df.columns:
        row_execution_mode = _clean(row.get(execution_mode_col, ""), "").strip().lower()
    row_batch_k = 1
    if batch_multiplicity_col is not None and batch_multiplicity_col in transitions_df.columns:
        try:
            row_batch_k = int(float(_clean(row.get(batch_multiplicity_col, 1), 1)))
        except Exception:
            row_batch_k = 1
    if row_execution_mode == "batch_same_interval" or row_batch_k > 1:
        is_parallel = False

    attrs = [f'id="{_xml(tvar)}"', f'type="{t_type}"']
    if _matches_any(lbl, _FIRST_EVENTS):
        attrs.append('input_transition="True"')
    if _matches_any(lbl, _FINAL_EVENTS):
        attrs.append('output_transition="True"')
    if is_parallel:
        attrs.append('parallel_timing="True"')
    if asset_level:
        attrs.append('asset_level="True"')

    trans_lines.append(f'      <transition {" ".join(attrs)}>')
    trans_lines.append(f'        <name><text>{_xml(lbl)}</text></name>')

    # Distribution / weight
    if t_type == "T":
        trans_lines.append('        <distribution>')
        if dist_name:
            trans_lines.append(f'          <type>{_xml(dist_name)}</type>')
        if dist_params or dist_name_l in {"charge", "charging"}:
            trans_lines.append('          <parameters>')
            for i, val in enumerate(dist_params):
                tag = chr(ord("a") + i)
                trans_lines.append(f'            <{tag}>{val}</{tag}>')

            if dist_name_l in {"charge", "charging"}:
                target = dist_params[0] if len(dist_params) > 0 else 100.0
                threshold = dist_params[1] if len(dist_params) > 1 else 30.0
                rate = dist_params[2] if len(dist_params) > 2 else 1.0
                battery_source = "-"
                if md_row is not None and _row_dim_flag(md_row, "Battery", cols):
                    battery_source = _row_dim_source(md_row, "Battery", cols, lbl)
                if battery_source == "-":
                    battery_source = _infer_source_from_label(lbl, "Battery")
                if battery_source != "-":
                    trans_lines.append(f'            <battery_dim>{_xml(battery_source)}</battery_dim>')
                trans_lines.append(f'            <max_charging>{target}</max_charging>')
                trans_lines.append(f'            <min_charging>{threshold}</min_charging>')
                trans_lines.append(f'            <r>{rate}</r>')
            trans_lines.append('          </parameters>')
        trans_lines.append('        </distribution>')
    else:
        wt = _to_float(weight, None)

        # Immediate transitions must always have an executable weight.
        # In the MTT, '-' means "no learned branching probability", not "disabled".
        # This is essential for *_ready transitions with impactedDimensions.
        if wt is None:
            wt = 1.0

        trans_lines.append(f'        <weight>{wt}</weight>')

    # Impacted dimensions from ALL MTT dimensions marked C.
    impact_lines = []
    if md_row is not None:
        for dim in dimensions:
            if dim.lower() == "time":
                continue
            if not _row_dim_flag(md_row, dim, cols):
                continue
            dim = _norm_dim(dim)
            source = _row_dim_source(md_row, dim, cols, lbl)
            ctype, value = _row_dim_impact(md_row, dim, cols)

            # Charging Battery: Battery is C, but C_Type/Value can be empty because the
            # battery behavior is encoded by the charge distribution.
            if dim == "Battery" and dist_name_l in {"charge", "charging"}:
                target = dist_params[0] if len(dist_params) > 0 else 100.0
                threshold = dist_params[1] if len(dist_params) > 1 else 30.0
                rate = dist_params[2] if len(dist_params) > 2 else 1.0
                if source == "-":
                    source = _infer_source_from_label(lbl, "Battery")
                impact_lines.append((dim, source, "charge", rate, "increase", {"chargeMax": target, "chargeMin": threshold}))
                continue

            # Normal contribution: require both C_Type and Value.
            if ctype == "-" or value is None:
                continue
            # Normal contribution: direction comes only from the sign of the
            # extracted value in the MTT. Negative -> decrease, positive -> increase.
            value, direction = _value_direction_from_data(value)
            impact_lines.append((dim, source, ctype.lower(), value, direction, {}))

    # Avoid duplicate impactedDimension entries for the same transition/dimension/source/type.
    # This prevents double-counting, especially for charging Electricity impacts.
    if impact_lines:
        unique_impact_lines = []
        seen_impacts = set()
        for item in impact_lines:
            dim, source, ctype, value, direction, extra = item
            key = (str(dim), str(source), str(ctype))
            if key in seen_impacts:
                continue
            seen_impacts.add(key)
            unique_impact_lines.append(item)
        impact_lines = unique_impact_lines

    if impact_lines:
        trans_lines.append('        <impactedDimensions>')
        for dim, source, ctype, value, direction, extra in impact_lines:
            src_attr = f' source="{_xml(source)}"' if source != "-" and source != dim else ""
            trans_lines.append(f'          <impactedDimension name="{_xml(dim)}"{src_attr} direction="{_xml(direction)}">')
            trans_lines.append(f'            <impactType>{_xml(ctype)}</impactType>')
            trans_lines.append(f'            <impactValue>{value}</impactValue>')
            for k, v in extra.items():
                trans_lines.append(f'            <{k}>{v}</{k}>')
            trans_lines.append('          </impactedDimension>')
        trans_lines.append('        </impactedDimensions>')

    # Conditions from the MTT condition column.
    parts = None
    if _clean(cond, "-") != "-":
        source = "-"
        if md_row is not None and _row_dim_flag(md_row, "Battery", cols):
            source = _row_dim_source(md_row, "Battery", cols, lbl)
        parts = _condition_parts(cond, dim="Battery", source=source)
    if parts:
        dim, source, op, val, cond_text = parts
        src_attr = f' source="{_xml(source)}"' if source != "-" else ""
        trans_lines.append('        <conditions>')
        trans_lines.append(
            f'          <condition dimension="{_xml(dim)}"{src_attr} operator="{_xml(op)}" '
            f'type="threshold" value="{_xml(val)}">{_xml(cond_text)}</condition>'
        )
        trans_lines.append('        </conditions>')

    trans_lines.append('      </transition>')

transitions_xml = "\n".join(trans_lines)
print(transitions_xml)


# -----------------------------------------------------------------------------
# Arcs
# -----------------------------------------------------------------------------
arcs_path = _input_csv_path("final_arcs.csv")
arcs_df = pd.read_csv(arcs_path)
acols = {str(c).lower(): c for c in arcs_df.columns}
src_var_col = acols.get("src_var") or acols.get("source") or "src_var"
dst_var_col = acols.get("dst_var") or acols.get("target") or "dst_var"
src_kind_col = acols.get("src_kind")
dst_kind_col = acols.get("dst_kind")
family_col = acols.get("arc_family")
mult_col = acols.get("multiplicity")
inhib_col = acols.get("is_inhibitor")

# -----------------------------------------------------------------------------
# Strict validation: the PNML must be a faithful export of final_places,
# final_transitions, and final_arcs. Fail early if the CSVs are inconsistent.
# -----------------------------------------------------------------------------
_place_ids = set(places_df[place_id_col].astype(str))
_trans_ids = set(transitions_df[trans_id_col].astype(str))
_node_ids = _place_ids | _trans_ids

_missing_endpoints = []
_bad_kinds = []
for _, _r in arcs_df.iterrows():
    _src = str(_r[src_var_col])
    _dst = str(_r[dst_var_col])
    if _src not in _node_ids or _dst not in _node_ids:
        _missing_endpoints.append((_src, _dst))
    if src_kind_col and dst_kind_col:
        _src_kind = str(_r[src_kind_col]).strip().upper()
        _dst_kind = str(_r[dst_kind_col]).strip().upper()
        if _src in _place_ids and _src_kind != "P":
            _bad_kinds.append((_src, _src_kind, "P"))
        if _src in _trans_ids and _src_kind != "T":
            _bad_kinds.append((_src, _src_kind, "T"))
        if _dst in _place_ids and _dst_kind != "P":
            _bad_kinds.append((_dst, _dst_kind, "P"))
        if _dst in _trans_ids and _dst_kind != "T":
            _bad_kinds.append((_dst, _dst_kind, "T"))

if _missing_endpoints:
    raise RuntimeError(f"final_arcs.csv references IDs not found in final_places/final_transitions: {_missing_endpoints[:20]}")
if _bad_kinds:
    raise RuntimeError(f"final_arcs.csv has src_kind/dst_kind mismatches: {_bad_kinds[:20]}")

print(
    f"[MDPNML validation] input CSVs OK: "
    f"{len(places_df)} places, {len(transitions_df)} transitions, {len(arcs_df)} arcs; all arc endpoints valid."
)

arc_lines = []
for arc_id, (_, row) in enumerate(arcs_df.iterrows(), start=1):
    src = str(row[src_var_col])
    dst = str(row[dst_var_col])
    src_kind = str(row[src_kind_col]) if src_kind_col else ""
    dst_kind = str(row[dst_kind_col]) if dst_kind_col else ""
    family = str(row[family_col]).strip().lower() if family_col else ""
    try:
        mult = int(float(row[mult_col])) if mult_col and mult_col in row else 1
    except Exception:
        mult = 1

    is_inhib = family == "inhibitor"
    if not is_inhib and inhib_col and inhib_col in row:
        v = row[inhib_col]
        if not pd.isna(v):
            is_inhib = str(v).strip().lower() not in {"false", "0", "nan", ""}

    if is_inhib:
        arc_type = "inhibitor"
    elif src_kind == "P" and dst_kind == "T":
        arc_type = "input"
    elif src_kind == "T" and dst_kind == "P":
        arc_type = "output"
    else:
        arc_type = "normal"

    arc_lines.append(f'      <arc id="a{arc_id}" source="{_xml(src)}" target="{_xml(dst)}" type="{arc_type}">')
    arc_lines.append('        <inscription>')
    arc_lines.append(f'          <text>{mult}</text>')
    arc_lines.append('        </inscription>')
    arc_lines.append('      </arc>')

arcs_xml = "\n".join(arc_lines)
print(arcs_xml)

final_xml = "\n".join([
    mdpnml_header,
    '      <!-- Places -->',
    places_xml,
    '',
    '      <!-- Transitions -->',
    transitions_xml,
    '',
    '      <!-- Arcs -->',
    arcs_xml,
    '',
    '    </page>',
    '  </net>',
    '</pnml>',
])

MDPNML_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
txt_path = MDPNML_OUTPUT_DIR / "MDPNML.txt"
pnml_path = MDPNML_OUTPUT_DIR / "MDPNML.pnml"
with open(txt_path, "w", encoding="utf-8") as f:
    f.write(final_xml)
with open(pnml_path, "w", encoding="utf-8") as f:
    f.write(final_xml)


def _validate_written_pnml(path):
    ns = {"p": "http://www.pnml.org/version-2009/grammar/pnml"}
    root = ET.parse(path).getroot()

    xml_places = {p.attrib["id"] for p in root.findall(".//p:place", ns)}
    xml_trans = {t.attrib["id"] for t in root.findall(".//p:transition", ns)}

    xml_arcs = set()
    for a in root.findall(".//p:arc", ns):
        mult_el = a.find(".//p:inscription/p:text", ns)
        mult = str(mult_el.text if mult_el is not None else "1")
        xml_arcs.add((a.attrib["source"], a.attrib["target"], mult))

    csv_arcs = set()
    for _, r in arcs_df.iterrows():
        try:
            mult = str(int(float(r[mult_col]))) if mult_col and mult_col in r else "1"
        except Exception:
            mult = "1"
        csv_arcs.add((str(r[src_var_col]), str(r[dst_var_col]), mult))

    if xml_places != _place_ids:
        raise RuntimeError(
            "Written PNML place IDs do not match final_places.csv. "
            f"Missing={sorted(_place_ids - xml_places)}, Extra={sorted(xml_places - _place_ids)}"
        )
    if xml_trans != _trans_ids:
        raise RuntimeError(
            "Written PNML transition IDs do not match final_transitions.csv. "
            f"Missing={sorted(_trans_ids - xml_trans)}, Extra={sorted(xml_trans - _trans_ids)}"
        )
    if xml_arcs != csv_arcs:
        raise RuntimeError(
            "Written PNML arcs do not match final_arcs.csv. "
            f"Missing={sorted(csv_arcs - xml_arcs)[:20]}, Extra={sorted(xml_arcs - csv_arcs)[:20]}"
        )

    print(
        f"[MDPNML validation] written PNML OK: "
        f"{len(xml_places)} places, {len(xml_trans)} transitions, {len(xml_arcs)} arcs match the final CSVs exactly."
    )


_validate_written_pnml(pnml_path)

print("Saved:")
print(" -", txt_path)
print(" -", pnml_path)
