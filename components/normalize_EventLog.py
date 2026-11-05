import re
import csv
from pathlib import Path

# -----------------------------------------------------------------------------
# Event-log normalizer
# -----------------------------------------------------------------------------
# Output contract expected by model_extraction.py:
#   Time_Stamp ; ID ; Asset1 ; Asset2 ; ... ; <Dimension>Stamp ; <Dimension>Type ; Event
#
# Backward compatibility:
#   If the input has a single Asset column, the output keeps a single Asset column.
#   If the input has Asset1/Asset2/... columns, the output preserves all of them.
# -----------------------------------------------------------------------------

_MISSING = {"", "NA", "N/A", "NAN", "NONE", "NULL", "-"}
_START_WORDS = {"start", "begin"}
_END_WORDS = {"end", "finish", "complete", "completed"}
_LIFECYCLE_WORDS = _START_WORDS | _END_WORDS


def _norm_col(x):
    return re.sub(r"[^a-z0-9]", "", str(x).lower())


def _is_missing(x):
    return str(x).strip().upper() in _MISSING


def _clean(x, default=""):
    s = str(x).strip() if x is not None else ""
    return default if s.upper() in _MISSING else s


def _clean_asset(x):
    s = str(x).strip() if x is not None else ""
    return "NA" if s.upper() in _MISSING else s


def _clean_stamp(x):
    s = str(x).strip() if x is not None else ""
    return "0.0" if s.upper() in _MISSING else s


def _clean_type(x):
    s = str(x).strip() if x is not None else ""
    return "NA" if s.upper() in _MISSING else s


def _phase_suffix(phase):
    p = str(phase).strip().lower()
    if p in _START_WORDS:
        return " Begin"
    if p in _END_WORDS:
        return " End"
    return ""


def _normalize_event_suffix(event):
    s = str(event).strip()
    if not s:
        return s
    m = re.match(
        r"^(?P<label>.+?)\s+(?P<phase>begin|start|end|finish|complete|completed)\s*$",
        s,
        flags=re.IGNORECASE,
    )
    if not m:
        return s
    label = m.group("label").strip()
    suffix = _phase_suffix(m.group("phase"))
    return f"{label}{suffix}" if suffix else label


ALIASES = {
    "Time_Stamp": {"timestamp", "time", "time_stamp", "time stamp", "timestmp", "timesamp", "timesamtp"},
    "ID": {"id", "caseid", "case_id", "case id"},
    "Asset": {"asset", "resource", "machine", "station", "equipment"},
    "Activity": {"activity", "transition", "process", "processactivity", "task", "operation"},
    "Event": {"event", "events", "lifecycle", "phase", "statuschange"},
    "State": {"state", "status"},
    "EnergyStamp": {"energystamp", "energy_stamp", "energy stamp", "energy", "battery", "batterystamp", "batteryvalue", "energylevel", "batterylevel"},
    "EnergyType": {"energytype", "energy_type", "energy type", "batterytype", "battery_type", "battery type"},
    "EmissionStamp": {"emissionstamp", "emission_stamp", "emission stamp", "emission"},
    "EmissionType": {"emissiontype", "emission_type", "emission type"},
}
_NORM_ALIASES = {k: {_norm_col(a) for a in v} for k, v in ALIASES.items()}


def _asset_col_name(name):
    n = _norm_col(name)
    if n in _NORM_ALIASES["Asset"]:
        # Backward compatible single asset column.
        return "Asset"
    m = re.match(r"^(asset|resource|machine|station|equipment)(\d+)$", n)
    if m:
        return f"Asset{int(m.group(2))}"
    word_nums = {
        "one": 1, "two": 2, "three": 3, "four": 4, "five": 5,
        "six": 6, "seven": 7, "eight": 8, "nine": 9, "ten": 10,
    }
    for word, idx in word_nums.items():
        if n in {f"asset{word}", f"resource{word}", f"machine{word}", f"station{word}", f"equipment{word}"}:
            return f"Asset{idx}"
    return None

def _energy_asset_col_name(name):
    n = _norm_col(name)

    if n in {"energyasset", "dimensionasset"}:
        return "EnergyAsset"

    m = re.match(r"^(energyasset|dimensionasset)(\d+)$", n)
    if m:
        return f"EnergyAsset{int(m.group(2))}"

    return None

def _canonical_col(name):
    energy_asset_name = _energy_asset_col_name(name)
    if energy_asset_name:
        return energy_asset_name

    asset_name = _asset_col_name(name)
    if asset_name:
        return asset_name

    n = _norm_col(name)
    for key in ["EnergyStamp", "EnergyType", "EmissionStamp", "EmissionType"]:
        if n in _NORM_ALIASES[key]:
            return key
    for key in ["Time_Stamp", "ID", "State", "Activity", "Event"]:
        if n in _NORM_ALIASES[key]:
            return key

    # Generic dimensions: Battery_Stamp -> BatteryStamp, Foo Type -> FooType.
    m = re.match(r"(.+?)(stamp|type)$", n)
    if m:
        base, suffix = m.group(1), m.group(2)
        if base == "energy":
            dim = "Energy"
        elif base == "emission":
            dim = "Emission"
        elif base == "battery":
            dim = "Battery"
        else:
            dim = base[:1].upper() + base[1:]
        return f"{dim}{suffix.capitalize()}"

    return str(name).strip()


def _build_colmap(header):
    canonical_header = [_canonical_col(c) for c in header]
    colmap = {}
    for i, c in enumerate(canonical_header):
        if c and c not in colmap:
            colmap[c] = i

    for required in ["Time_Stamp", "ID"]:
        if required not in colmap:
            raise ValueError(f"Missing required column: {required}. Header was: {header}")

    has_asset = any(str(c) == "Asset" or re.fullmatch(r"Asset\d+", str(c)) for c in canonical_header)
    if "Event" not in colmap and "Activity" not in colmap and not has_asset:
        raise ValueError(f"Could not detect Event/Activity/Asset column. Header was: {header}")

    return colmap, canonical_header


def _get(row, colmap, name, default=""):
    idx = colmap.get(name)
    if idx is None or idx >= len(row):
        return default
    return str(row[idx]).strip()


def _looks_numeric(x):
    s = str(x).strip().replace(",", ".")
    if not s or s.upper() in _MISSING:
        return True
    try:
        float(s)
        return True
    except Exception:
        return False


def _detect_malformed_mol_shifted(canonical_header, sample_rows):
    if len(canonical_header) < 6:
        return False
    if not (canonical_header[0] == "Time_Stamp" and canonical_header[1] == "ID"):
        return False
    if not (canonical_header[2] in {"Event", "Activity"} and canonical_header[3] == "Asset"):
        return False
    rows = [r for r in sample_rows if len(r) >= 7]
    if not rows:
        return False
    phase_like = 0
    numeric_stamp = 0
    for r in rows[:200]:
        phase = str(r[3]).strip().lower()
        if phase in _LIFECYCLE_WORDS or phase == "":
            phase_like += 1
        if _looks_numeric(r[5]):
            numeric_stamp += 1
    n = max(len(rows[:200]), 1)
    return (phase_like / n) >= 0.70 and (numeric_stamp / n) >= 0.70


def _detect_explicit_legacy_lifecycle(canonical_header, sample_rows, colmap):
    if "Event" not in colmap or "State" not in colmap:
        return False
    values = []
    for row in sample_rows[:200]:
        ev = _get(row, colmap, "Event", "").strip().lower()
        if ev:
            values.append(ev)
    if not values:
        return False
    lifecycle = sum(1 for v in values if v in _LIFECYCLE_WORDS)
    return lifecycle / max(len(values), 1) >= 0.50


def _dimension_names(canonical_header, extra_energy=False):
    dims = []
    for c in canonical_header:
        c = str(c)
        if c.endswith("Stamp"):
            dim = c[:-5]
            if f"{dim}Type" in canonical_header:
                dims.append(dim)
    if extra_energy and "Energy" not in dims:
        dims.append("Energy")
    return list(dict.fromkeys(dims))


def _asset_columns_from_canonical(canonical_header, colmap):
    assets = []
    if "Asset" in colmap:
        assets.append("Asset")
    numbered = []
    for c in canonical_header:
        m = re.fullmatch(r"Asset(\d+)", str(c))
        if m and c in colmap:
            numbered.append((int(m.group(1)), c))
    numbered = [c for _, c in sorted(numbered)]

    # If Asset1 exists, prefer numbered Asset1/Asset2/... schema.
    if numbered:
        return numbered
    return assets or ["Asset"]

def _energy_asset_columns_from_canonical(canonical_header, colmap):
    energy_assets = []

    if "EnergyAsset" in colmap:
        energy_assets.append("EnergyAsset")

    numbered = []
    for c in canonical_header:
        m = re.fullmatch(r"EnergyAsset(\d+)", str(c))
        if m and c in colmap:
            numbered.append((int(m.group(1)), c))

    numbered = [c for _, c in sorted(numbered)]

    if numbered:
        return numbered

    return energy_assets

def _output_header(asset_columns, dynamic_dimensions, energy_asset_columns=None):
    if energy_asset_columns is None:
        energy_asset_columns = []

    out = ["Time_Stamp", "ID"] + list(asset_columns) + list(energy_asset_columns)
    for dim in dynamic_dimensions:
        out += [f"{dim}Stamp", f"{dim}Type"]
    out.append("Event")
    return out


def normalize_event_log(src: Path, dst: Path, sep=";"):
    src = Path(src)
    dst = Path(dst)
    dst.parent.mkdir(parents=True, exist_ok=True)

    with src.open("r", encoding="utf-8-sig", newline="") as fin:
        reader = csv.reader(fin, delimiter=sep)
        try:
            header = next(reader)
        except StopIteration:
            raise ValueError(f"Empty CSV file: {src}")
        header = [str(h).strip() for h in header]
        colmap, canonical_header = _build_colmap(header)
        rows = [row for row in reader if row]

    header_norm = [_norm_col(x) for x in header]
    data_rows = []
    for row in rows:
        if [_norm_col(x) for x in row[:len(header)]] == header_norm:
            continue
        data_rows.append(row)

    malformed_mol = _detect_malformed_mol_shifted(canonical_header, data_rows)
    explicit_legacy = False if malformed_mol else _detect_explicit_legacy_lifecycle(canonical_header, data_rows, colmap)
    dynamic_dimensions = _dimension_names(canonical_header, extra_energy=malformed_mol)

    if malformed_mol or explicit_legacy:
        asset_columns = ["Asset"]
        energy_asset_columns = []
    else:
        asset_columns = _asset_columns_from_canonical(canonical_header, colmap)
        energy_asset_columns = _energy_asset_columns_from_canonical(canonical_header, colmap)

    with dst.open("w", encoding="utf-8", newline="") as fout:
        writer = csv.writer(fout, delimiter=sep, lineterminator="\n")
        writer.writerow(_output_header(asset_columns, dynamic_dimensions, energy_asset_columns))

        for row in data_rows:
            if not row:
                continue

            if malformed_mol:
                # Shifted event-log structure:
                #
                # Time_Stamp; ID; Activity; Phase; Asset;
                # <Dimension1>Stamp; <Dimension1>Type;
                # <Dimension2>Stamp; <Dimension2>Type; ...

                expected_len = 5 + 2 * len(dynamic_dimensions)
                row = row + [""] * max(0, expected_len - len(row))

                ts = row[0].strip()
                case_id = row[1].strip()
                activity = row[2].strip()
                phase = row[3].strip()
                asset = _clean_asset(row[4])

                out = [
                    ts,
                    case_id,
                    asset,
                ]

                # Dimension values start after:
                # timestamp, ID, activity, phase, asset
                value_idx = 5

                for dim in dynamic_dimensions:
                    dimension_stamp = _clean_stamp(row[value_idx])
                    dimension_type = _clean_type(row[value_idx + 1])

                    out.append(dimension_stamp)
                    out.append(dimension_type)

                    value_idx += 2

                suffix = _phase_suffix(phase)

                if suffix:
                    event = _normalize_event_suffix(activity + suffix)
                else:
                    event = activity.strip()

                out.append(event)
                writer.writerow(out)
                continue

            if explicit_legacy:
                ts = _get(row, colmap, "Time_Stamp")
                case_id = _get(row, colmap, "ID")
                activity = _get(row, colmap, "Activity") or _get(row, colmap, "Asset")
                phase = _get(row, colmap, "Event")
                asset = _clean_asset(_get(row, colmap, "State", "NA"))
                out = [ts, case_id, asset]
                for dim in dynamic_dimensions:
                    out.append(_clean_stamp(_get(row, colmap, f"{dim}Stamp", "0.0")))
                    out.append(_clean_type(_get(row, colmap, f"{dim}Type", "NA")))
                event = activity + _phase_suffix(phase)
                out.append(_normalize_event_suffix(event if event.strip() else activity))
                writer.writerow(out)
                continue

            ts = _get(row, colmap, "Time_Stamp")
            case_id = _get(row, colmap, "ID")
            event = _get(row, colmap, "Event") or _get(row, colmap, "Activity")

            out = [ts, case_id]

            for asset_col in asset_columns:
                out.append(_clean_asset(_get(row, colmap, asset_col, "NA")))

            for energy_asset_col in energy_asset_columns:
                out.append(_clean_asset(_get(row, colmap, energy_asset_col, "NA")))

            for dim in dynamic_dimensions:
                out.append(_clean_stamp(_get(row, colmap, f"{dim}Stamp", "0.0")))
                out.append(_clean_type(_get(row, colmap, f"{dim}Type", "NA")))
            out.append(_normalize_event_suffix(event))
            writer.writerow(out)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Normalize an event log CSV.")
    parser.add_argument("src")
    parser.add_argument("dst")
    parser.add_argument("--sep", default=";")
    args = parser.parse_args()
    normalize_event_log(Path(args.src), Path(args.dst), sep=args.sep)
