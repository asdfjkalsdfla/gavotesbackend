"""Central configuration loading for elections and deployment targets."""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def get_project_root() -> Path:
    env_root = os.environ.get("GAVOTE_ROOT")
    if env_root:
        return Path(env_root).resolve()
    return Path(__file__).resolve().parents[3]


def default_elections_path() -> Path:
    env_path = os.environ.get("GAVOTE_ELECTIONS_FILE")
    if env_path:
        return Path(env_path)
    root = get_project_root()
    candidate = root / "config" / "elections.json"
    if candidate.exists():
        return candidate
    return Path("config/elections.json")


@dataclass(frozen=True)
class ElectionConfig:
    name: str
    label: str
    date: str
    publish_to_frontend: bool = False
    voter_history_priority: float | None = None
    voter_history_new: bool = False
    absentee_election_number: str | None = None
    absentee_url: str | None = None
    absentee_file_dir: str | None = None
    absentee_files: str | None = None
    absentee_files_id_map: str | None = None
    absentee_crosswalk_file: str | None = None
    results_download_file: str | None = None
    results_precinct_name_to_map_file: str | None = None
    results_crosswalk_file: str | None = None
    results_clarity_id: str | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> ElectionConfig:
        name = raw.get("name")
        label = raw.get("label")
        date = raw.get("date")
        if not name or not isinstance(name, str):
            raise ValueError(f"Election entry missing valid 'name': {raw}")
        if not label or not isinstance(label, str):
            raise ValueError(f"Election '{name}' missing valid 'label'")
        if not date or not isinstance(date, str) or not DATE_RE.match(date):
            raise ValueError(f"Election '{name}' has invalid 'date' (expected YYYY-MM-DD): {date!r}")

        priority = raw.get("voterHistoryPriority")
        if priority is not None:
            priority = float(priority)

        return cls(
            name=name,
            label=label,
            date=date,
            publish_to_frontend=bool(raw.get("publishToFrontend", False)),
            voter_history_priority=priority,
            voter_history_new=bool(raw.get("voterHistoryNew", False)),
            absentee_election_number=raw.get("absenteeElectionNumber"),
            absentee_url=raw.get("absenteeUrl"),
            absentee_file_dir=raw.get("absenteeFileDir"),
            absentee_files=raw.get("absenteeFiles"),
            absentee_files_id_map=raw.get("absenteeFilesIDMap"),
            absentee_crosswalk_file=raw.get("absenteeCrosswalkFile"),
            results_download_file=raw.get("resultsDownloadFile"),
            results_precinct_name_to_map_file=raw.get("resultsPrecinctNameToMapFile"),
            results_crosswalk_file=raw.get("resultsCrosswalkFile"),
            results_clarity_id=raw.get("resultsClarityID"),
        )


def load_dotenv(path: str | Path | None = None, *, override: bool = False) -> dict[str, str]:
    """Load KEY=VALUE pairs from a .env file into os.environ without external deps."""
    env_path = Path(path) if path is not None else get_project_root() / ".env"
    loaded: dict[str, str] = {}
    if not env_path.is_file():
        return loaded

    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        if not key:
            continue
        loaded[key] = val
        if override:
            os.environ[key] = val
        else:
            os.environ.setdefault(key, val)
    return loaded


@dataclass(frozen=True)
class DeployConfig:
    aws_region: str = "us-east-1"
    s3_latest_bucket: str | None = None
    s3_prod_bucket: str | None = None
    s3_data_bucket: str | None = None
    cf_latest_dist_id: str | None = None
    cf_prod_dist_id: str | None = None
    current_election_table: str | None = None
    frontend_dir: Path = get_project_root().parent / "frontend"
    frontend_history_dir: Path = get_project_root().parent / "frontendHistory"

    def require(self, field_name: str, env_var: str) -> str:
        val = getattr(self, field_name)
        if not val:
            raise ValueError(
                f"Required deployment setting '{env_var}' is not configured. "
                "Set it in your environment or in .env (see .env.example)."
            )
        return str(val)

    @classmethod
    def from_env(cls, *, env_file: str | Path | None = None, use_dotenv: bool = True) -> DeployConfig:
        if use_dotenv:
            load_dotenv(env_file)
        root = get_project_root()

        def _opt(name: str) -> str | None:
            v = os.environ.get(name, "").strip()
            return v or None

        return cls(
            aws_region=_opt("GAVOTE_AWS_REGION") or cls.aws_region,
            s3_latest_bucket=_opt("GAVOTE_S3_LATEST_BUCKET"),
            s3_prod_bucket=_opt("GAVOTE_S3_PROD_BUCKET"),
            s3_data_bucket=_opt("GAVOTE_S3_DATA_BUCKET"),
            cf_latest_dist_id=_opt("GAVOTE_CF_LATEST_DIST_ID"),
            cf_prod_dist_id=_opt("GAVOTE_CF_PROD_DIST_ID"),
            current_election_table=_opt("GAVOTE_CURRENT_ELECTION_TABLE"),
            frontend_dir=Path(_opt("GAVOTE_FRONTEND_DIR") or str(root.parent / "frontend")),
            frontend_history_dir=Path(
                _opt("GAVOTE_FRONTEND_HISTORY_DIR") or str(root.parent / "frontendHistory")
            ),
        )


def load_elections(path: str | Path | None = None) -> list[ElectionConfig]:
    elections_path = Path(path) if path is not None else default_elections_path()
    with open(elections_path, encoding="utf-8") as f:
        raw_list = json.load(f)
    if not isinstance(raw_list, list):
        raise ValueError(f"Expected a JSON list in {elections_path}")

    elections = [ElectionConfig.from_dict(item) for item in raw_list]
    seen: set[str] = set()
    for e in elections:
        if e.name in seen:
            raise ValueError(f"Duplicate election name in {elections_path}: {e.name}")
        seen.add(e.name)
    return elections


def get_election(name: str, path: str | Path | None = None) -> ElectionConfig:
    for e in load_elections(path):
        if e.name == name:
            return e
    raise KeyError(f"Election '{name}' not found in elections config")


def get_latest_election(path: str | Path | None = None) -> ElectionConfig | None:
    elections = load_elections(path)
    if not elections:
        return None
    return max(elections, key=lambda e: e.date)


def list_frontend_elections(path: str | Path | None = None) -> list[str]:
    elections = [e for e in load_elections(path) if e.publish_to_frontend]
    elections.sort(key=lambda e: e.date)
    return [e.name for e in elections]


def load_normalization_tables(path: str | Path | None = None) -> dict[str, Any]:
    """Load static lookup tables from config/normalization_tables.json."""
    tables_path = (
        Path(path) if path is not None else get_project_root() / "config" / "normalization_tables.json"
    )
    with open(tables_path, encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, dict):
        raise ValueError(f"Expected a JSON object in {tables_path}")
    return data


def find_excludes_file(filename: str = "voterHistoryExcludes.txt") -> Path:
    """Locate the local gitignored voter opt-out excludes file."""
    env_path = os.environ.get("GAVOTE_VOTER_EXCLUDES_FILE")
    if env_path:
        return Path(env_path)
    root = get_project_root()
    for candidate in (Path(filename), root / filename, root / "config" / filename, root / "data" / filename):
        if candidate.exists():
            return candidate
    return root / filename
