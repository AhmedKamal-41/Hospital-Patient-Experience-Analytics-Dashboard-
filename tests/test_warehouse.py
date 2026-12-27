"""Small, offline regression tests for replacement, validation and staged writes."""

import csv
import json
from unittest.mock import Mock

import pytest

duckdb = pytest.importorskip("duckdb")
from src import warehouse as wh


def snapshot(work, facility="00123", defect=None):
    manifest = {}
    for name, spec in wh.DATASETS.items():
        path = work / (name + ".csv")
        fields = list(spec["column_map"])
        values = {
            "Facility ID": facility,
            "HCAHPS Measure ID": "H_COMP_8_Y_D_P",
            "Measure ID": "EDAC",
        }
        if name == "hcahps":
            if defect == "orphan":
                values["Facility ID"] = "other"
            if defect == "unknown":
                values["HCAHPS Measure ID"] = "H_BAD_XYZ"
            if defect == "header":
                fields.pop()
        with path.open("w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(fields)
            row = [values.get(k, "") for k in fields]
            writer.writerow(row)
            if name == "hcahps" and defect == "duplicate":
                writer.writerow(row)
        manifest[name] = {"sha256": wh.digest(path)}
    (work / "snapshot.json").write_text(json.dumps(manifest))
    if defect == "hash":
        (work / "hcahps.csv").write_text("truncated")


def test_replay_and_replacement(tmp_path):
    db = tmp_path / "db"
    for key in ("00123", "00123", "00456"):
        snapshot(tmp_path, key)
        assert wh.load(tmp_path, "local", db)["total"] == 3
        with duckdb.connect(str(db)) as con:
            for spec in wh.DATASETS.values():
                assert con.execute(
                    f"select facility_id from {spec['table']}"
                ).fetchall() == [(key,)]


@pytest.mark.parametrize("defect", ["duplicate", "hash", "orphan", "header", "unknown"])
def test_invalid_data_preserves_previous_load(tmp_path, defect):
    db = tmp_path / "db"
    snapshot(tmp_path)
    wh.load(tmp_path, "local", db)
    snapshot(tmp_path, "00456", defect)
    with pytest.raises(ValueError):
        wh.load(tmp_path, "local", db)
    with duckdb.connect(str(db)) as con:
        for spec in wh.DATASETS.values():
            assert con.execute(
                f"select facility_id from {spec['table']}"
            ).fetchall() == [("00123",)]


@pytest.mark.parametrize("case", ["success", "short_copy", "write_failure"])
def test_snowflake_transaction_boundary(tmp_path, case):
    snapshot(tmp_path)
    cur = Mock()
    cur.fetchone.return_value = (0 if case == "short_copy" else 1,)

    def respond(sql):
        if case == "write_failure" and sql.startswith(
            "INSERT OVERWRITE INTO raw.hcahps "
        ):
            raise RuntimeError("write failed")

    cur.execute.side_effect = respond
    with duckdb.connect() as con:
        counts = wh.stage(con, tmp_path)
        if case == "success":
            wh.publish_snowflake(con, cur, tmp_path, counts)
        else:
            with pytest.raises(ValueError if case == "short_copy" else RuntimeError):
                wh.publish_snowflake(con, cur, tmp_path, counts)
    calls = [c.args[0] for c in cur.execute.call_args_list]
    if case == "short_copy":
        assert "BEGIN" not in calls
        assert not any(s.startswith("INSERT") for s in calls)
    else:
        assert sum(s.startswith("COPY INTO") for s in calls) == 3
        assert all(
            s.startswith("INSERT OVERWRITE")
            for s in calls[calls.index("BEGIN") + 1 : -1]
        )
        assert calls[-1] == ("COMMIT" if case == "success" else "ROLLBACK")
