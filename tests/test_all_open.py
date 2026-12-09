"""ris_kpi_golden_survey_processed_open: every status Open, dlm_defect_case / udm_defect_reference never read."""
import pytest

from ris_kpi.common import storage
from ris_kpi.config import RisView
from ris_kpi.ris_view import incremental as inc
from ris_kpi.ris_view import silver_status

from test_new_logic import rows


def test_switch_is_on_in_this_copy():
    assert RisView.ALL_OPEN


def test_insert_and_update_all_open_without_db(monkeypatch, tmp_path):
    monkeypatch.setattr(RisView, "SILVER_STATUS_ROOT", tmp_path)
    monkeypatch.setattr(silver_status, "load_silver",
                        lambda folder, table, **kw: rows(id=["1", "2"], defect_id=["D1", "D2"], breach_flag=["1", "0"]))
    monkeypatch.setattr(silver_status, "load_db_tables",
                        lambda *a, **k: pytest.fail("dlm_defect_case / udm_defect_reference must not be read"))
    for mode in (inc.INSERT, inc.UPDATE):
        out = silver_status.run(mode=mode, surveys=None)
        assert set(out) == set(RisView.STATUS_TABLES)
        assert all(df["final_status"].tolist() == ["Open", "Open"] for df in out.values())
    saved = storage.read_text(storage.find_latest(tmp_path, "master_pothole"), empty_as_null=False)
    assert saved["final_status"].tolist() == ["Open", "Open"] and len(saved) == 2


def test_update_without_saved_table_is_open(monkeypatch, tmp_path):
    monkeypatch.setattr(RisView, "SILVER_STATUS_ROOT", tmp_path)
    monkeypatch.setattr(silver_status, "load_silver", lambda folder, table, **kw: rows(id=["1"], defect_id=["D1"]))
    monkeypatch.setattr(silver_status, "load_db_tables", lambda *a, **k: pytest.fail("DB read"))
    out = silver_status.run(mode=inc.UPDATE)
    assert all(df["final_status"].tolist() == ["Open"] for df in out.values())
