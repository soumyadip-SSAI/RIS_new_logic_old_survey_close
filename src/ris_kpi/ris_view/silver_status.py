"""RIS view step 1 — silver tables with status.

Each status table (RisView.STATUS_TABLES) is read from every UPC folder of RisView.SILVER_INPUT_DIR, stacked, given
defect_reference_id / current_status / final_status (ris_view/status.py) and saved as
<RisView.SILVER_STATUS_ROOT>/<table>.csv (the survey's folder, common/storage.py). ris_view/pipeline.py runs it in one of two modes
(ris_view/incremental.py):

  INSERT (new surveys)  silver rows of the new surveys, final_status 'Open', no DB lookup -> added to the newest saved
                        silver status table
  UPDATE (all surveys)  every silver row, status from udm_defect_reference / dlm_defect_case (RisView.DB_TABLES_DIR)
                        -> rows with a DB case update their status in the newest saved table; the others stay as they
                        are. No saved table yet -> the whole table is saved.

With RisView.ALL_OPEN = True (this copy) every status is Open in both modes and dlm_defect_case / udm_defect_reference
are not read: INSERT as above; UPDATE keeps the saved rows (final_status Open), or saves the silver rows as Open when
there is no saved table yet.

    ris-kpi ris-view --step silver-status        # this step only (UPDATE)
"""
import logging

from ris_kpi.common.db_tables import load_db_tables
from ris_kpi.common.silver import load_silver
from ris_kpi.common.storage import load_latest, save_run
from ris_kpi.config import RisView as cfg
from ris_kpi.ris_view.incremental import (INSERT, SILVER_SURVEY, UPDATE, insert_surveys, keep_surveys,
                                          update_silver_status)
from ris_kpi.ris_view.status import add_open_status, add_status, case_status

log = logging.getLogger("silver_status")


def run(mode=UPDATE, surveys=None, run_time=None):
    """mode INSERT / UPDATE; surveys: survey keys to calculate (None = all); run_time: not used (same signature as
    the other steps). Returns {table: saved table}."""

    if cfg.ALL_OPEN:
        return run_all_open(mode, surveys)

    # --- 1. Status tables (DB export), UPDATE only ---
    if mode == UPDATE:
        db = load_db_tables(cfg.DB_TABLES_DIR, cfg.STATUS_DB_TABLES)
        udm_defect_reference, cases = db["udm_defect_reference"], case_status(db["dlm_defect_case"])

    # --- 2. Silver tables (all UPCs) + status columns, into the saved table -> <table>.csv ---
    outputs = {}
    for table, defect_collection in cfg.STATUS_TABLES.items():
        silver = keep_surveys(load_silver(cfg.SILVER_INPUT_DIR, table, keep_upcs=cfg.KEEP_UPCS), surveys,
                              SILVER_SURVEY)
        base, _ = load_latest(cfg.SILVER_STATUS_ROOT, table, empty_as_null=False)
        if mode == INSERT:
            out = insert_surveys(base, add_open_status(silver, table), SILVER_SURVEY, table)
        else:
            fresh = add_status(silver, defect_collection, udm_defect_reference, cases, silver_key=cfg.STATUS_KEY[table])
            out = fresh if base is None else update_silver_status(base, fresh, table)
        save_run(out, cfg.SILVER_STATUS_ROOT, table)
        outputs[table] = out
    return outputs


def run_all_open(mode, surveys):
    """Every status Open, no DB status table read (RisView.ALL_OPEN; see the module doc)."""
    log.info("Every status Open (RisView.ALL_OPEN): dlm_defect_case / udm_defect_reference not read")
    outputs = {}
    for table in cfg.STATUS_TABLES:
        base, _ = load_latest(cfg.SILVER_STATUS_ROOT, table, empty_as_null=False)
        if mode == UPDATE and base is not None:
            out = base.assign(final_status="Open")
            log.info("  %-28s %s saved rows | final_status: Open", table, f"{len(out):,}")
        else:
            silver = keep_surveys(load_silver(cfg.SILVER_INPUT_DIR, table, keep_upcs=cfg.KEEP_UPCS), surveys,
                                  SILVER_SURVEY)
            fresh = add_open_status(silver, table)
            out = insert_surveys(base, fresh, SILVER_SURVEY, table) if mode == INSERT else fresh
        save_run(out, cfg.SILVER_STATUS_ROOT, table)
        outputs[table] = out
    return outputs
