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

With RisView.FIXED_STATUS ('Closed' in this copy) every status is that value in both modes and dlm_defect_case /
udm_defect_reference are not read: INSERT adds the silver rows with it; UPDATE sets it on the saved rows, or saves the
silver rows with it when there is no saved table yet.

    ris-kpi ris-view --step silver-status        # this step only (UPDATE)
"""
import logging

from ris_kpi.common.db_tables import load_db_tables
from ris_kpi.common.silver import load_silver
from ris_kpi.common.storage import load_latest, save_run
from ris_kpi.config import RisView as cfg
from ris_kpi.ris_view.incremental import (INSERT, SILVER_SURVEY, UPDATE, insert_surveys, keep_surveys,
                                          update_silver_status)
from ris_kpi.ris_view.status import add_fixed_status, add_open_status, add_status, case_status

log = logging.getLogger("silver_status")


def run(mode=UPDATE, surveys=None, run_time=None):
    """mode INSERT / UPDATE; surveys: survey keys to calculate (None = all); run_time: not used (same signature as
    the other steps). Returns {table: saved table}."""

    if cfg.FIXED_STATUS:
        return run_fixed_status(mode, surveys, cfg.FIXED_STATUS)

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


def run_fixed_status(mode, surveys, status):
    """Every status = status (RisView.FIXED_STATUS), no DB status table read (see the module doc)."""
    log.info("Every status %s (RisView.FIXED_STATUS): dlm_defect_case / udm_defect_reference not read", status)
    outputs = {}
    for table in cfg.STATUS_TABLES:
        base, _ = load_latest(cfg.SILVER_STATUS_ROOT, table, empty_as_null=False)
        if mode == UPDATE and base is not None:
            out = base.assign(final_status=status)
            log.info("  %-28s %s saved rows | final_status: %s", table, f"{len(out):,}", status)
        else:
            silver = keep_surveys(load_silver(cfg.SILVER_INPUT_DIR, table, keep_upcs=cfg.KEEP_UPCS), surveys,
                                  SILVER_SURVEY)
            fresh = add_fixed_status(silver, table, status)
            out = insert_surveys(base, fresh, SILVER_SURVEY, table) if mode == INSERT else fresh
        save_run(out, cfg.SILVER_STATUS_ROOT, table)
        outputs[table] = out
    return outputs
