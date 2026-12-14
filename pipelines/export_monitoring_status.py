"""Export a small status.json + latest chart snapshot for the static 2026
monitoring status page (exploration/2026/cerf/monitoring/).

Reuses the same evaluation functions the email pipelines call
(src.monitoring.etl.evaluate_trigger, src.monitoring.flash.evaluate_flash)
so the numbers on the static page always match what went out in the last
monitoring email — this script only adds a JSON/image export step, it does
not recompute trigger logic independently.

Run once per pipeline, each invocation only touches its own section of
status.json (the two pipelines run on independent schedules):

    python pipelines/export_monitoring_status.py riverine
    python pipelines/export_monitoring_status.py flash
"""

import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

# ocha_stratus reads its DB credentials as module-level constants at import
# time, so .env must be loaded before it (or anything that imports it, e.g.
# src.monitoring.etl/flash) is imported for the first time.
load_dotenv()

import ocha_stratus as stratus  # noqa: E402
from azure.core.exceptions import ResourceNotFoundError  # noqa: E402

from src.constants import DATA_STAGE, PROJECT_PREFIX, STAGE  # noqa: E402
from src.monitoring import etl, flash  # noqa: E402

OUT_DIR = Path(
    os.environ.get("STATUS_OUT_DIR", "exploration/2026/cerf/monitoring")
)
STATUS_PATH = OUT_DIR / "status.json"
# Blob handoff (Databricks): with STATUS_BLOB_PREFIX set, status.json is
# seeded from <prefix>/status.json in the projects container before the
# section is updated, and status.json + this section's chart are uploaded
# back afterwards. deploy-app-cron.yml copies them into the Pages site. The
# GHA workflows instead pushed the files to the monitoring-status branch.
STATUS_BLOB_PREFIX = os.environ.get("STATUS_BLOB_PREFIX", "").strip("/")


def _download_blob(blob_name, dest_path):
    """Download blob_name to dest_path. Returns False (leaving dest_path
    untouched) if the blob doesn't exist yet — this happens if the export
    runs before the pipeline that generates today's chart has finished, and
    shouldn't take down the whole status update over a missing image."""
    container = stratus.get_container_client("projects", DATA_STAGE)
    try:
        data = container.get_blob_client(blob_name).download_blob().readall()
    except ResourceNotFoundError:
        print(f"  Warning: blob not found yet: {blob_name}")
        return False
    dest_path.write_bytes(data)
    return True


def _load_status():
    if STATUS_BLOB_PREFIX:
        _download_blob(f"{STATUS_BLOB_PREFIX}/status.json", STATUS_PATH)
    if STATUS_PATH.exists():
        return json.loads(STATUS_PATH.read_text())
    return {}


def _upload_status(chart_name):
    container = stratus.get_container_client("projects", DATA_STAGE, write=True)
    for path in (STATUS_PATH, OUT_DIR / chart_name):
        if not path.exists():
            continue
        blob_name = f"{STATUS_BLOB_PREFIX}/{path.name}"
        container.upload_blob(blob_name, path.read_bytes(), overwrite=True)
        print(f"  Uploaded {blob_name}")


def export_riverine(prev):
    monitoring_date = etl.get_latest_monitoring_date()
    df = etl.get_database_forecast(monitoring_date)
    result = etl.evaluate_trigger(df)
    date_str = monitoring_date.strftime("%Y-%m-%d")

    blob_name = (
        f"{PROJECT_PREFIX}/monitoring/{date_str}_{result['action']}.png"
    )
    chart_path = OUT_DIR / "riverine_latest.png"
    fresh = _download_blob(blob_name, chart_path)
    chart_stale = not fresh and bool(prev) and chart_path.exists()

    return {
        "date": date_str,
        "action": result["action"],
        "readiness": result["readiness"],
        "readiness_forecast": result["readiness_forecast"],
        "readiness_reanalysis": result["readiness_reanalysis"],
        "glofas_forecast_available": result["glofas_forecast_available"],
        "glofas_forecast_issued": result["glofas_forecast_issued"],
        "glofas_reanalysis_available": result["glofas_reanalysis_available"],
        "readiness_checked": result["readiness_checked"],
        "max_gauges_exceeding": result["max_gauges_exceeding"],
        "n_gauges_reporting": result["n_gauges_reporting"],
        "glofas_max": result["glofas_max"],
        "reanalysis_max": result["reanalysis_max"],
        "chart": "riverine_latest.png" if (fresh or chart_stale) else None,
        "chart_stale": chart_stale,
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }


def export_flash(prev):
    df = flash.load_exposure()
    status = flash.evaluate_flash(df)
    date_str = status["latest_date"].strftime("%Y-%m-%d")

    blob_name = flash.get_flash_plot_blob_name(date_str, status["triggered"])
    chart_path = OUT_DIR / "flash_latest.png"
    fresh = _download_blob(blob_name, chart_path)
    chart_stale = not fresh and bool(prev) and chart_path.exists()

    return {
        "date": date_str,
        "triggered": status["triggered"],
        "warning": status["warning"],
        "thresholds_pending": status["thresholds_pending"],
        "lgas": {
            pcode: {
                "name": lga["name"],
                "rolling": lga["rolling"],
                "threshold": lga["threshold"],
                "exceeds": lga["exceeds"],
                "warning": lga["warning"],
            }
            for pcode, lga in status["lgas"].items()
        },
        "chart": "flash_latest.png" if (fresh or chart_stale) else None,
        "chart_stale": chart_stale,
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("section", choices=["riverine", "flash"])
    args = parser.parse_args()

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    combined = _load_status()

    if args.section == "riverine":
        combined["riverine"] = export_riverine(combined.get("riverine"))
    else:
        combined["flash"] = export_flash(combined.get("flash"))

    STATUS_PATH.write_text(json.dumps(combined, indent=2) + "\n")
    print(f"Wrote {STATUS_PATH} (section: {args.section})")
    if STATUS_BLOB_PREFIX:
        _upload_status(f"{args.section}_latest.png")

    # Last task of the riverine job: fail it, now that the email and status
    # page have gone out, if check_forecasts recorded run problems (a
    # trigger that could not be checked, or an unexpected GloFAS forecast
    # failure). The on_failure email then reaches the maintainer. A v4
    # issue EWDS has not published yet is expected and is not a problem on
    # its own. The record is looked up by the run's
    # MONITORING_DATE (the latest saved date if unset). Only on the blob
    # path (Databricks): there the status upload above has already
    # happened, while the GHA fallback still pushes the page after this
    # script, so it only gets a warning.
    if args.section == "riverine":
        riverine = combined["riverine"]
        check_date = os.getenv("MONITORING_DATE") or riverine["date"]
        problems = etl.load_run_problems(
            datetime.strptime(check_date, "%Y-%m-%d")
        )
        if problems:
            message = (
                f"Riverine run for {check_date}: the email and status page "
                "went out, with these problems: " + "; ".join(problems)
            )
            if STATUS_BLOB_PREFIX:
                raise RuntimeError(message)
            print(f"WARNING: {message}")
