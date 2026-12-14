import os
import sys
import time
from datetime import datetime, timedelta

import ocha_stratus as stratus
import pandas as pd
from dotenv import load_dotenv

from src.constants import (
    ACTION_GAUGE_THRESHOLDS,
    DATA_STAGE,
    EWDS_FORECAST_MAX_WAIT_MIN,
    EWDS_REANALYSIS_BUDGET_MIN,
    EWDS_REANALYSIS_MIN_WAIT_MIN,
)
from src.datasources import glofas
from src.monitoring import etl

load_dotenv()

if __name__ == "__main__":
    update_date_formatted = os.getenv("MONITORING_DATE", "")
    if not update_date_formatted:
        update_date_formatted = datetime.today().strftime("%Y-%m-%d")
    update_date = datetime.strptime(update_date_formatted, "%Y-%m-%d")

    print(f"Retrieving flood forecasts for date: {update_date_formatted}")
    station_name = "wuroboki"
    overwrite = True

    # --- 1. GloFAS forecast + reanalysis at Wuroboki (readiness trigger)...
    # A missing forecast must not stop the run: the reanalysis branch of the
    # readiness trigger and the Google action trigger still evaluate, and
    # the email, chart and status page say the forecast was unavailable.
    # Expected case, quiet: EWDS has not published the day's v4 issue yet,
    # within limits (see EWDS_NOT_PUBLISHED_ERROR in src/constants.py). Any
    # other failure (EWDS error or timeout, expired key, a v5 file, blob
    # error, a bug) is recorded as a run problem, and
    # export_monitoring_status.py fails the job once the outputs have gone
    # out (see etl.save_run_problems).
    coords = glofas.get_coords(station_name)
    forecast_blob_name = etl.get_blob_name(
        "forecast", station_name, update_date
    )
    df_forecast = pd.DataFrame()
    problems = []
    try:
        etl.get_glofas_forecast(
            forecast_blob_name,
            coords,
            update_date,
            overwrite=overwrite,
            max_wait_minutes=EWDS_FORECAST_MAX_WAIT_MIN,
        )
        df_forecast = etl.process_glofas(
            forecast_blob_name, "glofas_forecast", station_name
        )
    except Exception as e:
        print(
            f"WARNING: no usable GloFAS v4 forecast for "
            f"{update_date_formatted}: {e}"
        )
        try:
            problem = etl.forecast_failure_problem(
                e, update_date, station_name
            )
        except Exception as e2:
            problem = (
                f"GloFAS forecast: {type(e).__name__}: {e} (classifying "
                f"the failure also failed: {e2})"
            )
        if problem:
            problems.append(problem)

    # NOTE that we're saving the reanalysis data based on the day it was
    # MONITORED and NOT for the day that it is valid! The intermediate
    # reanalysis lags by a few days (more during CDS product transitions),
    # so walk back from -2 days until an available day is found. A missing
    # reanalysis must never break the run — the readiness forecast branch
    # and the action trigger still work without it. The EWDS wait is capped
    # at EWDS_REANALYSIS_BUDGET_MIN in total (see src/constants.py).
    reanalysis_blob_name = etl.get_blob_name(
        "reanalysis", station_name, update_date
    )
    df_reanalysis = pd.DataFrame()
    reanalysis_deadline = time.monotonic() + EWDS_REANALYSIS_BUDGET_MIN * 60
    for days_back in range(2, 8):
        reanalysis_update = update_date - timedelta(days=days_back)
        wait_min = max(
            (reanalysis_deadline - time.monotonic()) / 60,
            EWDS_REANALYSIS_MIN_WAIT_MIN,
        )
        try:
            etl.get_glofas_reanalysis(
                reanalysis_blob_name,
                coords,
                reanalysis_update,
                overwrite=overwrite,
                max_wait_minutes=wait_min,
            )
            df_reanalysis = etl.process_glofas(
                reanalysis_blob_name, "glofas_reanalysis", station_name
            )
            break
        except Exception as e:
            print(f"No reanalysis for {reanalysis_update.date()}: {e}")
    if df_reanalysis.empty:
        print("WARNING: no GloFAS reanalysis available in the last 7 days")
        if df_forecast.empty:
            problems.append(
                "No GloFAS v4 forecast or reanalysis: the readiness trigger "
                "was not checked"
            )

    # --- 2. Google forecasts for the action-trigger gauges...
    df_google = etl.get_google_forecasts(
        list(ACTION_GAUGE_THRESHOLDS), update_date
    )

    # --- 3. Combine and save to database...
    if df_google.empty:
        problems.append(
            "No Google Flood Hub forecasts returned: the action trigger was "
            "not checked"
        )
    etl.save_run_problems(update_date, problems)

    frames = [
        d for d in (df_forecast, df_reanalysis, df_google) if not d.empty
    ]
    if not frames:
        raise RuntimeError(
            f"No GloFAS or Google data for {update_date_formatted}: "
            "nothing to save"
        )
    df_all = pd.concat(frames)
    df_all["monitoring_date"] = update_date
    engine = stratus.get_engine(stage=DATA_STAGE, write=True)
    df_all.to_sql(
        etl.DB_TABLE,  # This table was created manually
        schema=etl.DB_SCHEMA,
        con=engine,
        if_exists="append",
        index=False,
        method=stratus.postgres_upsert,
    )
    print(f"{len(df_all)} rows saved to {etl.DB_SCHEMA}.{etl.DB_TABLE}!")

    # eccodes/cfgrib segfault during interpreter teardown on linux (bundled
    # eccodeslib frees GRIB handles in the wrong order at exit), turning a
    # fully successful run into exit code 139. All work is done at this
    # point, so skip teardown entirely. Real failures above still raise and
    # exit non-zero.
    sys.stdout.flush()
    os._exit(0)
