import os
import time
from datetime import date, datetime, timedelta

import cdsapi
import ocha_stratus as stratus
import pandas as pd
import requests
import xarray as xr
from dotenv import load_dotenv
from sqlalchemy import text

from src.constants import (
    ACTION_GAUGE_THRESHOLDS,
    ACTION_MIN_GAUGES,
    DATA_STAGE,
    EWDS_NO_DATA_ERROR,
    GLOFAS_ENSEMBLE_MEMBERS,
    GLOFAS_FORECAST_MAX_AGE_DAYS,
    GLOFAS_FORECAST_MAX_TRIES,
    GLOFAS_V4_LEGACY_FROM,
    GLOFAS_V4_PROCESS_ID,
    PROJECT_PREFIX,
    READINESS_GLOFAS_THRESH,
    READINESS_MAX_LEADTIME,
)
from src.datasources import grrr
from src.utils import cds_utils

load_dotenv()

DB_SCHEMA = "projects"
DB_TABLE = "ds_aa_nga_flooding_monitoring"


def get_blob_name(data_type, station_name, date):
    filename = (
        f"glofas_{station_name}_{data_type}_{date.strftime('%Y-%m-%d')}.grib"
    )
    return f"ds-aa-nga-flooding/raw/glofas/monitoring/{filename}"


def get_glofas_forecast(
    forecast_blob_name,
    coords,
    issued_date,
    keep_local_copy=True,
    overwrite=False,
    max_wait_minutes=None,
):
    container = stratus.get_container_client("projects", DATA_STAGE)
    if (
        container.get_blob_client(forecast_blob_name).exists()
        and not overwrite
    ):
        print(f"File already exists: {forecast_blob_name}. Skipping download")
        return
    forecast_dataset = "cems-glofas-forecast"
    # EWDS form since the GloFAS v5 release (Dec 2026): system_version
    # names the GloFAS version ("operational" is gone), hydrological_model
    # is gone, forcing and timespan are required, and the variable is
    # renamed. Pinned to v4; check_glofas_v4 checks the version in the file
    # (see GLOFAS_V4_LEGACY_FROM in src/constants.py).
    forecast_request = {
        "system_version": [glofas_v4_system_version(issued_date)],
        **FORECAST_FORM,
        "year": [str(issued_date.year)],
        "month": [str(issued_date.month).zfill(2)],
        "day": [str(issued_date.day).zfill(2)],
        # Leads out to the readiness trigger's max lead time
        "leadtime_hour": [
            str(24 * lead) for lead in range(1, READINESS_MAX_LEADTIME + 1)
        ],
        "data_format": "grib2",
        "download_format": "unarchived",
        "area": coords,
    }

    cds_utils.download_raw_cds_api_to_blob(
        forecast_dataset,
        forecast_request,
        forecast_blob_name,
        keep_local_copy=keep_local_copy,
        prod_dev=DATA_STAGE,
        max_wait_minutes=max_wait_minutes,
        # Checked before the upload, so a rejected file never lands under
        # the forecast blob name
        validate=lambda path: check_glofas_v4(
            path,
            data_date=issued_date,
            n_messages=GLOFAS_ENSEMBLE_MEMBERS * READINESS_MAX_LEADTIME,
        ),
    )


# Request keys shared by the forecast download and the availability lookup
FORECAST_FORM = {
    "forcing": ["ecmwf_ifs"],
    "product_type": ["ensemble_perturbed_forecasts"],
    "timespan": ["time_mean"],
    "variable": ["average_river_discharge_in_the_last_24_hours"],
}


class NoRecentForecastError(RuntimeError):
    """EWDS lists no GloFAS v4 forecast issue recent enough to use."""


def listed_v4_issues(start, end):
    """GloFAS v4 forecast issue dates EWDS lists from ``start`` to ``end``
    (dates, inclusive), newest first. Reads the dataset's constraints, one
    call per series and month, without starting a download job. Uses the
    bounded retry settings: the default client retries a 5xx for hours."""
    client = cdsapi.Client(**cds_utils._BOUNDED_CLIENT_KWARGS).client
    days = pd.date_range(start, end, freq="D")
    listed = set()
    for version, year, month in sorted(
        {(glofas_v4_system_version(d), d.year, d.month) for d in days}
    ):
        available = client.apply_constraints(
            "cems-glofas-forecast",
            {
                **FORECAST_FORM,
                "system_version": [version],
                "year": [str(year)],
                "month": [f"{month:02d}"],
            },
        )
        for day in available.get("day", []):
            d = date(year, month, int(day))
            # Only the days that belong to the series asked for
            if glofas_v4_system_version(d) == version:
                listed.add(d)
    return sorted((d for d in listed if start <= d <= end), reverse=True)


def is_ewds_no_data(exc):
    """True if ``exc`` is the EWDS job failure for a request that matched
    no data (see EWDS_NO_DATA_ERROR in src/constants.py)."""
    if not isinstance(exc, requests.HTTPError):
        return False
    status = getattr(exc.response, "status_code", None) or 0
    lines = str(exc).strip().splitlines()
    return (
        400 <= status < 500
        and bool(lines)
        and lines[-1].strip() == EWDS_NO_DATA_ERROR
    )


def fetch_latest_v4_forecast(station_name, coords, monitoring_date, **kwargs):
    """Download the newest GloFAS v4 forecast issue EWDS lists at most
    GLOFAS_FORECAST_MAX_AGE_DAYS before ``monitoring_date`` (never after
    it). Returns ``(issue_date, blob_name)``; ``kwargs`` go to
    get_glofas_forecast. Raises NoRecentForecastError if no issue is
    listed; a listed issue that EWDS has no data for falls back to the next
    older one (see GLOFAS_FORECAST_MAX_TRIES). A ``max_wait_minutes`` in
    ``kwargs`` is one deadline for all the issues tried."""
    max_wait = kwargs.get("max_wait_minutes")
    started = time.monotonic()
    end = pd.Timestamp(monitoring_date).date()
    start = end - timedelta(days=GLOFAS_FORECAST_MAX_AGE_DAYS)
    issues = listed_v4_issues(start, end)
    if not issues:
        raise NoRecentForecastError(
            f"EWDS lists no GloFAS v4 forecast issued from {start} to {end}"
        )
    for i, issue in enumerate(issues[:GLOFAS_FORECAST_MAX_TRIES]):
        blob_name = get_blob_name("forecast", station_name, issue)
        print(f"GloFAS v4 forecast: trying the {issue} issue")
        if max_wait is not None:
            remaining = max_wait - (time.monotonic() - started) / 60
            if remaining <= 0:
                raise TimeoutError(
                    f"no time left to try the {issue} issue (one "
                    f"{max_wait:.0f} min deadline for all issues)"
                )
            kwargs["max_wait_minutes"] = remaining
        try:
            get_glofas_forecast(
                blob_name, coords, pd.Timestamp(issue), **kwargs
            )
            return issue, blob_name
        except Exception as e:
            last = i == min(len(issues), GLOFAS_FORECAST_MAX_TRIES) - 1
            if last or not is_ewds_no_data(e):
                raise
            print(f"WARNING: EWDS has no data for the {issue} issue: {e}")


def glofas_v4_system_version(issued_date):
    """EWDS system_version of the GloFAS v4 forecast issued on
    ``issued_date``: v4 issues from 9 Dec 2026 are a separate series."""
    if pd.Timestamp(issued_date).date() >= GLOFAS_V4_LEGACY_FROM:
        return "version_4_0_legacy"
    return "version_4_0"


def get_glofas_reanalysis(
    reanalysis_blob_name,
    coords,
    issued_date,
    keep_local_copy=True,
    overwrite=False,
    max_wait_minutes=None,
):
    container = stratus.get_container_client("projects", DATA_STAGE)
    if (
        container.get_blob_client(reanalysis_blob_name).exists()
        and not overwrite
    ):
        print(
            f"File already exists: {reanalysis_blob_name}. Skipping download"
        )
        return
    reanalysis_dataset = "cems-glofas-historical"
    # New dataset schema since the GloFAS v5 rollout (Aug 2026): year/month/
    # day instead of hyear/hmonth/hday, renamed variable, and a required
    # timespan. Pinned to version_4_0 — the 3,132 m3/s readiness threshold is
    # calibrated on the v4 reanalysis climatology.
    reanalysis_request = {
        "system_version": ["version_4_0"],
        "hydrological_model": ["lisflood"],
        "product_type": ["intermediate"],
        "timespan": ["time_mean"],
        "variable": ["average_river_discharge_in_the_last_24_hours"],
        "year": [str(issued_date.year)],
        "month": [str(issued_date.month).zfill(2)],
        "day": [str(issued_date.day).zfill(2)],
        "data_format": "grib2",
        "download_format": "unarchived",
        "area": coords,
    }
    cds_utils.download_raw_cds_api_to_blob(
        reanalysis_dataset,
        reanalysis_request,
        reanalysis_blob_name,
        keep_local_copy=keep_local_copy,
        prod_dev=DATA_STAGE,
        max_wait_minutes=max_wait_minutes,
        validate=lambda path: check_glofas_v4(
            path, data_date=issued_date, n_messages=1
        ),
    )


def get_google_forecasts(gauge_ids, issued_date):
    """Get the latest Google forecast issued on ``issued_date`` for each
    gauge in ``gauge_ids``."""
    res = requests.get(
        "https://floodforecasting.googleapis.com/v1/gauges:queryGaugeForecasts",  # noqa
        params={
            "key": grrr.GOOGLE_API_KEY,
            "gaugeIds": list(gauge_ids),
            "issuedTimeStart": issued_date.strftime("%Y-%m-%d"),
            "issuedTimeEnd": (issued_date + timedelta(days=1)).strftime(
                "%Y-%m-%d"
            ),
        },
    ).json()

    forecasts = res.get("forecasts", {})
    missing = [g for g in gauge_ids if g not in forecasts]
    if missing:
        print(f"WARNING: no forecast returned for gauges: {missing}")

    rows = []
    for gauge_id, gauge_forecasts in forecasts.items():
        for forecast in gauge_forecasts["forecasts"]:
            for range_item in forecast["forecastRanges"]:
                rows.append(
                    {
                        "issued_time": forecast["issuedTime"],
                        "valid_date": range_item["forecastStartTime"],
                        "value": range_item["value"],
                        "src": f"grrr_{forecast['gaugeId']}",
                    }
                )

    df = pd.DataFrame(rows)
    if df.empty:
        return df
    # In case of multiple forecasts issued from the same day, we want to keep
    # the one that was issued latest (per gauge)
    df = df[
        df.issued_time == df.groupby("src")["issued_time"].transform("max")
    ]

    # Make sure it's all in utc time
    df["issued_time"] = pd.to_datetime(df["issued_time"], utc=True)
    df["issued_date"] = df["issued_time"]
    df["valid_date"] = pd.to_datetime(df["valid_date"], utc=True)
    return df


class GlofasFileError(ValueError):
    """A downloaded GloFAS GRIB is not the file that was requested."""


class GlofasVersionError(GlofasFileError):
    """The GRIB holds GloFAS data other than v4 (see GLOFAS_V4_PROCESS_ID
    in src/constants.py)."""

    def __init__(self, message, process_ids):
        super().__init__(message)
        self.process_ids = process_ids


def check_glofas_v4(path, data_date=None, n_messages=None):
    """Raise unless every GRIB message in ``path`` is GloFAS v4.

    Reads every message: cfgrib takes attributes from the first message
    only, so a file mixing versions would pass a check on the opened
    dataset. With ``data_date`` every message must carry that date, and
    with ``n_messages`` the file must hold exactly that many messages.
    """
    # Imported here: only the GloFAS download/processing steps need
    # libeccodes, not the other tasks that import this module
    import eccodes

    process_ids, data_dates, count = set(), set(), 0
    with open(path, "rb") as f:
        while (handle := eccodes.codes_grib_new_from_file(f)) is not None:
            try:
                process_ids.add(
                    eccodes.codes_get(handle, "generatingProcessIdentifier")
                )
                data_dates.add(eccodes.codes_get(handle, "dataDate"))
                count += 1
            finally:
                eccodes.codes_release(handle)
    if process_ids != {GLOFAS_V4_PROCESS_ID}:
        raise GlofasVersionError(
            f"{path}: GRIB generatingProcessIdentifier "
            f"{sorted(process_ids)}, expected only {GLOFAS_V4_PROCESS_ID} "
            "(GloFAS v4). The readiness threshold is calibrated on v4.",
            process_ids,
        )
    if data_date is not None:
        expected = int(data_date.strftime("%Y%m%d"))
        if data_dates != {expected}:
            raise GlofasFileError(
                f"{path}: GRIB dataDate {sorted(data_dates)}, "
                f"expected {expected}"
            )
    if n_messages is not None and count != n_messages:
        raise GlofasFileError(
            f"{path}: {count} GRIB messages, expected {n_messages}"
        )


def process_glofas(blob_name, data_type, station_name):
    # Also checked before upload; checked again for files read back here
    check_glofas_v4(f"temp/{blob_name}")
    ds = xr.open_dataset(
        f"temp/{blob_name}",
        engine="cfgrib",
        decode_timedelta=True,
        backend_kwargs={
            "indexpath": "",
        },
    )
    # The discharge variable's GRIB name has changed between request forms
    # (dis24 in the old forecast form, avg_dis in the current one), so take
    # the single data variable generically
    var_name = list(ds.data_vars)[0]
    ds = ds[var_name]
    # Take the ensemble mean if forecast
    if data_type == "glofas_forecast":
        ds = ds.mean(dim="number")
    df = (
        ds.assign_coords(valid_time=ds["valid_time"] - pd.Timedelta(hours=24))
        .to_dataframe()
        .reset_index()
    )
    df["valid_date"] = pd.to_datetime(df["valid_time"])
    df["src"] = f"{data_type}_{station_name}"
    df = df.rename(columns={var_name: "value", "time": "issued_date"})
    return df[["issued_date", "valid_date", "value", "src"]]


def get_database_forecast(monitoring_date):
    engine = stratus.get_engine(stage=DATA_STAGE)
    with engine.connect() as con:
        df = pd.read_sql(
            text(
                f"""
            select * from {DB_SCHEMA}.{DB_TABLE}
            where monitoring_date = :monitoring_date
            order by valid_date
            """  # noqa: E231
            ),
            con=con,
            params={"monitoring_date": monitoring_date},
        )
    if len(df) == 0:
        raise Exception(f"No data saved for {monitoring_date}")
    # A rerun can save a different forecast issue than the first run for
    # the same monitoring date (newer once it is listed, or older after a
    # no-data fallback), and the upsert only replaces the valid dates both
    # issues share. The issue saved last is the only one with all its
    # valid dates, so keep, per forecast source, the issue with the most
    # rows (the newest on a tie).
    is_forecast = df.src.str.contains("glofas_forecast")
    if is_forecast.any():
        issued = pd.to_datetime(df.issued_date)
        kept = (
            pd.DataFrame({"src": df.src, "issued": issued})[is_forecast]
            .value_counts()
            .reset_index(name="n")
            .sort_values(["n", "issued"])
            .drop_duplicates("src", keep="last")
        )
        in_kept = pd.MultiIndex.from_arrays([df.src, issued]).isin(
            pd.MultiIndex.from_frame(kept[["src", "issued"]])
        )
        df = df[~is_forecast | in_kept].reset_index(drop=True)
    return df


def get_latest_monitoring_date():
    """Most recent monitoring_date with saved forecast data."""
    engine = stratus.get_engine(stage=DATA_STAGE)
    with engine.connect() as con:
        result = con.execute(
            text(f"select max(monitoring_date) from {DB_SCHEMA}.{DB_TABLE}")
        ).scalar()
    if result is None:
        raise Exception(f"No data found in {DB_SCHEMA}.{DB_TABLE}")
    return pd.Timestamp(result).to_pydatetime()


def resolve_monitoring_date():
    """Monitoring date for the tasks downstream of check_forecasts.

    ``MONITORING_DATE`` if set. On Databricks it always is: the job's
    ``monitoring_date`` parameter defaults to the run's start date, shared by
    every task. Never re-derive "today" in a downstream task: check_forecasts
    can sit in the EWDS queue for hours, and a run that crosses midnight UTC
    would then look up the next day, which has no rows (run of 2026-11-05:
    check_forecasts saved 2026-11-05 at 01:58 UTC on the 6th, save_plots
    asked for the 6th).

    Fallback when unset (GitHub Actions / local runs): the date
    check_forecasts last saved, accepted only if it is today or yesterday.
    """
    value = os.getenv("MONITORING_DATE", "")
    if value:
        return datetime.strptime(value, "%Y-%m-%d")
    latest = get_latest_monitoring_date()
    today = datetime.today().date()
    # Same run → saved today or, after a midnight crossing, yesterday.
    # Older: check_forecasts saved nothing for this run. Newer: a row this
    # run did not write (e.g. a mistyped backfill date).
    if not today - timedelta(days=1) <= latest.date() <= today:
        raise Exception(
            f"Latest saved monitoring date is {latest.date()}, not today or "
            "yesterday: set MONITORING_DATE explicitly"
        )
    return latest


def evaluate_trigger(df):
    """Evaluate the 2026 framework triggers from one monitoring day's
    forecasts.

    - Action: >= ACTION_MIN_GAUGES of the selected GRRR gauges exceed their
      individual 4-yr RP threshold on the same forecast valid day.
    - Readiness: GloFAS ensemble-mean forecast at Wuroboki exceeds
      READINESS_GLOFAS_THRESH at a lead time <= READINESS_MAX_LEADTIME days,
      OR the latest GloFAS reanalysis at Wuroboki exceeds the same threshold
      (near-real-time supplementary condition).
    """
    assert df.monitoring_date.nunique() == 1

    df_glofas = df[df.src.str.contains("glofas_forecast")].copy()
    df_reanalysis = df[df.src.str.contains("glofas_reanalysis")].copy()
    df_google = df[df.src.str.startswith("grrr_")].copy()
    # check_forecasts saves the day without a forecast when no usable v4
    # forecast was available; readiness then rests on the reanalysis alone
    glofas_forecast_available = bool(len(df_glofas))
    glofas_forecast_issued = (
        str(pd.Timestamp(df_glofas.issued_date.max()).date())
        if glofas_forecast_available
        else None
    )
    glofas_reanalysis_available = bool(len(df_reanalysis))
    readiness_checked = (
        glofas_forecast_available or glofas_reanalysis_available
    )

    # Coerce as the database returns plain dates
    leadtime_days = (
        pd.to_datetime(df_glofas.valid_date)
        - pd.to_datetime(df_glofas.issued_date)
    ).dt.days
    df_glofas = df_glofas[leadtime_days <= READINESS_MAX_LEADTIME]
    readiness_forecast = bool(
        (df_glofas.value > READINESS_GLOFAS_THRESH).any()
    )
    readiness_reanalysis = bool(
        (df_reanalysis.value > READINESS_GLOFAS_THRESH).any()
    )
    readiness = readiness_forecast | readiness_reanalysis

    # astype(float): with no Google rows the mapped column is string-typed,
    # and comparing it with the values raises on pandas 3
    df_google["threshold"] = (
        df_google.src.str.removeprefix("grrr_")
        .map(ACTION_GAUGE_THRESHOLDS)
        .astype(float)
    )
    df_google = df_google.dropna(subset=["threshold"])
    df_google["exceeds"] = df_google.value > df_google.threshold
    daily_counts = df_google.groupby("valid_date")["exceeds"].sum()
    max_gauges = int(daily_counts.max()) if len(daily_counts) else 0

    return {
        "action": max_gauges >= ACTION_MIN_GAUGES,
        "readiness": readiness,
        "readiness_forecast": readiness_forecast,
        "readiness_reanalysis": readiness_reanalysis,
        "glofas_forecast_available": glofas_forecast_available,
        "glofas_forecast_issued": glofas_forecast_issued,
        "glofas_reanalysis_available": glofas_reanalysis_available,
        "readiness_checked": readiness_checked,
        "max_gauges_exceeding": max_gauges,
        "max_gauges_date": (
            daily_counts.idxmax() if len(daily_counts) else None
        ),
        "n_gauges_reporting": df_google.src.nunique(),
        "glofas_max": (
            float(df_glofas.value.max()) if len(df_glofas) else None
        ),
        "reanalysis_max": (
            float(df_reanalysis.value.max()) if len(df_reanalysis) else None
        ),
    }


def check_trigger_status(monitoring_date):
    return evaluate_trigger(get_database_forecast(monitoring_date))


def _run_problems_blob_name(monitoring_date):
    return (
        f"{PROJECT_PREFIX}/monitoring/run_problems/"
        f"{monitoring_date.strftime('%Y-%m-%d')}.txt"
    )


def save_run_problems(monitoring_date, problems):
    """Record what check_forecasts could not check for ``monitoring_date``,
    one problem per line. Written on every run, empty when there is
    nothing to report, so a rerun replaces an earlier record (an upload
    only: no read or delete permission needed on the write token).
    export_monitoring_status.py fails the job on a non-empty record, after
    the email and status page have gone out, so the on_failure email is
    sent."""
    container = stratus.get_container_client(
        "projects", DATA_STAGE, write=True
    )
    blob_name = _run_problems_blob_name(monitoring_date)
    # One line per problem: EWDS errors span several lines
    record = "\n".join(" ".join(p.split()) for p in problems)
    container.upload_blob(blob_name, record.encode(), overwrite=True)
    if problems:
        print(f"Recorded {len(problems)} problem(s) in {blob_name}")


def load_run_problems(monitoring_date):
    container = stratus.get_container_client("projects", DATA_STAGE)
    blob = container.get_blob_client(_run_problems_blob_name(monitoring_date))
    if not blob.exists():
        return []
    text = blob.download_blob().readall().decode()
    return [line for line in text.splitlines() if line.strip()]
