import os
from datetime import date

CERF_YEARS = [2013, 2018, 2022]
ADAMAWA = "NG002"
WUROBOKI_LAT = 9.375
WUROBOKI_LON = 12.78
# new values for 2025 reanalysis
WUROBOKI_LAT_NEW = 9.375
WUROBOKI_LON_NEW = 12.775

WUROBOKI_2YRPR = 2200
WUROBOKI_3YRPR = 2669
# this is a visual guess from the GloFAS plot
WUROBOKI_5YRPR = 6800
BORNO = "NG008"
AOI_ADM1_PCODES = ["NG008", "NG036", "NG002"]
AOI_ADM2_PCODES = [
    "NG008001",
    "NG008002",
    "NG036001",
    "NG008003",
    "NG008004",
    "NG008005",
    "NG036002",
    "NG008006",
    "NG036003",
    "NG008007",
    "NG002001",
    "NG008008",
    "NG036004",
    "NG002002",
    "NG036005",
    "NG002003",
    "NG036006",
    "NG002005",
    "NG002004",
    "NG008009",
    "NG036007",
    "NG036008",
    "NG002006",
    "NG008010",
    "NG008011",
    "NG008012",
    "NG002007",
    "NG002008",
    "NG036009",
    "NG008013",
    "NG008014",
    "NG008015",
    "NG036010",
    "NG008016",
    "NG008017",
    "NG008018",
    "NG002009",
    "NG036011",
    "NG002010",
    "NG008019",
    "NG008020",
    "NG008021",
    "NG002011",
    "NG008022",
    "NG002012",
    "NG002013",
    "NG008023",
    "NG008024",
    "NG002014",
    "NG002015",
    "NG036012",
    "NG008025",
    "NG008026",
    "NG036013",
    "NG002016",
    "NG036014",
    "NG008027",
    "NG002017",
    "NG002018",
    "NG036015",
    "NG002019",
    "NG002020",
    "NG002021",
    "NG036016",
    "NG036017",
]

JAKUSKO = "NG036009"
JERE = "NG008013"
NGALA = "NG008025"
DIKWA = "NG008008"

MONGUNO = "NG008024"
MARTE = "NG008022"
MAFA = "NG008019"

EXP_HRP_BORNO_ADM2_PCODES = [JERE, NGALA, DIKWA]
EXP_HRP_ADM2_PCODES = [JERE, NGALA, DIKWA, JAKUSKO]

BAMA = "NG008003"
NUMAN = "NG002016"

PRIORITYONE_ADM2_PCODES = [BAMA, NUMAN]
PRIORITYTWO_ADM2_PCODES = [DIKWA, NGALA]

ALL_PRIORITY_ADM2_PCODES = PRIORITYONE_ADM2_PCODES + PRIORITYTWO_ADM2_PCODES

# Benue riverine LGAs
FUFORE2 = "NG002002"
YOLASOUTH2 = "NG002021"
YOLANORTH2 = "NG002020"
GIREI2 = "NG002005"
DEMSA2 = "NG002001"
NUMAN2 = "NG002016"
LAMURDE2 = "NG002009"

BENUE_ADM2_PCODES = [
    FUFORE2,
    YOLASOUTH2,
    YOLANORTH2,
    GIREI2,
    DEMSA2,
    NUMAN2,
    LAMURDE2,
]


# NHF flash LGAs
BAMA2 = "NG008003"
BADE2 = "NG036001"
KARASUWA2 = "NG036010"
MADAGALI2 = "NG002010"
MAIDUGURI2 = "NG008021"
NGALA2 = "NG008025"

NHF_FLASH_LGAS = [
    BAMA2,
    BADE2,
    KARASUWA2,
    MADAGALI2,
    MAIDUGURI2,
    NGALA2,
]

PROJECT_PREFIX = "ds-aa-nga-flooding"

# --- 2025 framework thresholds (superseded by the 2026 framework below;
# kept for historical notebooks/analysis) ---
GLOFAS_THRESH = 3132
GOOGLE_THRESH = 1195

GLOFAS_WARNING_THRESH = 2800
GOOGLE_WARNING_THRESH = 1000

# --- 2026 endorsed framework (Adamawa riverine) ---
# Action trigger: fires when >= ACTION_MIN_GAUGES of the 10 selected Google
# GRRR gauges simultaneously exceed their individual 4-yr empirical Weibull
# RP threshold (wet-season Aug-Nov annual maxima, GRRR reanalysis 1998-2023)
# on the same valid day. Thresholds from
# exploration/2026/cerf/workflow/06_trigger_definition.ipynb.
ACTION_GAUGE_THRESHOLDS = {
    "hybas_1120842990": 1110.8,
    "hybas_1120843610": 1101.5,
    "hybas_1120845060": 1102.2,
    "hybas_1120849600": 1113.7,
    "hybas_1120848550": 1106.0,
    "hybas_1121970280": 1110.1,
    "hybas_1120842550": 1114.0,  # Wuroboki / Kangli (quality-verified)
    "hybas_1120840700": 1112.6,
    "hybas_1120840560": 1117.1,
    "hybas_1120840690": 142.7,  # small-tributary outlier, retained by design
}
ACTION_MIN_GAUGES = 6

# Readiness trigger (Option A): GloFAS ensemble-mean forecast at Wuroboki
# exceeds 3,132 m3/s at lead time <= 12 days. From
# exploration/2026/cerf/workflow/07_readiness_trigger.ipynb.
READINESS_GLOFAS_THRESH = 3132.0
READINESS_MAX_LEADTIME = 12  # days

# The readiness threshold is calibrated on GloFAS v4, so only v4 data may
# reach it. GloFAS v5 is operational from the 9 Dec 2026 issue. EWDS
# (notice of 14 Dec 2026) publishes the v4 forecasts as system_version
# version_4_0 for issues up to 8 Dec 2026 and version_4_0_legacy for issues
# from 9 Dec 2026, produced for 10 months after the v5 release. Before that
# notice, a version_4_0 request for a later issue returned the v5 file (the
# 13 Dec 2026 "v4" and v5 downloads were byte-identical), so the version in
# the request is not trusted: etl.check_glofas_v4 reads the
# generatingProcessIdentifier of every GRIB message and rejects anything
# but v4. ecCodes (grib2/localConcepts/hydro/configurationConcept.lisflood
# .def) defines 40 = GloFAS v3.1, 41 = v4.0, 42 = v5.0; observed 41 on the
# version_4_0 issues 2026-11-20 and 2026-12-08, on the version_4_0_legacy
# issue 2026-12-11 and on the intermediate reanalysis, 42 on v5. (Old-form
# files carry 5: a legacy encoding, also rejected.) The 2026-12-08 issue
# gave the same ensemble-mean values from the old and new request forms.
GLOFAS_V4_LEGACY_FROM = date(2026, 12, 9)
GLOFAS_V4_PROCESS_ID = 41
GLOFAS_ENSEMBLE_MEMBERS = 50
# EWDS publishes the version_4_0_legacy issues a few days late (on 14 Dec
# 2026 the newest was the 11 Dec issue, while v5 had 14 Dec). The run
# therefore uses the newest v4 issue EWDS lists (dataset constraints, no
# download job) at most GLOFAS_FORECAST_MAX_AGE_DAYS before the monitoring
# date, with lead times counted from that issue (decided 14 Dec 2026).
# Past that age the forecast counts as unavailable and is a run problem,
# which fails the job at the end (export_monitoring_status.py) after the
# outputs have gone out. A listed issue whose download fails with
# EWDS_NO_DATA_ERROR (listed but not retrievable) falls back to the next
# older listed issue, up to GLOFAS_FORECAST_MAX_TRIES issues in all; any
# other download failure does not, so a slow EWDS queue is waited out once.
GLOFAS_FORECAST_MAX_AGE_DAYS = 7
GLOFAS_FORECAST_MAX_TRIES = 2
EWDS_NO_DATA_ERROR = "The job failed with: MultiAdaptorNoDataError"

# EWDS queue limits for check_forecasts. Since the 2026-10-26 EWDS
# "protection measures" one newly computed request can sit queued for hours
# (5h41m on the 2026-11-05 run). The reanalysis is supplementary: after
# EWDS_REANALYSIS_BUDGET_MIN in total, give up and fall back to older days,
# which earlier runs usually had computed and which then return in seconds.
# The forecast wait is capped too: after the cap the run carries on without
# the forecast and reports it as unavailable (check_forecasts.py). Both are
# 60 min (cut from 600 and 180 on 14 Dec 2026 to keep the job cluster
# from running for hours): a normal night's whole check_forecasts task
# takes 12-29 min, cluster start included, and a forecast hours late is no
# use to an evening email. On the 25 Nov 2026 slow-queue night the 600 min
# cap was reached (Chad, with no cap, ran 18.5 h). Timed-out requests are
# deleted on EWDS.
EWDS_REANALYSIS_BUDGET_MIN = float(
    os.getenv("EWDS_REANALYSIS_BUDGET_MIN", "60")
)
# After the budget is spent, each remaining older day still gets this long:
# enough for an already-computed result, not for a new one. A day whose
# request timed out (and was deleted) yesterday is never computed, so on
# several slow-queue days running the walk-back can come back empty. That
# costs a WARNING, not the run (readiness forecast + action still evaluate).
EWDS_REANALYSIS_MIN_WAIT_MIN = 2.0
EWDS_FORECAST_MAX_WAIT_MIN = float(
    os.getenv("EWDS_FORECAST_MAX_WAIT_MIN", "60")
)

# --- Listmonk email dispatch ---
# Lists are resolved by tag at runtime (never by hardcoded id). Created by
# pipelines/setup_nga_listmonk_lists.py.
LISTMONK_PROJECT_TAG = "ds-aa-nga-flooding"
LISTMONK_LISTS = {
    "info": {
        "name": "[AA framework] Nigeria flooding (informational)",
        "tag": "nga:info",
    },
    "trigger": {
        "name": "[AA framework] Nigeria flooding (trigger)",
        "tag": "nga:trigger",
    },
    # Test recipients. Created by the setup script but NOT populated from the
    # distribution list; add dev/test subscribers manually. When STAGE != prod
    # the dispatch routes ALL sends here instead of info/trigger, so real
    # sends can be exercised without reaching the real audience.
    "test": {
        "name": "[TEST] Nigeria flooding",
        "tag": "nga:test",
        "extra_tags": ["TEST"],
    },
}

# --- 2026 NHF flash-flood observational trigger ---
# 4 LGAs selected by NiHSA 2026 composite at-risk-community score (see
# exploration/2026/cerf/notes/trigger_development.md on govt-2026-prep).
# Indicator: daily FloodScan SFED x WorldPop population exposure per LGA
# (from the live floodexposure-monitoring pipeline, DB app.floodscan_exposure,
# prod), 3-day rolling mean. Fires when any LGA exceeds its threshold.
# Thresholds from the 2026 framework document (pending publication),
# independently validated against the operational data source: each value
# reproduces (within interpolation noise, <1-3%) as the empirical Weibull
# ~7.75-yr RP of calendar-year annual maxima (1998-2025) of the 3-day
# rolling mean of app.floodscan_exposure daily sums — i.e. each LGA
# exceeds its threshold in exactly 3 of 28 historical years (equal
# per-LGA probability), and the combined any-LGA trigger fires in 8 of 28
# years (~3.5-yr RP: 1999, 2000, 2006, 2011, 2020, 2021, 2022, 2024).
# The monitoring aggregation below matches the derivation exactly.
FLASH_ROLLING_DAYS = 3
# An advisory "approaching threshold" email goes out when any LGA reaches
# this fraction of its trigger threshold (the 2025 riverine warning levels
# sat at ~85-90% of their action thresholds)
FLASH_WARNING_FRACTION = 0.8
FLASH_LGAS = {
    "NG008023": {"name": "Mobbar", "threshold": 14720},
    "NG008021": {"name": "Maiduguri", "threshold": 23740},
    "NG008013": {"name": "Jere", "threshold": 103612},
    "NG036006": {"name": "Geidam", "threshold": 5501},
}

# Listmonk lists for the flash-flood stream (separate audience from the
# riverine lists above). Created by setup_nga_listmonk_lists.py --flash.
LISTMONK_FLASH_LISTS = {
    "info": {
        "name": "[AA framework] Nigeria flash flooding (informational)",
        "tag": "nga-flash:info",
    },
    "trigger": {
        "name": "[AA framework] Nigeria flash flooding (trigger)",
        "tag": "nga-flash:trigger",
    },
    "test": {
        "name": "[TEST] Nigeria flash flooding",
        "tag": "nga-flash:test",
        "extra_tags": ["TEST"],
    },
}


# ---------------------------------------------------------------------------
# Run-mode switches (env-driven; the GHA workflows set them).
# ---------------------------------------------------------------------------
# STAGE selects live-vs-test emailing ("prod" = real recipients). It is also
# the default data plane, but see DATA_STAGE below.
STAGE = os.getenv("STAGE", "dev")
# DATA_STAGE selects the ocha-stratus data plane (DB + blob) on its own;
# defaults to STAGE. Since 2026-09-25 the Databricks bundle runs with
# STAGE=prod (live recipients) and DATA_STAGE=dev: the dev server is reachable
# from Databricks over its private endpoint (dsci secret DSCI_AZ_DB_DEV_HOST is
# the private IP), while prod has no `projects` schema yet.
DATA_STAGE = os.getenv("DATA_STAGE", "").strip().lower() or STAGE
# "listmonk" (default) or "ses" — direct SMTP through the humdata SES account
# with explicit recipients (see src/ses_mail.py). TEMPORARY "ses" in the
# workflows while Listmonk (which runs on the dev DB) is down.
EMAIL_BACKEND = os.getenv("EMAIL_BACKEND", "listmonk").strip().lower() or "listmonk"
# TEMPORARY: send the informational email every day, not only on
# triggers / warnings / Mondays — a daily heartbeat while the prod cutover
# beds in. Unset it in the workflow to restore the normal cadence.
ALWAYS_EMAIL = os.getenv("ALWAYS_EMAIL", "").strip().lower() in ("1", "true", "yes")
# Route sends to the test audience even when STAGE=prod (workflow_dispatch
# input) — lets a prod-data run be checked by one person first.
TEST_EMAIL = os.getenv("TEST_EMAIL", "").strip().lower() in ("1", "true", "yes")
SES_RECIPIENTS_LIVE = [
    "tristan.downing@un.org",
    "zachary.arno@un.org",
    "leonardo.milano@un.org",
    "hannah.ker@un.org",
]
SES_RECIPIENTS_TEST = ["tristan.downing@un.org"]
