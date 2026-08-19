"""
Synthetic data generator for the "PySpark Foundations in Databricks" tutorial.

WHY THIS RUNS *LOCALLY* (and not in the Databricks workspace)
-------------------------------------------------------------
Some workspaces are locked down — no outbound internet and no `pip install` — so
Faker isn't available in them. To keep this tutorial runnable anywhere, we generate
the data ONCE, here, on a machine with internet access, and commit the resulting
CSVs to the repo (../../data/). In the workspace you simply land those CSVs into a
Unity Catalog Volume -- no external packages are ever needed there.

The scenario: a global **financial-services consulting firm**. A finance/operations
team wants to track consultant **utilization**, project **financials**, and pipeline
**demand vs. capacity** for labor planning.

Run:  python src/data_generation/generate_data_local.py
Deps: faker, numpy, pandas   (installed in the local .venv only)
"""

from __future__ import annotations

import os
from datetime import date, timedelta

import numpy as np
import pandas as pd
from faker import Faker

# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
SEED = 42
N_CONSULTANTS = 140
N_PROJECTS = 60
N_OPPORTUNITIES = 50
N_WEEKS = 26                       # ~6 months of weekly timesheets
FIRST_MONDAY = date(2025, 1, 6)    # first Monday of the timesheet window

# Output layout (relative to repo root)
HERE = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
DATA_DIR = os.path.join(REPO_ROOT, "data")
DIM_DIR = os.path.join(DATA_DIR, "dimensions")
LANDING_DIR = os.path.join(DATA_DIR, "landing", "time_entries")

fake = Faker("en_US")
Faker.seed(SEED)
rng = np.random.default_rng(SEED)

# --------------------------------------------------------------------------- #
# Reference data (curated so the dataset reads as a real FSI consulting firm)
# --------------------------------------------------------------------------- #
PRACTICES = [
    "Risk & Regulatory",
    "Data & AI",
    "Cloud Engineering",
    "Cybersecurity",
    "Finance Transformation",
]

REGIONS = ["Northeast", "Southeast", "Midwest", "West", "Federal"]

# level -> (cost_rate, bill_rate, target_utilization, pyramid_weight)
LEVELS = {
    "Analyst":            (55, 175, 0.78, 0.24),
    "Consultant":         (75, 215, 0.80, 0.22),
    "Senior Consultant":  (95, 265, 0.80, 0.18),
    "Manager":            (120, 325, 0.72, 0.14),
    "Senior Manager":     (150, 395, 0.65, 0.10),
    "Principal":          (185, 475, 0.55, 0.08),
    "Partner":            (240, 625, 0.35, 0.04),
}

CLIENTS = [
    ("Atlas National Bank", "Banking"),
    ("Cornerstone Financial Group", "Banking"),
    ("Meridian Trust Bank", "Banking"),
    ("Beacon Community Bank", "Banking"),
    ("Harbor Point Bancorp", "Banking"),
    ("Pinnacle Credit Union", "Banking"),
    ("Halcyon Capital Partners", "Capital Markets"),
    ("Sterling & Reed Securities", "Capital Markets"),
    ("Ironwood Investment Bank", "Capital Markets"),
    ("Evergreen Asset Management", "Asset Management"),
    ("Bluepoint Capital Advisors", "Asset Management"),
    ("Redwood Wealth Partners", "Asset Management"),
    ("Guardian Mutual Insurance", "Insurance"),
    ("Sentinel Life & Casualty", "Insurance"),
    ("Keystone Insurance Group", "Insurance"),
    ("Cardinal Underwriters", "Insurance"),
    ("PayBridge Technologies", "Fintech"),
    ("Ledgerline Fintech", "Fintech"),
    ("NovaPay Systems", "Fintech"),
    ("Vantage Mortgage Corp", "Banking"),
    ("State Treasury Office", "Public Sector"),
    ("Federal Financial Oversight Agency", "Public Sector"),
    ("Municipal Pension Board", "Public Sector"),
    ("Department of Financial Services", "Public Sector"),
    ("Summit Federal Savings", "Banking"),
]

PROJECT_THEMES = [
    "Regulatory Reporting Modernization",
    "Cloud Migration Program",
    "Risk Data Aggregation (BCBS 239)",
    "Fraud Analytics Platform",
    "Finance Data Lakehouse",
    "CCAR Stress Testing Automation",
    "AML Transaction Monitoring",
    "Customer 360 Platform",
    "Actuarial Modeling Uplift",
    "Zero Trust Security Program",
    "Data Governance & Lineage",
    "Real-Time Payments Platform",
    "Regulatory Capital Reporting",
    "ESG Reporting Data Mart",
]

# Which practice most naturally owns each theme (keeps projects internally consistent)
THEME_PRACTICE = {
    "Regulatory Reporting Modernization": "Risk & Regulatory",
    "Cloud Migration Program": "Cloud Engineering",
    "Risk Data Aggregation (BCBS 239)": "Risk & Regulatory",
    "Fraud Analytics Platform": "Data & AI",
    "Finance Data Lakehouse": "Data & AI",
    "CCAR Stress Testing Automation": "Risk & Regulatory",
    "AML Transaction Monitoring": "Data & AI",
    "Customer 360 Platform": "Data & AI",
    "Actuarial Modeling Uplift": "Finance Transformation",
    "Zero Trust Security Program": "Cybersecurity",
    "Data Governance & Lineage": "Data & AI",
    "Real-Time Payments Platform": "Cloud Engineering",
    "Regulatory Capital Reporting": "Finance Transformation",
    "ESG Reporting Data Mart": "Finance Transformation",
}


def jitter(value: float, pct: float = 0.08) -> float:
    """Multiply a value by a small random factor, e.g. +/- 8%."""
    return float(value) * (1.0 + rng.uniform(-pct, pct))


# --------------------------------------------------------------------------- #
# 1) Consultants dimension
# --------------------------------------------------------------------------- #
def build_consultants() -> pd.DataFrame:
    level_names = list(LEVELS.keys())
    level_weights = np.array([LEVELS[l][3] for l in level_names])
    level_weights = level_weights / level_weights.sum()

    rows = []
    for i in range(1, N_CONSULTANTS + 1):
        level = rng.choice(level_names, p=level_weights)
        cost, bill, target, _ = LEVELS[level]
        practice = rng.choice(PRACTICES)
        region = rng.choice(REGIONS)
        name = fake.name()
        hire = fake.date_between(start_date=date(2015, 1, 1), end_date=date(2024, 12, 1))
        rows.append(
            {
                "consultant_id": f"C{i:04d}",
                "full_name": name,
                "email": f"{name.lower().replace(' ', '.').replace(chr(39), '')}@consultco.com",
                "level": level,
                "practice": practice,
                "region": region,
                "home_office": fake.city(),
                "hire_date": hire.isoformat(),
                "weekly_capacity_hours": 40,
                "cost_rate_usd_hr": round(jitter(cost), 2),
                "bill_rate_usd_hr": round(jitter(bill), 2),
                "target_utilization_pct": round(target * 100, 1),
                "employment_status": "Active",
            }
        )
    return pd.DataFrame(rows)


# --------------------------------------------------------------------------- #
# 2) Clients dimension
# --------------------------------------------------------------------------- #
def build_clients() -> pd.DataFrame:
    rows = []
    for i, (name, industry) in enumerate(CLIENTS, start=1):
        segment = "Public Sector" if industry == "Public Sector" else rng.choice(
            ["Enterprise", "Mid-Market"], p=[0.6, 0.4]
        )
        rows.append(
            {
                "client_id": f"CL{i:03d}",
                "client_name": name,
                "industry": industry,
                "segment": segment,
                "region": rng.choice(REGIONS),
            }
        )
    return pd.DataFrame(rows)


# --------------------------------------------------------------------------- #
# 3) Projects dimension
# --------------------------------------------------------------------------- #
def build_projects(clients: pd.DataFrame, consultants: pd.DataFrame) -> pd.DataFrame:
    partners = consultants[consultants["level"].isin(["Principal", "Partner"])]
    rows = []
    for i in range(1, N_PROJECTS + 1):
        client = clients.iloc[rng.integers(0, len(clients))]
        theme = rng.choice(PROJECT_THEMES)
        practice = THEME_PRACTICE[theme]
        start = fake.date_between(start_date=date(2024, 9, 1), end_date=date(2025, 5, 1))
        duration_weeks = int(rng.integers(12, 40))
        planned_end = start + timedelta(weeks=duration_weeks)
        budget_hours = int(rng.integers(600, 8000))
        blended_rate = rng.uniform(240, 340)
        partner = partners.iloc[rng.integers(0, len(partners))]

        # Status inferred from the timesheet window (2025-01-06 .. ~2025-07)
        if planned_end < date(2025, 1, 6):
            status = "Completed"
        elif start > date(2025, 6, 1):
            status = "Not Started"
        else:
            status = rng.choice(["Active", "Active", "Active", "On Hold"])

        rows.append(
            {
                "project_id": f"PRJ{i:04d}",
                "project_name": f"{client['client_name'].split()[0]} {theme}",
                "client_id": client["client_id"],
                "practice": practice,
                "project_type": rng.choice(
                    ["Time & Materials", "Fixed Fee", "Retainer"], p=[0.6, 0.3, 0.1]
                ),
                "engagement_partner_id": partner["consultant_id"],
                "start_date": start.isoformat(),
                "planned_end_date": planned_end.isoformat(),
                "status": status,
                "budget_hours": budget_hours,
                "budget_amount_usd": round(budget_hours * blended_rate, 2),
                "billing_currency": "USD",
            }
        )
    return pd.DataFrame(rows)


# --------------------------------------------------------------------------- #
# 4) Opportunities (demand pipeline)
# --------------------------------------------------------------------------- #
def build_opportunities(clients: pd.DataFrame, consultants: pd.DataFrame) -> pd.DataFrame:
    owners = consultants[consultants["level"].isin(["Senior Manager", "Principal", "Partner"])]
    stages = ["Lead", "Qualify", "Propose", "Negotiate", "Closed Won", "Closed Lost"]
    stage_prob = {"Lead": 15, "Qualify": 30, "Propose": 50, "Negotiate": 75,
                  "Closed Won": 100, "Closed Lost": 0}
    stage_weights = [0.18, 0.22, 0.22, 0.16, 0.12, 0.10]

    rows = []
    for i in range(1, N_OPPORTUNITIES + 1):
        client = clients.iloc[rng.integers(0, len(clients))]
        practice = rng.choice(PRACTICES)
        stage = rng.choice(stages, p=stage_weights)
        forecast_hours = int(rng.integers(400, 6000))
        blended_rate = rng.uniform(250, 350)
        owner = owners.iloc[rng.integers(0, len(owners))]
        created = fake.date_between(start_date=date(2024, 10, 1), end_date=date(2025, 5, 1))
        expected_start = created + timedelta(days=int(rng.integers(30, 150)))
        rows.append(
            {
                "opportunity_id": f"OPP{i:04d}",
                "client_id": client["client_id"],
                "practice": practice,
                "stage": stage,
                "probability_pct": stage_prob[stage],
                "owner_id": owner["consultant_id"],
                "created_date": created.isoformat(),
                "expected_start_date": expected_start.isoformat(),
                "forecast_hours": forecast_hours,
                "expected_revenue_usd": round(forecast_hours * blended_rate, 2),
            }
        )
    return pd.DataFrame(rows)


# --------------------------------------------------------------------------- #
# 5) Time entries (fact) -- the STREAMING source, landed as one CSV per week
# --------------------------------------------------------------------------- #
def build_time_entries(consultants: pd.DataFrame, projects: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """Return {week_start_iso: dataframe} so we can write one CSV file per week."""
    active_projects = projects[projects["status"].isin(["Active", "On Hold"])]

    # Assign each consultant 1-2 "home" projects that match their practice when possible.
    consultant_projects: dict[str, list[str]] = {}
    for _, c in consultants.iterrows():
        same_practice = active_projects[active_projects["practice"] == c["practice"]]
        pool = same_practice if len(same_practice) >= 2 else active_projects
        n_proj = int(rng.integers(1, 3))
        picks = pool.sample(n=min(n_proj, len(pool)), random_state=int(rng.integers(0, 1_000_000)))
        consultant_projects[c["consultant_id"]] = picks["project_id"].tolist()

    weeks = [FIRST_MONDAY + timedelta(weeks=w) for w in range(N_WEEKS)]
    entry_counter = 0
    per_week: dict[str, pd.DataFrame] = {}

    for week in weeks:
        rows = []
        for _, c in consultants.iterrows():
            capacity = int(c["weekly_capacity_hours"])
            target = c["target_utilization_pct"] / 100.0

            # Draw this week's billable ratio around the person's target, with noise,
            # plus occasional low weeks (bench / ramp-down).
            billable_ratio = float(np.clip(rng.normal(target, 0.14), 0.0, 1.05))
            if rng.random() < 0.06:                       # ~6% of weeks are bench-heavy
                billable_ratio *= rng.uniform(0.1, 0.5)

            billable_hours = round(min(capacity * billable_ratio, capacity), 1)
            remaining = round(capacity - billable_hours, 1)

            # Split billable hours across the consultant's projects
            projs = consultant_projects[c["consultant_id"]]
            if billable_hours > 0 and projs:
                splits = rng.dirichlet(np.ones(len(projs)))
                for proj_id, frac in zip(projs, splits):
                    hrs = round(billable_hours * frac, 1)
                    if hrs <= 0:
                        continue
                    entry_counter += 1
                    rows.append(_entry(entry_counter, c, proj_id, "BILLABLE", week, hrs, True))

            # Non-billable time: PTO / TRAINING / BENCH / INTERNAL
            if remaining > 0:
                code = rng.choice(
                    ["BENCH", "TRAINING", "PTO", "INTERNAL"], p=[0.4, 0.2, 0.2, 0.2]
                )
                entry_counter += 1
                rows.append(_entry(entry_counter, c, None, code, week, remaining, False))

        per_week[week.isoformat()] = pd.DataFrame(rows)

    return per_week


def build_dirty_week() -> pd.DataFrame:
    """A deliberately BAD weekly file, used to demonstrate SDP expectations firing.

    Each bad row violates exactly ONE rule so the pipeline's Data Quality tab is easy
    to read. Rules live in src/pipelines/finance_utilization/02_silver.py:
      * valid_hours          (expect_or_drop)  hours > 0 AND hours <= 40
      * has_consultant       (expect_or_drop)  consultant_id IS NOT NULL
      * valid_week           (expect_or_drop)  week_start_date IS NOT NULL
      * billable_has_project (expect, WARN)    BILLABLE rows must have a project_id
    """
    wk = "2025-07-07"          # a NEW week (28th) -> Auto Loader ingests just this file
    ts = "2025-07-14 10:00:00"
    rows = [
        # --- clean rows so the file also has passing data ---
        ("C0001", "PRJ0015", "BILLABLE", wk, 32.0, True, True),
        ("C0002", "PRJ0056", "BILLABLE", wk, 30.0, True, True),
        ("C0003", "",        "BENCH",    wk, 8.0,  False, True),
        ("C0004", "PRJ0002", "BILLABLE", wk, 28.5, True, True),
        ("C0005", "",        "PTO",      wk, 40.0, False, True),
        # --- valid_hours violations (hours > 40 or <= 0) -> DROPPED ---
        ("C0010", "PRJ0002", "BILLABLE", wk, 45.0, True, True),
        ("C0011", "PRJ0002", "BILLABLE", wk, 60.0, True, True),
        ("C0012", "PRJ0002", "BILLABLE", wk, 99.0, True, True),
        ("C0013", "PRJ0002", "BILLABLE", wk, -5.0, True, True),
        ("C0014", "PRJ0002", "BILLABLE", wk, 0.0,  True, True),
        # --- has_consultant violations (missing consultant_id) -> DROPPED ---
        ("",      "PRJ0002", "BILLABLE", wk, 20.0, True, True),
        ("",      "",        "BENCH",    wk, 10.0, False, True),
        # --- valid_week violations (missing week_start_date) -> DROPPED ---
        ("C0020", "PRJ0002", "BILLABLE", "", 25.0, True, True),
        ("C0021", "PRJ0002", "BILLABLE", "", 22.0, True, True),
        # --- billable_has_project violations (BILLABLE, no project) -> KEPT, WARNED ---
        ("C0030", "",        "BILLABLE", wk, 30.0, True, True),
        ("C0031", "",        "BILLABLE", wk, 27.0, True, True),
        ("C0032", "",        "BILLABLE", wk, 18.0, True, True),
    ]
    return pd.DataFrame(
        [
            {
                "entry_id": f"TEBAD{i:05d}",
                "consultant_id": c, "project_id": p, "charge_code": code,
                "week_start_date": w, "hours": h,
                "billable_flag": b, "approved_flag": a, "submitted_ts": ts,
            }
            for i, (c, p, code, w, h, b, a) in enumerate(rows, start=1)
        ]
    )


def _entry(counter, consultant, project_id, code, week, hours, billable) -> dict:
    # submitted timestamp: a few days after the week, some late submissions
    submit_offset = int(rng.integers(1, 12))
    submitted = pd.Timestamp(week) + pd.Timedelta(days=submit_offset, hours=int(rng.integers(0, 24)))
    return {
        "entry_id": f"TE{counter:08d}",
        "consultant_id": consultant["consultant_id"],
        "project_id": project_id if project_id else "",
        "charge_code": code,
        "week_start_date": week.isoformat(),
        "hours": hours,
        "billable_flag": billable,
        "approved_flag": bool(rng.random() > 0.05),   # ~5% pending approval
        "submitted_ts": submitted.isoformat(sep=" "),
    }


# --------------------------------------------------------------------------- #
# Write everything out
# --------------------------------------------------------------------------- #
def main() -> None:
    os.makedirs(DIM_DIR, exist_ok=True)
    os.makedirs(LANDING_DIR, exist_ok=True)

    print("Generating dimensions ...")
    consultants = build_consultants()
    clients = build_clients()
    projects = build_projects(clients, consultants)
    opportunities = build_opportunities(clients, consultants)

    consultants.to_csv(os.path.join(DIM_DIR, "consultants.csv"), index=False)
    clients.to_csv(os.path.join(DIM_DIR, "clients.csv"), index=False)
    projects.to_csv(os.path.join(DIM_DIR, "projects.csv"), index=False)
    opportunities.to_csv(os.path.join(DIM_DIR, "opportunities.csv"), index=False)

    print("Generating weekly time entries ...")
    per_week = build_time_entries(consultants, projects)
    total_rows = 0
    for week_iso, df in per_week.items():
        path = os.path.join(LANDING_DIR, f"time_entries_{week_iso}.csv")
        df.to_csv(path, index=False)
        total_rows += len(df)

    # A deliberately bad file to make SDP expectations fire (great for the demo).
    dirty = build_dirty_week()
    dirty.to_csv(os.path.join(LANDING_DIR, "time_entries_2025-07-07_dirty.csv"), index=False)
    total_rows += len(dirty)
    print(f"  (+ {len(dirty)} intentionally-bad rows in time_entries_2025-07-07_dirty.csv)")

    print("\nDone. Row counts:")
    print(f"  consultants      : {len(consultants):>6}")
    print(f"  clients          : {len(clients):>6}")
    print(f"  projects         : {len(projects):>6}")
    print(f"  opportunities    : {len(opportunities):>6}")
    print(f"  time_entries     : {total_rows:>6}  across {len(per_week)} weekly files")
    print(f"\nDimensions -> {DIM_DIR}")
    print(f"Landing    -> {LANDING_DIR}")


if __name__ == "__main__":
    main()
