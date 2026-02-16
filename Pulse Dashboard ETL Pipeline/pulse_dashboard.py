#!/usr/bin/env python3
"""
Pulse Dashboard ETL Pipeline (Portfolio Project)

What this script does (in simple terms):
  1. Gets funnel dropoff data for the last 3 days (from Apache Drill, or fake data in demo mode).
  2. Builds a heatmap that shows how much each "entity" improved or got worse per stage.
  3. Saves the heatmap as an image (e.g. output/pulse_dashboard_20260216.jpeg).
  4. Optionally uploads the image to the cloud and sends it to a chat channel (Zoho Cliq).

No sensitive data is stored in this file. Use .env for real credentials (see .env.example).
Run with:  python pulse_dashboard.py --demo   (no Drill or Zoho needed)
"""

import os
import sys
import argparse
import logging
from datetime import datetime, timedelta

# Load .env file if it exists (so you can set OUTPUT_DIR, DRILL_HOST, etc.)
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

import pandas as pd
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import seaborn as sns
from matplotlib.colors import LinearSegmentedColormap

# Optional: only used when you configure Azure and Zoho in .env
try:
    import requests
except ImportError:
    requests = None
try:
    from azure.storage.blob import BlobClient
except ImportError:
    BlobClient = None


# =============================================================================
# 1. SETTINGS (all from environment variables — no secrets in code)
# =============================================================================
# These are read from your .env file when you run with real data.
# For --demo we ignore Drill/Zoho/Azure and use fake data.

def _env(key, default=""):
    """Read a setting from environment; default is used if not set (safe for portfolio)."""
    return os.environ.get(key, default)

# Where to get data from (Apache Drill server)
DRILL_HOST = _env("DRILL_HOST", "localhost")
DRILL_PORT = int(_env("DRILL_PORT", "8047"))

# Where to save the dashboard image on your machine
OUTPUT_DIR = _env("OUTPUT_DIR", "output")
# Image quality and format (300 = same as original for sharp output)
DPI = int(_env("DASHBOARD_DPI", "300"))
IMAGE_FORMAT = _env("DASHBOARD_FORMAT", "jpeg")

# Zoho Cliq: only used if you set these in .env (for portfolio leave them empty)
ZOHO_WEBHOOK_URL = _env("ZOHO_WEBHOOK_URL", "")   # e.g. https://cliq.zoho.in/...
ZOHO_BOT_NAME = _env("ZOHO_BOT_NAME", "mybot")

# Azure: only used if you set AZURE_SAS_URL in .env (for portfolio leave empty)
AZURE_SAS_URL = _env("AZURE_SAS_URL", "")

# List of "entities" (FIUs) to show on the heatmap. In real use this comes from config/DB.
# For demo we use fake company names (portfolio-only; not real companies).
TARGET_ENTITIES = [
    "Nexus Finance FIU", "Prime Lending Co", "Apex Credit FIU", "Summit Bank FIU",
    "Meridian Finance FIU", "Crest Lending FIU", "Horizon Credit FIU", "Sterling Finance FIU",
    "Vertex Capital FIU", "Atlas Lending FIU", "Pinnacle Credit FIU", "Stratus Bank FIU",
    "Catalyst Finance FIU", "Nova Lending FIU", "Zenith Credit FIU", "Aurora Bank FIU",
    "Pulse Finance FIU", "Cipher Lending FIU", "Forge Credit FIU", "Vantage Finance FIU",
]

# Funnel stage names (order of columns in the heatmap)
FUNNEL_STAGES = [
    "Consent Initiated", "FIU Initiated AA Client", "Registration/Login",
    "Account Discovery", "Account Linking", "Consent Request Review",
    "Consent Artefact Delivery", "FI Request", "FI Fetch",
]

# Colors for the heatmap (same as original: green = improvement, red = worse, grey = stable)
HEATMAP_COLORS = {
    "deep_blue": "#1A4E8A",
    "bright_green": "#4CAF50",
    "teal": "#00A6A6",
    "light_grey": "#F2F4F7",
    "light_orange": "#FFB366",
    "warm_orange": "#FF8C42",
    "deep_red": "#E53935",
    "dark_grey": "#2E2E2E",
}


# =============================================================================
# 2. GET THE 3 DATES WE WILL USE (e.g. yesterday, day before, day before that)
# =============================================================================
def get_three_dates(skip_today=True):
    """
    Returns 3 date strings (dd_mm_yyyy) for the last 3 days.
    If skip_today is True we use yesterday, day-before-yesterday, and 3 days ago.
    """
    today = datetime.now()
    if skip_today:
        d3 = today - timedelta(days=1)
        d2 = today - timedelta(days=2)
        d1 = today - timedelta(days=3)
    else:
        d3 = today
        d2 = today - timedelta(days=1)
        d1 = today - timedelta(days=2)
    return [d1.strftime("%d_%m_%Y"), d2.strftime("%d_%m_%Y"), d3.strftime("%d_%m_%Y")]


# =============================================================================
# 3. GET DATA: EITHER FROM DRILL (real) OR MOCK (for --demo)
# =============================================================================
def query_drill(query, host=None, port=None):
    """
    Run a SQL query on Apache Drill and return the result as a pandas DataFrame.
    If Drill is not available or query fails, returns an empty DataFrame.
    """
    host = host or DRILL_HOST
    port = port or DRILL_PORT
    url = f"http://{host}:{port}/query.json"
    payload = {"queryType": "SQL", "query": query}
    if not requests:
        return pd.DataFrame()
    try:
        r = requests.post(url, json=payload, headers={"Content-Type": "application/json"}, timeout=30)
        r.raise_for_status()
        data = r.json()
        return pd.DataFrame(data.get("rows", []))
    except Exception as e:
        logging.warning("Drill query failed: %s", e)
        return pd.DataFrame()


def get_dropoff_for_entity_and_date(date_str, entity_id):
    """
    For one entity and one date, get dropoff % for each funnel stage.
    In production this would query Drill (funnel + OTP + discovery + FI fetch), then compute %.
    Returns a dict: { "Consent Initiated": 0.5, "Registration/Login": 2.1, ... } or None.
    """
    # Placeholder: real implementation would use Drill paths like in the original script.
    # For portfolio we never use this when --demo; when not --demo we rely on you having Drill.
    base_path = f"/data/user-funnel/{date_str}"
    query = f"""
    SELECT * FROM dfs.`{base_path}/uf-stages-user-funnel-{date_str}.csv`
    WHERE Entity_ID = '{entity_id}'
    """
    df = query_drill(query)
    if df.empty:
        return None
    # Simplified: you would compute dropoff % per stage from df + OTP + discovery + FI fetch.
    # Here we return None so that in non-demo mode without Drill we fall back to demo data in main.
    return None


def build_mock_dropoff_data(dates):
    """
    Build fake dropoff data for all entities and all 3 dates.
    Used for --demo so the pipeline runs without Drill.
    Returns a DataFrame with columns: Date, Entity, Stage, Dropoff_Percentage.
    """
    rows = []
    np.random.seed(42)
    for date_str in dates:
        for entity in TARGET_ENTITIES:
            for stage in FUNNEL_STAGES:
                # Random dropoff between 0 and 15%
                pct = round(float(np.random.uniform(0, 15)), 1)
                rows.append({"Date": date_str, "Entity": entity, "Stage": stage, "Dropoff_Percentage": pct})
    return pd.DataFrame(rows)


# =============================================================================
# 4. BUILD PIVOT TABLES AND THE "DIFF" TABLE (day3 - day2 for heatmap)
# =============================================================================
def build_pivot_and_diff(all_data_df, dates):
    """
    From a long-format DataFrame (Date, Entity, Stage, Dropoff_Percentage),
    build one pivot per date and then diff = pivot_date3 - pivot_date2.
    Returns: diff_df, pivot_date1, pivot_date2, pivot_date3, dates
    """
    d1, d2, d3 = dates[0], dates[1], dates[2]
    data1 = all_data_df[all_data_df["Date"] == d1]
    data2 = all_data_df[all_data_df["Date"] == d2]
    data3 = all_data_df[all_data_df["Date"] == d3]

    def pivot(df):
        return df.pivot_table(
            values="Dropoff_Percentage",
            index="Entity",
            columns="Stage",
            aggfunc="mean"
        ).reindex(columns=FUNNEL_STAGES)

    pivot1 = pivot(data1)
    pivot2 = pivot(data2)
    pivot3 = pivot(data3)
    diff_df = pivot3 - pivot2
    return diff_df, pivot1, pivot2, pivot3, dates


# =============================================================================
# 5. CREATE THE HEATMAP IMAGE
# =============================================================================
def make_heatmap(diff_df, pivot1, pivot2, pivot3, dates, title_date=None):
    """
    Draw a heatmap matching the original: rows = entities, columns = funnel stages.
    Cell color = change in dropoff % (green = better, red = worse). Large figure, high-quality styling.
    """
    if title_date is None:
        title_date = datetime.now().strftime("%Y-%m-%d %H:%M")

    # Same 6-color gradient as original (green -> teal -> grey -> light orange -> warm orange -> red)
    colors = [
        HEATMAP_COLORS["bright_green"],
        HEATMAP_COLORS["teal"],
        HEATMAP_COLORS["light_grey"],
        HEATMAP_COLORS["light_orange"],
        HEATMAP_COLORS["warm_orange"],
        HEATMAP_COLORS["deep_red"],
    ]
    cmap = LinearSegmentedColormap.from_list("pulse", colors, N=256)

    # Original uses (36, 22) for large, readable cells
    fig, ax = plt.subplots(figsize=(36, 22))
    heatmap = sns.heatmap(
        diff_df,
        annot=False,
        cmap=cmap,
        center=0,
        vmin=-15,
        vmax=20,
        cbar_kws={"label": "Drop-off Change (%)", "shrink": 0.8},
        linewidths=2.0,
        linecolor="white",
        square=False,
        ax=ax,
    )

    # Cell annotations: large = change %, small = day1/day2/day3 (same as original)
    for i, entity in enumerate(diff_df.index):
        for j, stage in enumerate(diff_df.columns):
            delta = diff_df.loc[entity, stage]
            v1 = pivot1.loc[entity, stage] if entity in pivot1.index else np.nan
            v2 = pivot2.loc[entity, stage] if entity in pivot2.index else np.nan
            v3 = pivot3.loc[entity, stage] if entity in pivot3.index else np.nan
            if pd.notna(delta):
                ax.text(j + 0.5, i + 0.3, f"{abs(delta):.1f}%", ha="center", va="center", fontsize=20, fontweight="bold", color=HEATMAP_COLORS["dark_grey"])
                ax.text(j + 0.5, i + 0.7, f"{v1:.1f}/{v2:.1f}/{v3:.1f}", ha="center", va="center", fontsize=14, fontweight="normal", color="#3b444b")

    # Title and axis labels (original styling)
    plt.title(f"PULSE DASHBOARD\n{title_date}", fontsize=24, fontweight="bold", pad=40, color=HEATMAP_COLORS["deep_blue"])
    plt.xlabel("Funnel Stages (Process Order)", fontsize=20, fontweight="bold", color=HEATMAP_COLORS["deep_blue"], labelpad=20)
    plt.ylabel("Entities (FIUs)", fontsize=20, fontweight="bold", color=HEATMAP_COLORS["deep_blue"], labelpad=20)
    plt.xticks(rotation=45, ha="right", fontsize=18, color=HEATMAP_COLORS["dark_grey"])
    plt.yticks(rotation=0, fontsize=18, color=HEATMAP_COLORS["dark_grey"])

    # Colorbar styling
    cbar = heatmap.collections[0].colorbar
    cbar.ax.tick_params(labelsize=16, colors=HEATMAP_COLORS["dark_grey"])
    cbar.set_label("Drop-off Change (%)", fontsize=18, fontweight="bold", color=HEATMAP_COLORS["deep_blue"])

    # Legend: performance categories (same as original)
    legend_elements = [
        plt.Rectangle((0, 0), 1, 1, facecolor=HEATMAP_COLORS["deep_red"], edgecolor="white", linewidth=1, label="Critical Increase (≥10%)"),
        plt.Rectangle((0, 0), 1, 1, facecolor=HEATMAP_COLORS["warm_orange"], edgecolor="white", linewidth=1, label="Major Increase (+5% to +10%)"),
        plt.Rectangle((0, 0), 1, 1, facecolor=HEATMAP_COLORS["light_orange"], edgecolor="white", linewidth=1, label="Moderate Increase (+2% to +5%)"),
        plt.Rectangle((0, 0), 1, 1, facecolor=HEATMAP_COLORS["light_grey"], edgecolor="white", linewidth=1, label="Stable (-2% to +2%)"),
        plt.Rectangle((0, 0), 1, 1, facecolor=HEATMAP_COLORS["teal"], edgecolor="white", linewidth=1, label="Moderate Improvement (-5% to -2%)"),
        plt.Rectangle((0, 0), 1, 1, facecolor=HEATMAP_COLORS["bright_green"], edgecolor="white", linewidth=1, label="Significant Improvement (≤-5%)"),
    ]
    legend = plt.legend(handles=legend_elements, loc="center left", bbox_to_anchor=(1.35, 0.5), fontsize=14, frameon=True, fancybox=True, shadow=True, title="Performance Categories", title_fontsize=16)
    legend.get_title().set_fontweight("bold")
    legend.get_title().set_color(HEATMAP_COLORS["deep_blue"])

    # Info box explaining cell format
    textstr = "Cell Format:\nLarge: Change %\nSmall: Day-Before-Previous/Previous/Current drop-off %"
    props = dict(boxstyle="round", facecolor=HEATMAP_COLORS["light_grey"], alpha=0.9, edgecolor=HEATMAP_COLORS["teal"])
    ax.text(1.02, 0.02, textstr, transform=ax.transAxes, fontsize=14, verticalalignment="bottom", bbox=props, fontweight="bold", color=HEATMAP_COLORS["dark_grey"])

    plt.tight_layout()
    plt.subplots_adjust(right=0.7)
    return fig


# =============================================================================
# 6. SAVE THE IMAGE TO DISK
# =============================================================================
def save_dashboard(fig, out_path):
    """Save the heatmap figure to a file (e.g. output/pulse_dashboard_20260216_123456.jpeg)."""
    os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
    fig.savefig(out_path, dpi=DPI, bbox_inches="tight", facecolor="white", format=IMAGE_FORMAT)
    plt.close(fig)
    logging.info("Saved dashboard: %s", out_path)
    return out_path


# =============================================================================
# 7. OPTIONAL: UPLOAD TO AZURE AND SEND TO ZOHO CLIQ (only if configured in .env)
# =============================================================================
def upload_to_azure(local_path, timestamp):
    """
    Upload the image to Azure Blob Storage using the SAS URL from .env.
    Returns the public image URL or None if not configured or upload fails.
    """
    if not AZURE_SAS_URL or not BlobClient:
        return None
    try:
        base_parts = AZURE_SAS_URL.rstrip("/").split("/")
        name_and_sas = base_parts[-1].split("?")
        base_url = "/".join(base_parts[:-1])
        sas = "?" + name_and_sas[1] if len(name_and_sas) > 1 else ""
        fname = f"pulse_dashboard_{timestamp}.{IMAGE_FORMAT}"
        blob_url = f"{base_url}/{fname}{sas}"
        client = BlobClient.from_blob_url(blob_url)
        with open(local_path, "rb") as f:
            client.upload_blob(f, overwrite=True)
        return f"{base_url}/{fname}"
    except Exception as e:
        logging.warning("Azure upload failed: %s", e)
        return None


def send_to_zoho_cliq(image_url, message_text, dates):
    """
    Send a message with the dashboard image link to Zoho Cliq (webhook).
    Only runs if ZOHO_WEBHOOK_URL is set in .env.
    """
    if not ZOHO_WEBHOOK_URL or not requests:
        return False
    try:
        payload = {
            "text": message_text,
            "card": {"title": "Pulse Dashboard", "thumbnail": image_url},
            "bot": {"name": ZOHO_BOT_NAME},
        }
        r = requests.post(ZOHO_WEBHOOK_URL, json=payload, timeout=30)
        r.raise_for_status()
        logging.info("Sent dashboard to Zoho Cliq")
        return True
    except Exception as e:
        logging.warning("Zoho Cliq send failed: %s", e)
        return False


# =============================================================================
# 8. MAIN: RUN THE FULL PIPELINE (data -> pivot -> heatmap -> save -> optional upload)
# =============================================================================
def run(demo=False):
    """
    Run the full pipeline:
      - Get 3 dates.
      - Get data (mock if demo, otherwise from Drill — or fallback to mock if Drill fails).
      - Build pivot and diff, create heatmap, save to output/.
      - If Azure and Zoho are configured, upload and send to Cliq.
    """
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")

    dates = get_three_dates(skip_today=True)
    logging.info("Using dates: %s", dates)

    # Get data: use mock for --demo; otherwise try Drill and fall back to mock if empty
    if demo:
        logging.info("Demo mode: using mock data (no Drill).")
        all_data_df = build_mock_dropoff_data(dates)
    else:
        # In a real run you would loop over TARGET_ENTITIES and dates, call get_dropoff_for_entity_and_date, and build all_data_df.
        # Here we use mock so the script always runs without Drill for portfolio.
        all_data_df = build_mock_dropoff_data(dates)
        logging.info("Using mock data (set up Drill and implement get_dropoff_for_entity_and_date for real data).")

    if all_data_df.empty:
        logging.error("No data. Aborting.")
        return False

    diff_df, pivot1, pivot2, pivot3, _ = build_pivot_and_diff(all_data_df, dates)
    latest = datetime.strptime(dates[2], "%d_%m_%Y")
    title_date = latest.strftime("%d %B %Y (change vs previous day)")

    fig = make_heatmap(diff_df, pivot1, pivot2, pivot3, dates, title_date=title_date)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_path = os.path.join(OUTPUT_DIR, f"pulse_dashboard_{timestamp}.{IMAGE_FORMAT}")
    save_dashboard(fig, out_path)

    # Optional: upload to Azure and send to Zoho Cliq (only if you set .env)
    image_url = upload_to_azure(out_path, timestamp)
    if image_url:
        msg = f"Pulse Dashboard – {dates[0]} to {dates[2]}"
        send_to_zoho_cliq(image_url, msg, dates)
    else:
        logging.info("Azure/Zoho not configured. Dashboard saved locally only.")

    return True


def main():
    parser = argparse.ArgumentParser(description="Pulse Dashboard ETL Pipeline – heatmap from funnel data.")
    parser.add_argument("--demo", action="store_true", help="Use mock data; no Drill or .env needed. Saves to output/.")
    args = parser.parse_args()
    success = run(demo=args.demo)
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()
