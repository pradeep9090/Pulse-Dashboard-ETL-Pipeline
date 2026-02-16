# Pulse Dashboard ETL Pipeline

**One Python script** that builds a **heatmap dashboard** from funnel dropoff data so you can see many entities’ performance in one glance, spot where each is dropping, compare 3 days, and take quick action—instead of opening dozens of reports manually.

*Portfolio project. See [DISCLAIMER.md](DISCLAIMER.md).*

---

## Before you upload (e.g. drag-and-drop to GitHub)

- **Do not include** a `.env` file (it would contain your secrets). Only `.env.example` is in the repo.
- **You can include** `output/sample_dashboard.jpeg` — it’s sample output for reference. Any other files in `output/` (from your own runs) can be omitted if you prefer.

---

## Why this heatmap?

**The problem:** When you have 10+ entities (e.g. partners or clients), checking each one’s funnel report by hand is slow. You open report 1, then 2, then 3… and it’s easy to miss where dropoff got worse or which stage needs attention.

**The solution:** This pipeline builds **one heatmap** that shows:

- **Rows** = entities (10, 20, or more)
- **Columns** = funnel stages (Consent, Login, Discovery, Linking, etc.)
- **Each cell** = how much dropoff changed compared to the previous day (green = improved, red = worse, grey = stable)
- **One glance** = you see which entity is dropping at which stage across the last 3 days, so you can take **quick action** immediately.

```mermaid
flowchart LR
  subgraph Before["Without heatmap"]
    direction TB
    R1[Open entity 1 report]
    R2[Open entity 2 report]
    R3[Open entity 3 report]
    Rn[Open entity N...]
    R1 --> R2 --> R3 --> Rn
    Rn --> Slow[Slow, easy to miss issues]
  end

  subgraph After["With heatmap"]
    direction TB
    H[One heatmap image]
    H --> See[See all entities & stages at once]
    See --> Compare[Compare 3 days]
    Compare --> Act[Take quick action]
  end

  Before --> After
```

---

## What you see in the heatmap

| What | Meaning |
|------|--------|
| **Each row** | One entity (e.g. Nexus Finance FIU, Prime Lending Co). |
| **Each column** | One funnel stage (Consent Initiated, Registration/Login, Account Discovery, etc.). |
| **Cell color** | **Green** = dropoff improved (good). **Red** = dropoff got worse (needs attention). **Grey** = stable. |
| **Big number in cell** | Change in % (e.g. +3.2% = 3.2% more dropoff than yesterday). |
| **Small numbers** | Day-before-previous / Previous / Current dropoff % so you see the trend. |

So in **one image** you answer: *“Which entity is dropping at which stage, and did it get better or worse compared to yesterday?”* — and you can act right away.

---

## How the pipeline works

```mermaid
flowchart TB
  A[1. Get data: 3 days of dropoff % per entity per stage]
  B[2. Compute change: yesterday vs day before]
  C[3. Draw heatmap: rows = entities, columns = stages]
  D[4. Save image to output/]
  E[5. Optional: upload to cloud and send to Zoho Cliq]

  A --> B --> C --> D --> E

  style A fill:#e3f2fd
  style C fill:#e8f5e9
  style D fill:#fff3e0
```

- **Input:** Funnel data from Apache Drill (or mock data in demo).
- **Output:** One image file (e.g. `output/pulse_dashboard_20260216_123456.jpeg`) and optionally a link in your team channel.

---

## Quick start (no backend needed)

```bash
cd "Pulse Dashboard ETL Pipeline"
pip install -r requirements.txt
python pulse_dashboard.py --demo
```

This uses **mock data** and saves the dashboard under `output/`. No Drill, no .env, no credentials. Open the image to see the heatmap with fake company names and sample dropoff changes.

---

## Project structure

| File | Purpose |
|------|--------|
| **`pulse_dashboard.py`** | Single script: config, get data (Drill or mock), compute change, draw heatmap, save, optional upload/send. Comments inside explain each section. |
| **`output/sample_dashboard.jpeg`** | Sample heatmap (from `--demo`) so you can see the output without running the script. |
| **`.env.example`** | Example env vars (Drill, output dir, Zoho, Azure). Copy to `.env` only if you run with real services. |
| **`requirements.txt`** | Python dependencies. |
| **`README.md`** / **`DISCLAIMER.md`** | This file and portfolio disclaimer. |

---

## Configuration

| Env variable | Purpose |
|--------------|--------|
| `DRILL_HOST`, `DRILL_PORT` | Apache Drill (for real data). Not used in `--demo`. |
| `OUTPUT_DIR` | Folder for the saved image (default `output`). |
| `DASHBOARD_DPI` | Image resolution (default 300 for sharp output). |
| `ZOHO_WEBHOOK_URL`, `ZOHO_BOT_NAME` | Optional: send message + image link to Zoho Cliq. |
| `AZURE_SAS_URL` | Optional: upload image to Azure Blob. |

No secrets or real credentials are in the repo; use `.env` for local runs.

---

## Purpose one-liner

*Python ETL pipeline that pulls funnel dropoff data (Apache Drill), builds a 3-day comparison heatmap so 10+ entities’ performance and dropoff-by-stage are visible in one glance for quick action; saves the image and delivers to the team via Zoho Cliq.*
