"""
main.py – FastAPI application for the Business Scraper.

Endpoints:
  POST /api/scrape             – Start a scraping job (CSV file or plain-text domains)
  GET  /api/jobs/{job_id}      – Poll job status and partial results
  GET  /api/jobs/{job_id}/export – Download results as CSV

The frontend (../frontend/index.html) is served as a static file at /.
"""

import asyncio
import csv
import io
import logging
import os
import uuid
from typing import Annotated, Optional

from dotenv import load_dotenv
from fastapi import BackgroundTasks, FastAPI, File, Form, HTTPException, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

load_dotenv()

# ─── Logging ──────────────────────────────────────────────────────────────────
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s | %(levelname)-8s | %(name)-20s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# Import after logging is configured so scraper sees the right level
from scraper import scrape_domains  # noqa: E402

# ─── In-memory job store ──────────────────────────────────────────────────────
# Structure: { job_id: { id, status, total, processed, results, error? } }
jobs: dict[str, dict] = {}

# ─── App ──────────────────────────────────────────────────────────────────────
app = FastAPI(title="Business Scraper", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ─── Routes ───────────────────────────────────────────────────────────────────
@app.post("/api/scrape")
async def start_scrape(
    background_tasks: BackgroundTasks,
    file: Annotated[Optional[UploadFile], File()] = None,
    domains_text: Annotated[Optional[str], Form()] = None,
):
    """
    Start a new scraping job.

    Accepts either:
      • a CSV/TXT file upload (first column = domain, header row auto-detected)
      • a newline-delimited list of domains in `domains_text` form field
    """
    domains: list[str] = []

    if file and file.filename:
        content = await file.read()
        text = content.decode("utf-8", errors="replace")
        logger.info("Received file upload: %s (%d bytes)", file.filename, len(content))

        # Try CSV first; fall back to plain lines
        try:
            reader = csv.reader(io.StringIO(text))
            for row in reader:
                if not row:
                    continue
                cell = row[0].strip().lower()
                # Skip header-like rows
                if cell in ("domain", "domains", "url", "website", ""):
                    continue
                if not cell.startswith("#"):
                    domains.append(row[0].strip())
        except Exception as exc:
            logger.warning("CSV parse failed, falling back to line split: %s", exc)
            domains = [ln.strip() for ln in text.splitlines() if ln.strip()]

    elif domains_text:
        domains = [ln.strip() for ln in domains_text.splitlines() if ln.strip()]
        logger.info("Received %d domains via text field", len(domains))

    if not domains:
        raise HTTPException(status_code=400, detail="No domains provided.")

    # Deduplicate while preserving order
    seen: set[str] = set()
    unique: list[str] = []
    for d in domains:
        key = d.lower().lstrip("www.")
        if key not in seen:
            seen.add(key)
            unique.append(d)

    logger.info("Creating job with %d unique domains (input had %d)", len(unique), len(domains))

    job_id = str(uuid.uuid4())
    jobs[job_id] = {
        "id": job_id,
        "status": "processing",
        "total": len(unique),
        "processed": 0,
        "results": [],
    }

    background_tasks.add_task(_run_job, job_id, unique)
    return {"job_id": job_id, "total": len(unique)}


async def _run_job(job_id: str, domains: list[str]) -> None:
    job = jobs[job_id]
    logger.info("Background job %s started", job_id)
    try:
        await scrape_domains(domains, job["results"], job)
    except Exception as exc:
        logger.error("Job %s crashed: %s", job_id, exc, exc_info=True)
        job["status"] = "failed"
        job["error"] = str(exc)


@app.get("/api/jobs/{job_id}")
async def get_job(job_id: str):
    """Return current job state including partial results (safe to poll)."""
    if job_id not in jobs:
        raise HTTPException(status_code=404, detail="Job not found.")
    return jobs[job_id]


@app.get("/api/jobs/{job_id}/export")
async def export_csv(job_id: str):
    """Stream results as a downloadable CSV file."""
    if job_id not in jobs:
        raise HTTPException(status_code=404, detail="Job not found.")

    job = jobs[job_id]
    results = job.get("results", [])

    output = io.StringIO()
    fieldnames = [
        "domain",
        "business_name",
        "phone",
        "email",
        "street",
        "city",
        "state",
        "zip",
        "status",
        "failure_reason",
        "name_source",
        "phone_source",
        "email_source",
        "address_source",
    ]
    writer = csv.DictWriter(output, fieldnames=fieldnames, extrasaction="ignore")
    writer.writeheader()

    for r in results:
        sources = r.get("sources", {})
        status = r.get("status", "")
        if status == "failed":
            failure_reason = r.get("error", "")
        elif status == "partial":
            missing = [
                label for field, label in [
                    ("business_name", "Name"), ("phone", "Phone"),
                    ("email", "Email"), ("address", "Address"),
                ] if not r.get(field)
            ]
            failure_reason = "Missing: " + ", ".join(missing) if missing else ""
        else:
            failure_reason = ""
        writer.writerow(
            {
                "domain": r.get("domain", ""),
                "business_name": r.get("business_name", ""),
                "phone": r.get("phone", ""),
                "email": r.get("email", ""),
                "street": r.get("street", ""),
                "city": r.get("city", ""),
                "state": r.get("state", ""),
                "zip": r.get("zip", ""),
                "status": r.get("status", ""),
                "failure_reason": failure_reason,
                "name_source": sources.get("name", ""),
                "phone_source": sources.get("phone", ""),
                "email_source": sources.get("email", ""),
                "address_source": sources.get("address", ""),
            }
        )

    output.seek(0)
    filename = f"scrape_{job_id[:8]}.csv"
    logger.info("Exporting %d rows as %s", len(results), filename)
    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


# ─── Frontend static files ────────────────────────────────────────────────────
_frontend_dir = os.path.join(os.path.dirname(__file__), "..", "frontend")
if os.path.isdir(_frontend_dir):
    app.mount("/", StaticFiles(directory=_frontend_dir, html=True), name="frontend")
    logger.info("Serving frontend from %s", os.path.abspath(_frontend_dir))
else:
    logger.warning("Frontend directory not found at %s", _frontend_dir)


# ─── Dev server entry point ───────────────────────────────────────────────────
if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level=LOG_LEVEL.lower(),
    )
