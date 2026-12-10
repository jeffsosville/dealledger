#!/usr/bin/env python3
"""
export_status.py — one block for the top of the daily Today issue saying whether
the public data export (export_public.yml) is healthy.

Flags: the latest run failed, no verified export in the last 26 hours (covers the
pg_cron dispatch silently stopping), or rows were quarantined in the last export.
Added 2026-12-10 after the export failed 24 days in a row (Nov 16 - Dec 9) unnoticed.

Needs: gh CLI with GH_TOKEN (actions: read), run from the repo root.
Usage: python3 scripts/export_status.py  >> report.md
"""

import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

WORKFLOW = "export_public.yml"
MAX_AGE_HOURS = 26
VERIFICATION = Path("data/public/verification.json")


def runs():
    out = subprocess.run(
        ["gh", "run", "list", "--workflow", WORKFLOW, "--limit", "40",
         "--json", "number,status,conclusion,createdAt,url"],
        capture_output=True, text=True, check=True).stdout
    return json.loads(out)


def ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def status_block(rs, verification, now):
    done = [r for r in rs if r["status"] == "completed"]
    ok = [r for r in done if r["conclusion"] == "success"]
    problems = []

    if done and done[0]["conclusion"] != "success":
        streak = 0
        for r in done:
            if r["conclusion"] == "success":
                break
            streak += 1
        more = "+" if streak == len(done) else ""
        problems.append(f"Latest run [#{done[0]['number']}]({done[0]['url']}) **{done[0]['conclusion']}** "
                        f"({streak}{more} failed in a row). Yesterday's files are still published.")
    if not ok:
        problems.append(f"No successful export in the last {len(rs)} runs.")
    else:
        age = (now - ts(ok[0]["createdAt"])).total_seconds() / 3600
        if age > MAX_AGE_HOURS:
            problems.append(f"Last verified export was {age / 24:.1f} days ago "
                            f"([#{ok[0]['number']}]({ok[0]['url']})). Check pg_cron job gh-export-public.")

    q = (verification or {}).get("quarantined") or []
    if q:
        lines = [f"`{x['id']}`: {'; '.join(x['reasons'])}" for x in q[:10]]
        problems.append(f"{len(q)} row(s) quarantined (dropped from the file) in the last export:\n"
                        + "\n".join(f"  - {line}" for line in lines))

    if problems:
        return "## ⚠️ Public data export\n\n" + "\n".join(f"- {p}" for p in problems) + "\n\n"
    rows = (verification or {}).get("rows")
    when = ts(ok[0]["createdAt"]).strftime("%Y-%m-%d %H:%M UTC")
    return f"Public data export: OK, last verified {when}" + (f", {rows:,} rows" if rows else "") + ".\n\n"


def main():
    try:
        rs = runs()
    except Exception as e:  # never break the Today issue over this block
        print(f"## ⚠️ Public data export\n\n- Could not read export runs: {e}\n")
        return
    v = json.loads(VERIFICATION.read_text()) if VERIFICATION.exists() else None
    sys.stdout.write(status_block(rs, v, datetime.now(timezone.utc)))


if __name__ == "__main__":
    main()
