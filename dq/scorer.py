"""
Standalone runner (bez Airflow) — do testowania lokalnie lub cron.
Uruchom: python scorer.py
"""
from __future__ import annotations

import sys
from collections import defaultdict
from datetime import datetime, timezone

import mysql.connector
import requests

OM_URL   = "http://localhost:8585/api/v1"
OM_TOKEN = "REPLACE_ME"

MYSQL_CFG = {
    "host":     "localhost",
    "database": "dq_meta",
    "user":     "dq_user",
    "password": "REPLACE_ME",
}

WEIGHTS = {
    "quality.completeness": 0.35,
    "quality.freshness":    0.30,
    "quality.accuracy":     0.25,
    "quality.consistency":  0.10,
}

THRESHOLDS = {"CRITICAL": 60.0, "WARNING": 80.0}

HEADERS = {
    "Authorization": f"Bearer {OM_TOKEN}",
    "Content-Type":  "application/json",
}


def fetch_test_cases() -> list[dict]:
    results, offset = [], 0
    while True:
        r = requests.get(
            f"{OM_URL}/dataQuality/testCases",
            headers=HEADERS,
            params={"limit": 100, "offset": offset, "fields": "tags"},
        )
        r.raise_for_status()
        batch = r.json()["data"]
        results.extend(batch)
        if len(batch) < 100:
            break
        offset += 100
    return results


def get_latest_status(tc_id: str) -> str | None:
    r = requests.get(
        f"{OM_URL}/dataQuality/testCases/{tc_id}/testCaseResults",
        headers=HEADERS,
        params={"limit": 1},
    )
    if not r.ok:
        return None
    data = r.json().get("data", [])
    return data[0]["testCaseStatus"] if data else None


def compute_scores(test_cases: list[dict]) -> dict[str, dict]:
    by_table: dict[str, dict[str, list[bool]]] = defaultdict(lambda: defaultdict(list))

    for tc in test_cases:
        link  = tc.get("entityLink", "").strip("<>")
        parts = link.split(".")
        fqn   = ".".join(parts[:2]) if len(parts) >= 2 else link

        dim = next(
            (t["tagFQN"] for t in tc.get("tags", []) if t["tagFQN"] in WEIGHTS),
            None,
        )
        if not dim:
            continue

        status = get_latest_status(tc["id"])
        if status is not None:
            by_table[fqn][dim].append(status == "Success")

    scored = {}
    for fqn, dims in by_table.items():
        dim_scores = {
            d: round((sum(v) / len(v)) * 100, 2) for d, v in dims.items()
        }
        final = round(sum(dim_scores.get(d, 0) * w for d, w in WEIGHTS.items()), 2)
        tier  = (
            "CRITICAL" if final < THRESHOLDS["CRITICAL"]
            else "WARNING" if final < THRESHOLDS["WARNING"]
            else "OK"
        )
        scored[fqn] = {
            "dq_score":              final,
            "dq_score_completeness": dim_scores.get("quality.completeness", 0),
            "dq_score_freshness":    dim_scores.get("quality.freshness",    0),
            "dq_score_accuracy":     dim_scores.get("quality.accuracy",     0),
            "dq_score_consistency":  dim_scores.get("quality.consistency",  0),
            "dq_tier":               tier,
        }

    return scored


def patch_om(table_fqn: str, scores: dict) -> None:
    r = requests.get(
        f"{OM_URL}/tables/name/{table_fqn}",
        headers=HEADERS,
        params={"fields": "id"},
    )
    if not r.ok:
        print(f"  SKIP {table_fqn}: not in OM", file=sys.stderr)
        return

    table_id = r.json()["id"]
    payload  = [
        {
            "op":    "add",
            "path":  "/extension",
            "value": {**scores, "dq_score_updated": datetime.now(timezone.utc).isoformat()},
        }
    ]
    requests.patch(
        f"{OM_URL}/tables/{table_id}",
        headers={**HEADERS, "Content-Type": "application/json-patch+json"},
        json=payload,
    ).raise_for_status()


def save_mysql(conn, fqn: str, s: dict) -> None:
    cursor = conn.cursor()
    cursor.execute(
        """
        INSERT INTO dq_score_history
          (table_fqn, score_completeness, score_freshness,
           score_accuracy, score_consistency, dq_score, dq_tier)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        """,
        (
            fqn,
            s["dq_score_completeness"],
            s["dq_score_freshness"],
            s["dq_score_accuracy"],
            s["dq_score_consistency"],
            s["dq_score"],
            s["dq_tier"],
        ),
    )
    conn.commit()


def main():
    conn   = mysql.connector.connect(**MYSQL_CFG)
    cases  = fetch_test_cases()
    scored = compute_scores(cases)

    for fqn, scores in scored.items():
        patch_om(fqn, scores)
        save_mysql(conn, fqn, scores)
        tier = scores["dq_tier"]
        icon = {"OK": "✓", "WARNING": "⚠", "CRITICAL": "✗"}[tier]
        print(f"{icon} {fqn:50s} {scores['dq_score']:6.2f}  [{tier}]")

    conn.close()


if __name__ == "__main__":
    main()
