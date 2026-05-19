"""
Airflow DAG: dq_scoring_pipeline
Harmonogram: codziennie 06:00

Przepływ:
  ensure_test_infrastructure   ← tworzy brakujące suites + test cases
          |
  trigger_test_suites          ← odpala testy w OM asynchronicznie
          |
  wait_for_fresh_results       ← sensor: czeka aż wyniki są świeższe niż trigger
          |
  fetch_test_cases
          |
  fetch_latest_results
          |
  compute_scores
          |
  [save_history, patch_openmetadata]
          |
  build_slack_message
          |
  send_slack_alert
"""
from __future__ import annotations

import json
import os
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any

import requests

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.sensors.python import PythonSensor

# ── Konfiguracja ───────────────────────────────────────────────────────────────

OM_URL        = "http://openmetadata:8585/api/v1"
OM_CONN_ID    = "openmetadata_default"
MYSQL_CONN_ID = "mysql_dq"
SLACK_CONN_ID = "slack_dq_alerts"

# Ścieżka do konfigu tabel — względem katalogu DAG lub jako Airflow Variable
TABLES_CONFIG_PATH = os.path.join(os.path.dirname(__file__), "..", "config", "tables.json")

WEIGHTS = {
    "quality.completeness": 0.35,
    "quality.freshness":    0.30,
    "quality.accuracy":     0.25,
    "quality.consistency":  0.10,
}
THRESHOLDS = {"CRITICAL": 60.0, "WARNING": 80.0}

# Ile sekund czekamy maksymalnie na wyniki testów (10 min)
SENSOR_TIMEOUT_SEC  = 600
SENSOR_POKE_SEC     = 30


# ── HTTP helpers ───────────────────────────────────────────────────────────────

def _om_headers() -> dict:
    from airflow.hooks.base import BaseHook
    conn  = BaseHook.get_connection(OM_CONN_ID)
    r     = requests.post(
        f"{OM_URL}/users/login",
        json={"email": conn.login, "password": conn.password},
    )
    r.raise_for_status()
    token = r.json().get("tokenRefresh") or r.json()["token"]
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


def _om_get(headers: dict, path: str, **params) -> Any:
    r = requests.get(f"{OM_URL}{path}", headers=headers, params=params)
    r.raise_for_status()
    return r.json()


def _om_post(headers: dict, path: str, payload: dict) -> tuple[Any, int]:
    r = requests.post(f"{OM_URL}{path}", headers=headers, json=payload)
    return r.json(), r.status_code


def _om_paginate(headers: dict, path: str, **params) -> list[dict]:
    results, offset = [], 0
    while True:
        data  = _om_get(headers, path, limit=100, offset=offset, **params)
        batch = data.get("data", [])
        results.extend(batch)
        if len(batch) < 100:
            break
        offset += 100
    return results


# ── Krok 0: Wczytaj config tabel ──────────────────────────────────────────────

def _load_tables_config() -> list[dict]:
    with open(TABLES_CONFIG_PATH) as f:
        return json.load(f)["tables"]


# ── Krok 1: Załaduj TestDefinitions (cache w trakcie taska) ───────────────────

def _load_definitions(headers: dict) -> dict[str, dict]:
    defs = _om_paginate(headers, "/dataQuality/testDefinitions",
                        fields="parameterDefinition")
    return {d["name"]: d for d in defs}


# ── Krok 2: Ensure TestSuite dla tabeli ───────────────────────────────────────

def _ensure_suite(headers: dict, table: dict) -> str:
    """Zwraca ID suite (tworzy jeśli nie istnieje)."""
    fqn        = table["fullyQualifiedName"]
    suite_name = fqn.replace(".", "_") + "_suite"

    # Sprawdź czy suite już istnieje
    try:
        existing = _om_get(headers, f"/dataQuality/testSuites/name/{suite_name}")
        return existing["id"]
    except requests.HTTPError as e:
        if e.response.status_code != 404:
            raise

    # Stwórz nową
    payload = {
        "name":        suite_name,
        "displayName": f"DQ Suite — {fqn}",
        "executableEntityReference": {
            "id":   table["id"],
            "type": "table",
        },
    }
    result, status = _om_post(headers, "/dataQuality/testSuites", payload)
    if status not in (200, 201):
        raise RuntimeError(f"Cannot create suite for {fqn}: {status} {result}")
    print(f"  ✓ suite created: {suite_name}")
    return result["id"]


# ── Krok 3: Ensure TestCases dla tabeli ───────────────────────────────────────

def _existing_test_names(headers: dict, suite_id: str) -> set[str]:
    """Zwraca nazwy testów już istniejących w suite."""
    cases = _om_paginate(
        headers, "/dataQuality/testCases",
        testSuiteId=suite_id, fields="name",
    )
    return {c["name"] for c in cases}


def _create_test_case(
    headers:     dict,
    suite_id:    str,
    definitions: dict[str, dict],
    name:        str,
    display_name: str,
    definition_name: str,
    entity_link: str,
    params:      dict[str, str],
    dimension:   str,
    description: str = "",
) -> None:
    if definition_name not in definitions:
        print(f"    ✗ SKIP {name}: definicja '{definition_name}' nie istnieje")
        return

    payload = {
        "name":          name,
        "displayName":   display_name,
        "description":   description,
        "entityLink":    entity_link,
        "testDefinition": {
            "id":   definitions[definition_name]["id"],
            "type": "testDefinition",
        },
        "testSuite": {"id": suite_id, "type": "testSuite"},
        "parameterValues": [{"name": k, "value": str(v)} for k, v in params.items()],
        "tags": [{"tagFQN": dimension, "source": "Classification"}] if dimension else [],
    }
    result, status = _om_post(headers, "/dataQuality/testCases", payload)
    if status == 409:
        pass   # już istnieje — ok
    elif status in (200, 201):
        print(f"    ✓ test created: {name}")
    else:
        print(f"    ✗ FAIL {name}: {status}")


def _build_specs_for_table(table: dict, fqn: str) -> list[dict]:
    """
    Generuje listę specyfikacji testów na podstawie metadanych kolumn.
    Każda specyfikacja to słownik z kluczami: name, definition_name, entity_link, params, dimension.
    """
    NUMERIC   = {"INT", "BIGINT", "DECIMAL", "FLOAT", "DOUBLE", "NUMERIC", "TINYINT", "SMALLINT"}
    TIMESTAMP = {"DATETIME", "TIMESTAMP", "DATE"}
    SKIP_NULL = {"TEXT", "LONGTEXT", "BLOB", "JSON", "MEDIUMTEXT"}

    columns = table.get("columns", [])
    safe    = fqn.replace(".", "_")
    specs   = []

    # Completeness — null check per kolumna
    for col in columns:
        dtype = col.get("dataType", "").upper()
        if dtype in SKIP_NULL:
            continue
        cname = col["name"]
        specs.append(dict(
            name             = f"{safe}_{cname}_not_null",
            display_name     = f"{fqn}.{cname} — brak NULL",
            definition_name  = "columnValuesToBeNotNull",
            entity_link      = f"<{fqn}.{cname}>",
            params           = {},
            dimension        = "quality.completeness",
        ))

    # Freshness — row count w ostatnich 24h
    ts_cols = [c["name"] for c in columns if c.get("dataType", "").upper() in TIMESTAMP]
    if ts_cols:
        specs.append(dict(
            name             = f"{safe}_freshness_24h",
            display_name     = f"{fqn} — świeżość 24h",
            definition_name  = "tableRowInsertedCountToBeEqual",
            entity_link      = f"<{fqn}>",
            params           = {
                "min": "1", "max": "99999999",
                "columnName": ts_cols[0],
                "rangeType": "DAY", "rangeInterval": "1",
            },
            dimension        = "quality.freshness",
        ))
    else:
        specs.append(dict(
            name             = f"{safe}_row_count_positive",
            display_name     = f"{fqn} — tabela nie jest pusta",
            definition_name  = "tableRowCountToBeBetween",
            entity_link      = f"<{fqn}>",
            params           = {"minValue": "1", "maxValue": "999999999"},
            dimension        = "quality.freshness",
        ))

    # Accuracy — zakres wartości numerycznych
    for col in columns:
        if col.get("dataType", "").upper() not in NUMERIC:
            continue
        cname = col["name"]
        specs.append(dict(
            name             = f"{safe}_{cname}_non_negative",
            display_name     = f"{fqn}.{cname} >= 0",
            definition_name  = "columnValuesToBeBetween",
            entity_link      = f"<{fqn}.{cname}>",
            params           = {"minValue": "0", "maxValue": "999999999"},
            dimension        = "quality.accuracy",
        ))

    # Consistency — unikalność pierwszej kolumny (proxy dla PK)
    if columns:
        pk = columns[0]["name"]
        specs.append(dict(
            name             = f"{safe}_{pk}_unique",
            display_name     = f"{fqn}.{pk} — brak duplikatów",
            definition_name  = "columnValuesToBeUnique",
            entity_link      = f"<{fqn}.{pk}>",
            params           = {},
            dimension        = "quality.consistency",
        ))

    return specs


# ── TASK: ensure_test_infrastructure ──────────────────────────────────────────

def ensure_test_infrastructure(**ctx) -> None:
    """
    Dla każdej tabeli z config:
      1. Pobiera metadane tabeli z OM
      2. Tworzy TestSuite jeśli nie istnieje
      3. Tworzy brakujące TestCases (nie rusza istniejących)
    Pushuje suite_ids {table_fqn: suite_id} do XCom.
    """
    headers     = _om_headers()
    definitions = _load_definitions(headers)
    tables_cfg  = _load_tables_config()
    suite_ids   = {}

    for entry in tables_cfg:
        fqn = entry["fqn"]
        print(f"\n── {fqn}")

        try:
            table = _om_get(headers, f"/tables/name/{fqn}", fields="columns,id")
        except requests.HTTPError as e:
            print(f"  ✗ nie znaleziono w OM: {e}")
            continue

        suite_id = _ensure_suite(headers, table)
        suite_ids[fqn] = suite_id

        existing  = _existing_test_names(headers, suite_id)
        auto_specs = _build_specs_for_table(table, fqn)

        # Custom SQL testy z konfigu
        custom_specs = [
            dict(
                name             = ct["name"],
                display_name     = ct["name"].replace("_", " "),
                definition_name  = "tableCustomSQLQuery",
                entity_link      = f"<{fqn}>",
                params           = {
                    "sqlExpression": ct["sql"],
                    "strategy":      ct.get("strategy", "COUNT"),
                    "threshold":     str(ct.get("threshold", 0)),
                },
                dimension        = ct.get("dimension", "quality.consistency"),
                description      = ct.get("description", ""),
            )
            for ct in entry.get("custom_tests", [])
        ]

        created = 0
        for spec in auto_specs + custom_specs:
            if spec["name"] in existing:
                continue   # już istnieje — nie dotykaj
            _create_test_case(headers, suite_id, definitions, **spec)
            created += 1

        skipped = len(auto_specs) + len(custom_specs) - created
        print(f"  → {created} nowych testów, {skipped} już istniało")

    ctx["ti"].xcom_push(key="suite_ids", value=suite_ids)
    print(f"\n✓ Infrastructure ready — {len(suite_ids)} suites")


# ── TASK: trigger_test_suites ─────────────────────────────────────────────────

def trigger_test_suites(**ctx) -> None:
    """
    Odpala wszystkie test suites asynchronicznie.
    Zapisuje triggered_at_ms (epoch ms) do XCom — używany przez sensor.
    """
    headers   = _om_headers()
    suite_ids = ctx["ti"].xcom_pull(key="suite_ids", task_ids="ensure_test_infrastructure")

    triggered_at_ms = int(time.time() * 1000)

    for fqn, suite_id in suite_ids.items():
        r = requests.post(
            f"{OM_URL}/dataQuality/testSuites/{suite_id}/triggerPipeline",
            headers=headers,
        )
        if r.ok:
            print(f"  ✓ triggered: {fqn}")
        else:
            # Nie blokuj pipeline — trigger failure nie jest krytyczny
            print(f"  ⚠ trigger failed for {fqn}: {r.status_code}")

    ctx["ti"].xcom_push(key="triggered_at_ms", value=triggered_at_ms)
    print(f"\nTriggered at: {triggered_at_ms} ({datetime.fromtimestamp(triggered_at_ms/1000)})")


# ── SENSOR: wait_for_fresh_results ────────────────────────────────────────────

def _check_results_fresh(**ctx) -> bool:
    """
    Zwraca True gdy WSZYSTKIE test cases mają wynik świeższy niż triggered_at_ms.
    Wywoływany co SENSOR_POKE_SEC sekund przez PythonSensor.
    """
    ti              = ctx["ti"]
    suite_ids       = ti.xcom_pull(key="suite_ids",       task_ids="ensure_test_infrastructure")
    triggered_at_ms = ti.xcom_pull(key="triggered_at_ms", task_ids="trigger_test_suites")

    if not suite_ids or triggered_at_ms is None:
        return False

    headers = _om_headers()
    stale_count = 0
    total_count = 0

    for fqn, suite_id in suite_ids.items():
        cases = _om_paginate(
            headers, "/dataQuality/testCases",
            testSuiteId=suite_id, fields="name",
        )
        for tc in cases:
            total_count += 1
            r = requests.get(
                f"{OM_URL}/dataQuality/testCases/{tc['id']}/testCaseResults",
                headers=headers,
                params={"limit": 1},
            )
            if not r.ok:
                stale_count += 1
                continue
            data = r.json().get("data", [])
            if not data:
                stale_count += 1
                continue
            # timestamp w OM to epoch milliseconds
            result_ts = data[0].get("timestamp", 0)
            if result_ts < triggered_at_ms:
                stale_count += 1

    print(f"  Results check: {total_count - stale_count}/{total_count} fresh")
    return stale_count == 0


# ── TASK: fetch_test_cases ────────────────────────────────────────────────────

def fetch_test_cases(**ctx) -> None:
    headers, results, offset = _om_headers(), [], 0
    while True:
        r = requests.get(
            f"{OM_URL}/dataQuality/testCases",
            headers=headers,
            params={"limit": 100, "offset": offset, "fields": "tags"},
        )
        r.raise_for_status()
        batch = r.json()["data"]
        results.extend(batch)
        if len(batch) < 100:
            break
        offset += 100
    ctx["ti"].xcom_push(key="test_cases", value=results)
    print(f"Fetched {len(results)} test cases")


# ── TASK: fetch_latest_results ────────────────────────────────────────────────

def fetch_latest_results(**ctx) -> None:
    headers    = _om_headers()
    test_cases = ctx["ti"].xcom_pull(key="test_cases", task_ids="fetch_test_cases")
    results    = {}
    for tc in test_cases:
        r = requests.get(
            f"{OM_URL}/dataQuality/testCases/{tc['id']}/testCaseResults",
            headers=headers,
            params={"limit": 1},
        )
        if r.ok:
            data = r.json().get("data", [])
            results[tc["id"]] = data[0]["testCaseStatus"] if data else None
    ctx["ti"].xcom_push(key="latest_results", value=results)
    print(f"Fetched results for {len(results)} test cases")


# ── TASK: compute_scores ──────────────────────────────────────────────────────

def compute_scores(**ctx) -> None:
    ti          = ctx["ti"]
    test_cases  = ti.xcom_pull(key="test_cases",    task_ids="fetch_test_cases")
    raw_results = ti.xcom_pull(key="latest_results", task_ids="fetch_latest_results")

    by_table: dict[str, dict[str, list[bool]]] = defaultdict(lambda: defaultdict(list))
    for tc in test_cases:
        link  = tc.get("entityLink", "").strip("<>")
        parts = link.split(".")
        # entityLink może mieć 4 segmenty (service.db.schema.table) lub 3
        # bierzemy pierwsze segmenty aż do kolumny — czyli bez ostatniego jeśli to kolumna
        # upraszczamy: FQN tabeli = wszystko bez ostatniego segmentu gdy link ma >3 części
        fqn  = ".".join(parts[:-1]) if len(parts) > 3 else ".".join(parts[:3])
        dim  = next(
            (t["tagFQN"] for t in tc.get("tags", []) if t["tagFQN"] in WEIGHTS),
            None,
        )
        if not dim:
            continue
        status = raw_results.get(tc["id"])
        if status is not None:
            by_table[fqn][dim].append(status == "Success")

    scored = {}
    for fqn, dims in by_table.items():
        dim_scores = {d: round((sum(v) / len(v)) * 100, 2) for d, v in dims.items()}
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

    ti.xcom_push(key="scored_tables", value=scored)
    print(f"Scored {len(scored)} tables")


# ── TASK: save_history ────────────────────────────────────────────────────────

def save_history(**ctx) -> None:
    scored = ctx["ti"].xcom_pull(key="scored_tables", task_ids="compute_scores")
    hook   = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
    rows   = [
        (fqn, s["dq_score_completeness"], s["dq_score_freshness"],
         s["dq_score_accuracy"], s["dq_score_consistency"], s["dq_score"], s["dq_tier"])
        for fqn, s in scored.items()
    ]
    hook.insert_rows(
        table="dq_score_history",
        rows=rows,
        target_fields=[
            "table_fqn", "score_completeness", "score_freshness",
            "score_accuracy", "score_consistency", "dq_score", "dq_tier",
        ],
    )
    print(f"Saved {len(rows)} rows to dq_score_history")


# ── TASK: patch_openmetadata ──────────────────────────────────────────────────

def patch_openmetadata(**ctx) -> None:
    headers = _om_headers()
    scored  = ctx["ti"].xcom_pull(key="scored_tables", task_ids="compute_scores")
    now_iso = datetime.now(timezone.utc).isoformat()

    for fqn, scores in scored.items():
        r = requests.get(
            f"{OM_URL}/tables/name/{fqn}", headers=headers, params={"fields": "id"}
        )
        if not r.ok:
            print(f"  SKIP {fqn}: not in OM")
            continue
        table_id = r.json()["id"]
        requests.patch(
            f"{OM_URL}/tables/{table_id}",
            headers={**headers, "Content-Type": "application/json-patch+json"},
            json=[{
                "op":    "add",
                "path":  "/extension",
                "value": {**scores, "dq_score_updated": now_iso},
            }],
        ).raise_for_status()

    print(f"Patched {len(scored)} tables in OpenMetadata")


# ── TASK: build_slack_message ─────────────────────────────────────────────────

def build_slack_message(**ctx) -> None:
    scored = ctx["ti"].xcom_pull(key="scored_tables", task_ids="compute_scores")
    crits, warns = [], []

    for fqn, s in sorted(scored.items(), key=lambda x: x[1]["dq_score"]):
        if s["dq_tier"] == "CRITICAL":
            crits.append(f"  • `{fqn}` → *{s['dq_score']}* :red_circle:")
        elif s["dq_tier"] == "WARNING":
            warns.append(f"  • `{fqn}` → *{s['dq_score']}* :warning:")

    msg = f"*DQ Scoring* — {datetime.now().strftime('%Y-%m-%d %H:%M')}\n"
    msg += f"_Przeskanowano {len(scored)} tabel_\n"

    if crits:
        msg += "\n:rotating_light: *CRITICAL* (score < 60):\n" + "\n".join(crits)
    if warns:
        msg += "\n:warning: *WARNING* (score < 80):\n" + "\n".join(warns)
    if not crits and not warns:
        msg += "\n:white_check_mark: Wszystkie tabele OK"

    ctx["ti"].xcom_push(key="slack_message", value=msg)


# ── DAG ───────────────────────────────────────────────────────────────────────

default_args = {
    "owner":            "data-engineering",
    "retries":          2,
    "retry_delay":      timedelta(minutes=3),
    "email_on_failure": True,
    "email":            ["data-engineering@company.com"],
}

with DAG(
    dag_id="dq_scoring_pipeline",
    description="DQ scoring: ensure tests → trigger → wait → score → MySQL → Slack",
    schedule_interval="0 6 * * *",
    start_date=datetime(2026, 5, 19),
    catchup=False,
    default_args=default_args,
    tags=["data-quality", "openmetadata"],
) as dag:

    t_ensure = PythonOperator(
        task_id="ensure_test_infrastructure",
        python_callable=ensure_test_infrastructure,
        doc_md="Tworzy brakujące TestSuites i TestCases dla wszystkich tabel z config/tables.json",
    )

    t_trigger = PythonOperator(
        task_id="trigger_test_suites",
        python_callable=trigger_test_suites,
        doc_md="Odpala testy w OM asynchronicznie i zapisuje timestamp triggera",
    )

    t_wait = PythonSensor(
        task_id="wait_for_fresh_results",
        python_callable=_check_results_fresh,
        poke_interval=SENSOR_POKE_SEC,   # sprawdzaj co 30s
        timeout=SENSOR_TIMEOUT_SEC,      # max 10 min
        mode="reschedule",               # nie blokuj workera między pokeami
        doc_md="Czeka aż wszystkie wyniki testów są świeższe niż moment triggera",
    )

    t_fetch_cases = PythonOperator(
        task_id="fetch_test_cases",
        python_callable=fetch_test_cases,
    )

    t_fetch_results = PythonOperator(
        task_id="fetch_latest_results",
        python_callable=fetch_latest_results,
    )

    t_score = PythonOperator(
        task_id="compute_scores",
        python_callable=compute_scores,
    )

    t_save = PythonOperator(
        task_id="save_history",
        python_callable=save_history,
    )

    t_patch = PythonOperator(
        task_id="patch_openmetadata",
        python_callable=patch_openmetadata,
    )

    t_slack_msg = PythonOperator(
        task_id="build_slack_message",
        python_callable=build_slack_message,
    )

    t_slack_send = SlackWebhookOperator(
        task_id="send_slack_alert",
        slack_webhook_conn_id=SLACK_CONN_ID,
        message="{{ ti.xcom_pull(task_ids='build_slack_message', key='slack_message') }}",
    )

    # Graf zależności
    (
        t_ensure
        >> t_trigger
        >> t_wait
        >> t_fetch_cases
        >> t_fetch_results
        >> t_score
        >> [t_save, t_patch]
        >> t_slack_msg
        >> t_slack_send
    )
