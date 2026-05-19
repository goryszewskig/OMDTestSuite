"""
Buduje Test Suites i Test Cases w OpenMetadata przez REST API.

Przepływ:
  1. Pobierz dostępne TestDefinitions (wbudowane typy testów)
  2. Stwórz TestSuite powiązany z tabelą
  3. Stwórz TestCases (instancje definicji z parametrami i tagami wymiarów)
  4. Wyzwól uruchomienie testów

Uruchom:
  python om_tests_builder.py --table mysql_service.mydb.orders --dry-run
  python om_tests_builder.py --table mysql_service.mydb.orders
"""
from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass, field
from typing import Any

import requests

OM_URL   = "http://localhost:8585/api/v1"
OM_TOKEN = "REPLACE_ME"


# ── HTTP client ────────────────────────────────────────────────────────────────

class OMClient:
    def __init__(self, base_url: str, token: str):
        self.base = base_url.rstrip("/")
        self.s    = requests.Session()
        self.s.headers.update({
            "Authorization": f"Bearer {token}",
            "Content-Type":  "application/json",
        })

    def get(self, path: str, **params) -> Any:
        r = self.s.get(f"{self.base}{path}", params=params)
        r.raise_for_status()
        return r.json()

    def post(self, path: str, payload: dict) -> Any:
        r = self.s.post(f"{self.base}{path}", json=payload)
        if r.status_code == 409:
            return {"_exists": True, **r.json()}
        r.raise_for_status()
        return r.json()

    def put(self, path: str, payload: dict) -> Any:
        r = self.s.put(f"{self.base}{path}", json=payload)
        r.raise_for_status()
        return r.json()

    def post_empty(self, path: str) -> requests.Response:
        r = self.s.post(f"{self.base}{path}")
        r.raise_for_status()
        return r

    def paginate(self, path: str, **params) -> list[dict]:
        results, offset = [], 0
        while True:
            data  = self.get(path, limit=100, offset=offset, **params)
            batch = data.get("data", [])
            results.extend(batch)
            if len(batch) < 100:
                break
            offset += 100
        return results


# ── Krok 1: Pobierz i zindeksuj dostępne TestDefinitions ─────────────────────

def load_test_definitions(client: OMClient) -> dict[str, dict]:
    """
    Zwraca słownik {name: definition} dla wszystkich wbudowanych typów testów.
    Przydatne do weryfikacji i podglądu parametrów.
    """
    defs = client.paginate("/dataQuality/testDefinitions", fields="parameterDefinition")
    index = {d["name"]: d for d in defs}
    return index


def print_available_definitions(client: OMClient) -> None:
    """Pomocnicza — wypisuje wszystkie dostępne typy testów z ich parametrami."""
    defs = load_test_definitions(client)
    print(f"\n{'='*60}")
    print(f"Dostępne TestDefinitions ({len(defs)}):")
    print(f"{'='*60}")
    for name, d in sorted(defs.items()):
        params = [p["name"] for p in d.get("parameterDefinition", [])]
        entity = d.get("entityType", "?")
        print(f"  [{entity:8s}] {name}")
        if params:
            print(f"             params: {', '.join(params)}")
    print()


# ── Krok 2: Pobierz tabelę z OM ───────────────────────────────────────────────

def get_table(client: OMClient, table_fqn: str) -> dict:
    """Pobiera metadane tabeli (id, columns, FQN) po fully-qualified name."""
    data = client.get(f"/tables/name/{table_fqn}", fields="columns,tags")
    return data


def get_column_names(table: dict) -> list[str]:
    return [c["name"] for c in table.get("columns", [])]


def get_column_type(table: dict, column_name: str) -> str:
    for c in table.get("columns", []):
        if c["name"] == column_name:
            return c.get("dataType", "UNKNOWN")
    return "UNKNOWN"


# ── Krok 3: Stwórz TestSuite dla tabeli ──────────────────────────────────────

def ensure_test_suite(client: OMClient, table: dict, dry_run: bool = False) -> dict:
    """
    Tworzy lub pobiera istniejący TestSuite powiązany z tabelą.
    Jeden TestSuite per tabela — OM wymaga tej relacji 1:1 dla executable suites.
    """
    table_fqn  = table["fullyQualifiedName"]
    suite_name = f"{table_fqn.replace('.', '_')}_suite"

    payload = {
        "name":        suite_name,
        "displayName": f"DQ Suite — {table_fqn}",
        "description": f"Data quality tests for {table_fqn}",
        # executableEntityReference wskazuje OM na konkretną tabelę
        "executableEntityReference": {
            "id":   table["id"],
            "type": "table",
        },
    }

    print(f"\n→ TestSuite: {suite_name}")
    if dry_run:
        print(f"  [DRY RUN] POST /dataQuality/testSuites")
        print(f"  payload: {json.dumps(payload, indent=4)}")
        return {"id": "DRY_RUN_ID", "name": suite_name}

    result = client.post("/dataQuality/testSuites", payload)
    if result.get("_exists"):
        print(f"  already exists — reusing")
        # Pobierz istniejący
        existing = client.get(f"/dataQuality/testSuites/name/{suite_name}")
        return existing
    print(f"  created: {result['id']}")
    return result


# ── Krok 4: Buduj TestCase ────────────────────────────────────────────────────

@dataclass
class TestCaseSpec:
    """Specyfikacja jednego test case — podaj to zamiast surowego JSON."""
    name:             str
    display_name:     str
    definition_name:  str          # nazwa wbudowanego TestDefinition
    entity_link:      str          # np. "<svc.db.table>" lub "<svc.db.table.col>"
    params:           dict[str, str] = field(default_factory=dict)
    dimension_tag:    str = ""     # quality.completeness | .freshness | .accuracy | .consistency
    description:      str = ""


def create_test_case(
    client:     OMClient,
    spec:       TestCaseSpec,
    suite_id:   str,
    definitions: dict[str, dict],
    dry_run:    bool = False,
) -> dict:
    """Tworzy TestCase w OpenMetadata z tagiem wymiaru jakości."""

    if spec.definition_name not in definitions:
        print(f"  ✗ SKIP {spec.name}: definicja '{spec.definition_name}' nie istnieje")
        return {}

    definition = definitions[spec.definition_name]

    tags = []
    if spec.dimension_tag:
        tags.append({"tagFQN": spec.dimension_tag, "source": "Classification"})

    parameter_values = [
        {"name": k, "value": str(v)} for k, v in spec.params.items()
    ]

    payload = {
        "name":             spec.name,
        "displayName":      spec.display_name,
        "description":      spec.description,
        "entityLink":       spec.entity_link,
        "testDefinition": {
            "id":   definition["id"],
            "type": "testDefinition",
        },
        "testSuite": {
            "id":   suite_id,
            "type": "testSuite",
        },
        "parameterValues": parameter_values,
        "tags":            tags,
    }

    print(f"  → TestCase: {spec.name}")
    if dry_run:
        print(f"    [DRY RUN] definition={spec.definition_name} params={spec.params}")
        return {"_dry_run": True}

    result = client.post("/dataQuality/testCases", payload)
    if result.get("_exists"):
        print(f"    already exists")
    else:
        print(f"    created: {result.get('id', '?')}")
    return result


# ── Krok 5: Wyzwól uruchomienie testów ────────────────────────────────────────

def trigger_test_suite(client: OMClient, suite_id: str, dry_run: bool = False) -> None:
    """
    Uruchamia wszystkie testy w suite natychmiast (nie czeka na scheduler).
    OM odpali je w tle — wyniki pojawią się w /testCaseResults po chwili.
    """
    print(f"\n→ Triggering test suite {suite_id}")
    if dry_run:
        print("  [DRY RUN] POST /dataQuality/testSuites/{id}/triggerPipeline")
        return
    client.post_empty(f"/dataQuality/testSuites/{suite_id}/triggerPipeline")
    print("  triggered — wyniki dostępne za ~30s")


# ── Fabryka testów: buduje TestCaseSpec per tabela ────────────────────────────

def build_test_specs_for_table(table: dict) -> list[TestCaseSpec]:
    """
    Generuje zestaw TestCaseSpec na podstawie metadanych tabeli.
    Logika: wykrywa kolumny timestamp (freshness), numeryczne (accuracy),
    wszystkie NOT NULL (completeness) i klucze FQN (consistency via SQL).
    """
    fqn     = table["fullyQualifiedName"]
    columns = table.get("columns", [])
    specs   = []

    NUMERIC_TYPES   = {"INT", "BIGINT", "DECIMAL", "FLOAT", "DOUBLE", "NUMERIC"}
    TIMESTAMP_TYPES = {"DATETIME", "TIMESTAMP", "DATE"}

    # ── Completeness: null check na każdej kolumnie ──
    for col in columns:
        col_name  = col["name"]
        data_type = col.get("dataType", "").upper()
        nullable  = col.get("constraint") != "NOT NULL"

        # Skipuj kolumny TEXT/BLOB — null check mniej wartościowy
        if data_type in ("TEXT", "LONGTEXT", "BLOB", "JSON"):
            continue

        specs.append(TestCaseSpec(
            name            = f"{fqn.replace('.','_')}_{col_name}_not_null",
            display_name    = f"{fqn}.{col_name} — brak wartości NULL",
            definition_name = "columnValuesToBeNotNull",
            entity_link     = f"<{fqn}.{col_name}>",
            dimension_tag   = "quality.completeness",
            description     = f"Sprawdza czy {col_name} nie zawiera NULL",
        ))

    # ── Freshness: row count w ostatnich 24h na kolumnach timestamp ──
    ts_columns = [c for c in columns if c.get("dataType", "").upper() in TIMESTAMP_TYPES]
    if ts_columns:
        ts_col = ts_columns[0]["name"]   # weź pierwszą kolumnę timestamp
        specs.append(TestCaseSpec(
            name            = f"{fqn.replace('.','_')}_freshness_24h",
            display_name    = f"{fqn} — min 1 nowy wiersz w ciągu 24h",
            definition_name = "tableRowInsertedCountToBeEqual",
            entity_link     = f"<{fqn}>",
            params          = {
                "min":          "1",
                "max":          "99999999",
                "columnName":   ts_col,
                "rangeType":    "DAY",
                "rangeInterval":"1",
            },
            dimension_tag   = "quality.freshness",
            description     = f"Sprawdza świeżość danych na kolumnie {ts_col}",
        ))
    else:
        # Fallback: całkowity row count jako proxy świeżości
        specs.append(TestCaseSpec(
            name            = f"{fqn.replace('.','_')}_row_count_min",
            display_name    = f"{fqn} — tabela nie jest pusta",
            definition_name = "tableRowCountToBeBetween",
            entity_link     = f"<{fqn}>",
            params          = {"minValue": "1", "maxValue": "999999999"},
            dimension_tag   = "quality.freshness",
        ))

    # ── Accuracy: zakres wartości na kolumnach numerycznych ──
    for col in columns:
        if col.get("dataType", "").upper() not in NUMERIC_TYPES:
            continue
        col_name = col["name"]
        specs.append(TestCaseSpec(
            name            = f"{fqn.replace('.','_')}_{col_name}_positive",
            display_name    = f"{fqn}.{col_name} — wartość > 0",
            definition_name = "columnValuesToBeBetween",
            entity_link     = f"<{fqn}.{col_name}>",
            params          = {"minValue": "0", "maxValue": "999999999"},
            dimension_tag   = "quality.accuracy",
            description     = f"Wartości {col_name} muszą być >= 0",
        ))

    # ── Consistency: brak duplikatów na pierwszej kolumnie (proxy dla PK) ──
    if columns:
        pk_col = columns[0]["name"]
        specs.append(TestCaseSpec(
            name            = f"{fqn.replace('.','_')}_{pk_col}_unique",
            display_name    = f"{fqn}.{pk_col} — brak duplikatów",
            definition_name = "columnValuesToBeUnique",
            entity_link     = f"<{fqn}.{pk_col}>",
            dimension_tag   = "quality.consistency",
        ))

    return specs


# ── Custom SQL test (consistency cross-table) ─────────────────────────────────

def make_custom_sql_test(
    table_fqn:   str,
    test_name:   str,
    sql_query:   str,
    strategy:    str = "COUNT",   # COUNT | ROWS
    threshold:   int = 0,
    dimension:   str = "quality.consistency",
    description: str = "",
) -> TestCaseSpec:
    """
    Buduje TestCaseSpec dla dowolnego SQL.
    strategy=COUNT → wynik SQL musi być <= threshold
    strategy=ROWS  → wynik SQL musi zwracać 0 wierszy
    """
    return TestCaseSpec(
        name            = test_name,
        display_name    = test_name.replace("_", " "),
        definition_name = "tableCustomSQLQuery",
        entity_link     = f"<{table_fqn}>",
        params          = {
            "sqlExpression": sql_query,
            "strategy":      strategy,
            "threshold":     str(threshold),
        },
        dimension_tag   = dimension,
        description     = description,
    )


# ── Pełny workflow dla jednej tabeli ──────────────────────────────────────────

def build_tests_for_table(
    client:           OMClient,
    table_fqn:        str,
    extra_specs:      list[TestCaseSpec] | None = None,
    trigger:          bool = False,
    dry_run:          bool = False,
) -> None:
    """
    Kompletny przepływ: tabela → suite → test cases → (opcjonalnie) trigger.
    extra_specs: dodatkowe testy (np. custom SQL) poza automatycznie generowanymi.
    """
    print(f"\n{'='*60}")
    print(f"Budowanie testów dla: {table_fqn}")
    print(f"{'='*60}")

    definitions = load_test_definitions(client)
    table       = get_table(client, table_fqn)
    suite       = ensure_test_suite(client, table, dry_run=dry_run)
    suite_id    = suite["id"]

    specs = build_test_specs_for_table(table)
    if extra_specs:
        specs.extend(extra_specs)

    print(f"\nTworzę {len(specs)} test cases:")
    for spec in specs:
        create_test_case(client, spec, suite_id, definitions, dry_run=dry_run)

    if trigger:
        trigger_test_suite(client, suite_id, dry_run=dry_run)

    print(f"\n✓ Gotowe — {table_fqn}")


# ── Bulk builder: wiele tabel z YAML/dict ─────────────────────────────────────

def build_tests_from_config(client: OMClient, config: dict, dry_run: bool = False) -> None:
    """
    config format:
    {
      "tables": [
        {
          "fqn": "mysql_service.mydb.orders",
          "trigger": true,
          "custom_tests": [
            {
              "name": "orders_customers_fk",
              "sql":  "SELECT COUNT(*) FROM orders o LEFT JOIN customers c ON o.customer_id = c.id WHERE c.id IS NULL",
              "dimension": "quality.consistency"
            }
          ]
        }
      ]
    }
    """
    for entry in config.get("tables", []):
        fqn    = entry["fqn"]
        trigger = entry.get("trigger", False)

        extra: list[TestCaseSpec] = []
        for ct in entry.get("custom_tests", []):
            extra.append(make_custom_sql_test(
                table_fqn   = fqn,
                test_name   = ct["name"],
                sql_query   = ct["sql"],
                dimension   = ct.get("dimension", "quality.consistency"),
                description = ct.get("description", ""),
            ))

        build_tests_for_table(
            client,
            table_fqn   = fqn,
            extra_specs  = extra,
            trigger      = trigger,
            dry_run      = dry_run,
        )


# ── CLI ───────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="OpenMetadata DQ test builder")
    parser.add_argument("--table",   help="FQN tabeli, np. mysql_service.mydb.orders")
    parser.add_argument("--config",  help="Ścieżka do JSON z konfiguracją wielu tabel")
    parser.add_argument("--list-definitions", action="store_true",
                        help="Wypisz wszystkie dostępne TestDefinitions i wyjdź")
    parser.add_argument("--trigger", action="store_true",
                        help="Wyzwól uruchomienie testów po stworzeniu")
    parser.add_argument("--dry-run", action="store_true",
                        help="Pokaż co zostałoby wysłane, bez faktycznych zmian")
    args = parser.parse_args()

    client = OMClient(OM_URL, OM_TOKEN)

    if args.list_definitions:
        print_available_definitions(client)
        sys.exit(0)

    if args.config:
        with open(args.config) as f:
            config = json.load(f)
        build_tests_from_config(client, config, dry_run=args.dry_run)
        return

    if args.table:
        build_tests_for_table(
            client,
            table_fqn = args.table,
            trigger   = args.trigger,
            dry_run   = args.dry_run,
        )
        return

    parser.print_help()


if __name__ == "__main__":
    main()
