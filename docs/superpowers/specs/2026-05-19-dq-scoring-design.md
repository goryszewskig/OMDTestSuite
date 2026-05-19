# Data Quality Scoring System — Design Spec
**Data:** 2026-05-19  
**Stack:** MySQL 8.0 · dbt · OpenMetadata  
**Konsumenci:** Inżynierowie danych, Analitycy  
**Podejście:** A — Native OpenMetadata Test Suites + API Automation

---

## 1. Cele systemu

| Cel | Miara sukcesu |
|-----|---------------|
| Widoczność jakości danych w katalogu | Każda tabela ma `dq_score` widoczny w OpenMetadata |
| Automatyczne alerty przy regresji | Slack alert < 5 min od zakończenia DAG |
| Historia trendów score | Tabela `dq_score_history` pozwala na 90-dniowy trend |
| Blokowanie pipeline'ów na krytycznych tabelach | Tabele `dq_tier=CRITICAL` zgłaszane do ręcznej decyzji |

---

## 2. Wymiary jakości i wagi

| Wymiar | Tag w OpenMetadata | Waga |
|--------|--------------------|------|
| Completeness | `quality.completeness` | 35% |
| Freshness | `quality.freshness` | 30% |
| Accuracy | `quality.accuracy` | 25% |
| Consistency | `quality.consistency` | 10% |

### Formuła

```
score_wymiaru = (liczba testów PASSED w wymiarze / wszystkie testy w wymiarze) × 100

dq_score = (completeness × 0.35)
         + (freshness    × 0.30)
         + (accuracy     × 0.25)
         + (consistency  × 0.10)
```

### Progi alertów

| Tier | Próg | Akcja |
|------|------|-------|
| OK | ≥ 80 | Brak akcji |
| WARNING | 60–79 | Slack alert do kanału #dq-alerts |
| CRITICAL | < 60 | Slack alert + oznaczenie w OpenMetadata |

---

## 3. Architektura komponentów

```
MySQL 8.0
   └── OpenMetadata Connector (już aktywny)
         └── Test Suites (per domain: sales, finance, marketing)
               ├── Test Cases: columnValuesToBeNotNull       → completeness
               ├── Test Cases: tableRowInsertedCountToBeEqual → freshness
               ├── Test Cases: columnValuesToBeBetween        → accuracy
               └── Test Cases: tableCustomSQLQuery            → consistency

scorer.py / Airflow DAG (codziennie 06:00)
   ├── GET  /api/v1/dataQuality/testCases        (wszystkie testy)
   ├── GET  /api/v1/dataQuality/testCases/{id}/testCaseResults (ostatni wynik)
   ├── Compute: score per wymiar → wagowany dq_score
   ├── PATCH /api/v1/tables/{id} (custom properties: dq_score, dq_tier, ...)
   ├── INSERT INTO dq_score_history (MySQL)
   └── Slack WebhookOperator (alerty WARNING + CRITICAL)
```

---

## 4. Test Cases — definicje per wymiar

### Completeness

Typ testDefinition: `columnValuesToBeNotNull`  
Stosować na: wszystkich kolumnach NOT NULL w schemacie tabeli  
Tag: `quality.completeness`

```json
{
  "name": "orders_customer_id_not_null",
  "entityLink": "<default.orders.customer_id>",
  "testDefinition": {"id": "<uuid>", "type": "testDefinition"},
  "parameterValues": [],
  "tags": [{"tagFQN": "quality.completeness"}]
}
```

### Freshness

Typ testDefinition: `tableRowInsertedCountToBeEqual`  
Stosować na: tabelach z kolumną timestamp (created_at, updated_at, event_date)  
Tag: `quality.freshness`

```json
{
  "name": "orders_freshness_24h",
  "entityLink": "<default.orders>",
  "parameterValues": [
    {"name": "min",          "value": "100"},
    {"name": "max",          "value": "999999"},
    {"name": "columnName",   "value": "created_at"},
    {"name": "rangeType",    "value": "DAY"},
    {"name": "rangeInterval","value": "1"}
  ],
  "tags": [{"tagFQN": "quality.freshness"}]
}
```

### Accuracy

Typ testDefinition: `columnValuesToBeBetween`  
Stosować na: kolumnach numerycznych z biznesowymi zakresami  
Tag: `quality.accuracy`

```json
{
  "name": "orders_amount_range",
  "entityLink": "<default.orders.amount>",
  "parameterValues": [
    {"name": "minValue", "value": "0"},
    {"name": "maxValue", "value": "1000000"}
  ],
  "tags": [{"tagFQN": "quality.accuracy"}]
}
```

### Consistency

Typ testDefinition: `tableCustomSQLQuery`  
Stosować na: kluczach obcych i wartościach powtarzanych między tabelami  
Tag: `quality.consistency`

```json
{
  "name": "orders_customers_referential_integrity",
  "entityLink": "<default.orders>",
  "parameterValues": [
    {
      "name": "sqlExpression",
      "value": "SELECT COUNT(*) FROM orders o LEFT JOIN customers c ON o.customer_id = c.id WHERE c.id IS NULL"
    },
    {"name": "strategy",  "value": "COUNT"},
    {"name": "threshold", "value": "0"}
  ],
  "tags": [{"tagFQN": "quality.consistency"}]
}
```

---

## 5. Custom Properties w OpenMetadata

Tworzone jednorazowo przez `setup_custom_properties.py` za pomocą:  
`PUT /api/v1/metadata/types/{tableTypeId}/customProperties`

| Property | Typ | Przykładowa wartość |
|----------|-----|---------------------|
| `dq_score` | number | `82.40` |
| `dq_score_completeness` | number | `75.00` |
| `dq_score_freshness` | number | `100.00` |
| `dq_score_accuracy` | number | `66.70` |
| `dq_score_consistency` | number | `50.00` |
| `dq_tier` | string | `WARNING` |
| `dq_score_updated` | string | `2026-05-19T06:00:00Z` |

---

## 6. Schema MySQL — historia score'ów

```sql
CREATE TABLE dq_score_history (
    id                  INT AUTO_INCREMENT PRIMARY KEY,
    table_fqn           VARCHAR(255)  NOT NULL,
    score_completeness  DECIMAL(5,2),
    score_freshness     DECIMAL(5,2),
    score_accuracy      DECIMAL(5,2),
    score_consistency   DECIMAL(5,2),
    dq_score            DECIMAL(5,2)  NOT NULL,
    dq_tier             VARCHAR(20)   NOT NULL,
    recorded_at         DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_table_fqn (table_fqn),
    INDEX idx_recorded  (recorded_at)
);
```

---

## 7. Airflow DAG — harmonogram i zależności

**DAG ID:** `dq_scoring_pipeline`  
**Schedule:** `0 6 * * *` (codziennie 06:00)  
**Retry:** 2 × 3 min

```
fetch_test_cases
      │
fetch_latest_results
      │
compute_scores
      ├── save_history
      └── patch_openmetadata
                └── build_slack_message
                          │
                    send_slack_alert
```

---

## 8. Czy używać Custom Metrics OpenMetadata?

| Mechanizm | Rola w systemie |
|-----------|-----------------|
| **Test Cases** | Źródło sygnału PASS/FAIL — silnik scoringu |
| **Custom Metrics** | Opcjonalnie: kontekst (null%, row_count) — NIE jako scoring |
| **Custom Properties** | Przechowywanie bieżącego score na asset — widoczny w katalogu |
| **MySQL dq_score_history** | Historia trendów — do dashboardu (Metabase / Grafana) |

**Decyzja:** Nie używamy Custom Metrics jako podstawy scoringu. Tests → Custom Properties → MySQL.

---

## 9. Rozwiązanie alternatywne — dbt Tests jako silnik (Podejście B)

Zamiast OpenMetadata Test Suites, testy definiowane są w `schema.yml` dbt i tagowane wymiarem jakości.  
OpenMetadata importuje wyniki przez dbt Connector.  
Scoring obliczany jest jako model SQL (`dq_scores`).

### Kiedy wybrać alternatywę

| Kryterium | OM Tests (A) | dbt Tests (B) |
|-----------|-------------|---------------|
| Wersjonowanie testów w git | ✗ | ✓ |
| Testy ad-hoc (bez dbt run) | ✓ | ✗ |
| Profiling automatyczny | ✓ (Profiler) | ✗ |
| CI/CD bramki | Wymaga API | Natywne |
| Widoczność w katalogu | Natywna | Przez connector |
| Elastyczność formuły score | Ograniczona | Pełna SQL |

**Wniosek:** Podejście A jest szybsze do wdrożenia przy istniejącym OM. Podejście B daje lepszą kontrolę wersji i CI/CD. Ewolucja A→B możliwa stopniowo.

---

## 10. Pliki projektu

```
dq/
├── setup_custom_properties.py   # jednorazowy setup OM custom properties
├── scorer.py                    # standalone runner (bez Airflow)
└── dags/
    └── dq_scoring_dag.py        # Airflow DAG

sql/
└── dq_score_history.sql         # DDL tabeli historii

docs/superpowers/specs/
└── 2026-05-19-dq-scoring-design.md
```
