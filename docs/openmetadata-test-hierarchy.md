# Hierarchia testów w OpenMetadata — jak to działa

## Mapa pojęć

```
TestDefinition          ← wbudowany szablon testu (ROM, nie tworzysz)
      │
      │  instancjonuje
      ▼
  TestCase              ← konkretny test na tabeli/kolumnie (tworzysz przez API/UI)
      │  należy do
      ▼
  TestSuite             ← kontener testów, powiązany z tabelą (tworzysz przez API/UI)
      │  wykonuje
      ▼
IngestionPipeline       ← silnik uruchamiający suite (tworzony automatycznie przez OM)
      │  produkuje
      ▼
TestCaseResult          ← wynik jednego uruchomienia (Success / Failed / Aborted)
```

---

## Warstwa 1 — TestDefinition (szablon)

TestDefinitions to **gotowe typy testów wbudowane w OpenMetadata**. Nie tworzy się ich —
istnieją w systemie od razu po instalacji. Definiują:
- co sprawdzają (null check, zakres, regex, custom SQL…)
- jakie parametry przyjmują (minValue, maxValue, regex…)
- na jakim typie encji działają (column, table)

```
GET /api/v1/dataQuality/testDefinitions
```

Przykładowe definicje:

| Nazwa | Typ encji | Parametry | Co sprawdza |
|---|---|---|---|
| `columnValuesToBeNotNull` | column | — | brak NULL |
| `columnValuesToBeUnique` | column | — | brak duplikatów |
| `columnValuesToBeBetween` | column | minValue, maxValue | zakres numeryczny |
| `columnValuesToMatchRegex` | column | regex | format (email, NIP…) |
| `columnValuesToBeInSet` | column | allowedValues | słownik wartości |
| `columnValueLengthsToBeBetween` | column | minLength, maxLength | długość stringa |
| `tableRowCountToBeBetween` | table | minValue, maxValue | liczba wierszy |
| `tableRowInsertedCountToBeEqual` | table | columnName, rangeType, rangeInterval, min, max | świeżość (nowe wiersze w oknie) |
| `tableCustomSQLQuery` | table | sqlExpression, strategy, threshold | dowolna logika SQL |

TestDefinition przechowuje **tylko schemat** — nie ma żadnych danych o konkretnych
tabelach ani wynikach. To czysty szablon.

---

## Warstwa 2 — TestSuite (kontener)

TestSuite grupuje TestCases i jest **punktem wejścia do uruchamiania testów**.
OpenMetadata rozróżnia dwa rodzaje:

### Executable TestSuite

Powiązany z **jedną konkretną tabelą** (relacja 1:1). To jest standardowy przypadek
użycia — każda tabela ma własny suite.

```json
POST /api/v1/dataQuality/testSuites
{
  "name": "mysql_service_mydb_orders_suite",
  "executableEntityReference": {
    "id":   "<uuid tabeli orders>",
    "type": "table"
  }
}
```

Właściwości:
- Posiada własny **IngestionPipeline** — OM tworzy go automatycznie przy pierwszym uruchomieniu
- Można go triggerować przez API: `POST /testSuites/{id}/triggerPipeline`
- Widoczny w UI w zakładce "Data Quality" każdej tabeli

### Logical TestSuite

Grupuje TestCases **z wielu tabel** — służy do przeglądania i raportowania,
nie do uruchamiania. Używany np. żeby mieć widok "wszystkie testy domeny sprzedaż"
bez względu na to, do której tabeli należą.

```json
POST /api/v1/dataQuality/testSuites
{
  "name": "domain_sales_quality_view"
  // brak executableEntityReference = logical suite
}
```

Logical suite nie ma własnego pipeline'u — nie triggerujesz go bezpośrednio.
Test Cases w nim należą jednocześnie do swoich executable suites i są stamtąd uruchamiane.

---

## Warstwa 3 — TestCase (instancja)

TestCase to **konkretna reguła jakości** — połączenie definicji, parametrów i entityLink.
Jeden TestCase odpowiada jednemu sprawdzeniu na jednej tabeli lub kolumnie.

```
TestDefinition: columnValuesToBeBetween
       +
entityLink:     <mysql_service.mydb.orders.amount>
       +
params:         minValue=0, maxValue=1000000
       +
tags:           quality.accuracy
       =
TestCase: orders_amount_range
```

```json
POST /api/v1/dataQuality/testCases
{
  "name":        "orders_amount_range",
  "entityLink":  "<mysql_service.mydb.orders.amount>",
  "testDefinition": { "id": "<uuid>", "type": "testDefinition" },
  "testSuite":      { "id": "<suite uuid>", "type": "testSuite" },
  "parameterValues": [
    { "name": "minValue", "value": "0" },
    { "name": "maxValue", "value": "1000000" }
  ],
  "tags": [{ "tagFQN": "quality.accuracy" }]
}
```

### Format entityLink

entityLink identyfikuje co testujemy. Format zależy od poziomu:

```
Tabela:   <service.database.schema.table>
Kolumna:  <service.database.schema.table.column>

Przykłady (MySQL):
  <mysql_service.mydb.orders>              ← test table-level
  <mysql_service.mydb.orders.customer_id>  ← test column-level
```

Segment `schema` w MySQL często jest tożsamy z `database` — zależy od konfiguracji
connectora w OM. Sprawdź FQN tabeli przez:
```
GET /api/v1/tables/name/{fqn}  → pole "fullyQualifiedName"
```

### TestCase należy do wielu suites?

Nie — jeden TestCase ma **jeden primary TestSuite** (executable).
Może być jednak przypisany do logical suite jako widok.
W praktyce: jeden TestCase = jedna tabela/kolumna = jeden executable suite.

---

## Warstwa 4 — IngestionPipeline (silnik)

IngestionPipeline typu `TestSuite` to **mechanizm wykonawczy**. OpenMetadata tworzy go
automatycznie dla każdego executable TestSuite przy pierwszym triggerze.

Możesz go:
- triggerować natychmiast: `POST /testSuites/{id}/triggerPipeline`
- ustawić harmonogram w UI (cron) niezależnie od Airflow
- podejrzeć status ostatniego uruchomienia: `GET /ingestionPipelines?service=...`

W naszym setupie **Airflow jest orchestratorem** — nie używamy harmonogramu OM,
tylko triggerujemy pipeline przez API z DAG-a.

---

## Warstwa 5 — TestCaseResult (wynik)

Każde uruchomienie TestCase produkuje TestCaseResult:

```json
{
  "testCaseStatus": "Success",      // Success | Failed | Aborted
  "timestamp":      1747641600000,  // epoch milliseconds — ważne dla sensora
  "result":         "Found 0 null values",
  "testResultValue": [
    { "name": "nullCount", "value": "0" }
  ]
}
```

Wyniki są przechowywane jako **time-series** — możesz pobrać historię:

```
GET /api/v1/dataQuality/testCases/{id}/testCaseResults
    ?limit=30          ← ostatnie 30 wyników
    &startTs=<epoch>   ← od kiedy
    &endTs=<epoch>     ← do kiedy
```

---

## Jak wyniki propagują się do tabeli w katalogu

```
TestCaseResult (Success/Failed)
       │
       │  agreguje per TestSuite
       ▼
TestSuite.summary
  { success: 8, failed: 2, total: 10 }
       │
       │  wyświetla w UI
       ▼
Table asset → zakładka "Data Quality" → pasek z % passed
```

OM wyświetla w UI "quality badge" na tabeli na podstawie sumy wyników w suite.
To jest **natywny score OM** (procent passed) — niezależny od naszego wagowanego score.

Nasz scorer (`scorer.py`) oblicza własny wagowany score i zapisuje go
jako Custom Property `dq_score` — to jest dodatkowa wartość obok natywnego badge'a OM.

---

## Pełny cykl życia testu — krok po kroku

```
1. SETUP (raz)
   setup_custom_properties.py
   → dodaje pola dq_score* do typu encji "table"

2. DEFINICJA (raz per tabela, powtarzalnie przy zmianach schematu)
   ensure_test_infrastructure (Airflow task)
   → GET /tables/name/{fqn}          — pobiera metadane tabeli
   → POST /dataQuality/testSuites    — tworzy executable suite
   → GET /dataQuality/testCases      — sprawdza co już istnieje
   → POST /dataQuality/testCases     — tworzy brakujące test cases

3. WYKONANIE (codziennie)
   trigger_test_suites (Airflow task)
   → POST /testSuites/{id}/triggerPipeline
   → OM uruchamia testy w tle (silnik OM, nie Airflow)
   → każdy TestCase odpytuje MySQL i produkuje TestCaseResult

4. OCZEKIWANIE
   wait_for_fresh_results (PythonSensor)
   → GET /testCases/{id}/testCaseResults?limit=1
   → porównuje result.timestamp z triggered_at_ms
   → przepuszcza gdy wszystkie wyniki są świeższe niż trigger

5. SCORING
   compute_scores (Airflow task)
   → agreguje wyniki per wymiar (completeness/freshness/accuracy/consistency)
   → liczy wagowany dq_score

6. PUBLIKACJA
   patch_openmetadata
   → PATCH /tables/{id} — zapisuje dq_score jako Custom Property
   save_history
   → INSERT INTO dq_score_history (MySQL)
   send_slack_alert
   → alert jeśli tier = WARNING lub CRITICAL
```

---

## Diagram relacji encji

```
TestDefinition ──────────────────────────────────┐
(wbudowany, N sztuk)                             │
                                                  │ instancjonuje
                                          ┌───────▼───────┐
                          ┌───────────────│   TestCase    │───────────────────┐
                          │               │  name         │                   │
                          │               │  entityLink   │                   │
                          │               │  paramValues  │                   │
                          │               │  tags         │                   │
                          │               └───────┬───────┘                   │
                          │ należy do             │ należy do                 │
                          ▼                       ▼                           │
              ┌─────────────────────┐   ┌─────────────────────┐              │
              │  Executable         │   │  Logical            │              │
              │  TestSuite          │   │  TestSuite          │              │
              │  (1:1 z tabelą)     │   │  (widok multi-tabel)│              │
              └──────────┬──────────┘   └─────────────────────┘              │
                         │ uruchamia                                          │
                         ▼                                                    │
              ┌─────────────────────┐                                        │
              │  IngestionPipeline  │                                        │
              │  type=TestSuite     │                                        │
              └──────────┬──────────┘                                        │
                         │ produkuje                                          │
                         ▼                                                    │
              ┌─────────────────────┐                                        │
              │  TestCaseResult     │◄───────────────────────────────────────┘
              │  status (S/F/A)     │
              │  timestamp (ms)     │
              │  result value       │
              └──────────┬──────────┘
                         │ agreguje
                         ▼
              ┌─────────────────────┐
              │  Table (asset)      │
              │  + Custom Property  │
              │    dq_score: 82.4   │
              └─────────────────────┘
```

---

## Najczęstsze błędy i jak ich unikać

| Błąd | Przyczyna | Rozwiązanie |
|---|---|---|
| 404 przy tworzeniu TestCase | Zły FQN w entityLink | Sprawdź FQN przez `GET /tables/name/{fqn}` |
| 409 przy tworzeniu TestSuite | Suite już istnieje | Pobierz istniejący przez `GET /testSuites/name/{name}` |
| Sensor czeka w nieskończoność | Trigger nie wystartował pipeline'u | Sprawdź `/ingestionPipelines` — może brak connectora do MySQL |
| Wynik zawsze `Aborted` | OM nie może się połączyć z MySQL | Sprawdź service connection w OM UI |
| TestCase stworzony bez tagu | Brakujący tag wymiaru | Dodaj `tags: [{tagFQN: "quality.completeness"}]` — scorer go pominie bez tagu |
| Score = 0 mimo PASS | entityLink wskazuje kolumnę, FQN tabeli nie matchuje | Sprawdź logikę wyciągania FQN z entityLink w `compute_scores` |
