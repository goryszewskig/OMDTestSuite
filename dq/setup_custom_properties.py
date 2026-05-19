"""
Uruchom RAZ podczas onboardingu.
Tworzy Custom Properties na typie encji "table" w OpenMetadata
tak, żeby każda tabela mogła przechowywać score jakości danych.
"""
import sys
import requests

OM_URL   = "http://localhost:8585/api/v1"
OM_TOKEN = "REPLACE_ME"

HEADERS = {
    "Authorization": f"Bearer {OM_TOKEN}",
    "Content-Type":  "application/json",
}

CUSTOM_PROPERTIES = [
    ("dq_score",              "number", "Zagregowany DQ score (0-100)"),
    ("dq_score_completeness", "number", "Score wymiaru Completeness (0-100)"),
    ("dq_score_freshness",    "number", "Score wymiaru Freshness (0-100)"),
    ("dq_score_accuracy",     "number", "Score wymiaru Accuracy (0-100)"),
    ("dq_score_consistency",  "number", "Score wymiaru Consistency (0-100)"),
    ("dq_tier",               "string", "OK | WARNING | CRITICAL"),
    ("dq_score_updated",      "string", "ISO timestamp ostatniej aktualizacji"),
]


def get_type_id(name: str) -> str:
    r = requests.get(f"{OM_URL}/metadata/types/name/{name}", headers=HEADERS)
    r.raise_for_status()
    return r.json()["id"]


def main():
    table_type_id = get_type_id("table")
    type_ids = {
        "number": get_type_id("number"),
        "string": get_type_id("string"),
    }

    for prop_name, ptype, description in CUSTOM_PROPERTIES:
        payload = {
            "name":        prop_name,
            "description": description,
            "propertyType": {
                "id":   type_ids[ptype],
                "type": "type",
            },
        }
        r = requests.put(
            f"{OM_URL}/metadata/types/{table_type_id}/customProperties",
            headers=HEADERS,
            json=payload,
        )
        if r.status_code in (200, 201):
            print(f"✓ {prop_name}")
        elif r.status_code == 409:
            print(f"  already exists: {prop_name}")
        else:
            print(f"✗ {prop_name}: {r.status_code} {r.text}", file=sys.stderr)


if __name__ == "__main__":
    main()
