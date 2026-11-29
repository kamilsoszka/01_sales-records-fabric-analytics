# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "78d6335e-ef6b-43d4-9b61-7a7480ea7596",
# META       "default_lakehouse_name": "SalesRecordsLakehouse",
# META       "default_lakehouse_workspace_id": "4e609ca2-4ac4-4f95-865c-809888b75e38",
# META       "known_lakehouses": [
# META         {
# META           "id": "78d6335e-ef6b-43d4-9b61-7a7480ea7596"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# ============================================================
# DEPLOY ENHANCED POWER BI REPORT IN MICROSOFT FABRIC
# Creates a NEW report and leaves the original report unchanged.
# ============================================================

import base64
import json
import secrets
import shutil
import time
from pathlib import Path

import requests
from notebookutils import mssparkutils

# -----------------------------
# Configuration
# -----------------------------
WORKSPACE_ID = "4e609ca2-4ac4-4f95-865c-809888b75e38"
SOURCE_REPORT_NAME = "Global Sales Performance Dashboard"
TARGET_REPORT_NAME = "Global Sales Performance Dashboard - Enhanced"
WORK_DIRECTORY = Path("/tmp/fabric_pbir_enhanced_report")
FABRIC_API_BASE = "https://api.fabric.microsoft.com/v1"
REQUEST_TIMEOUT = 120
MAX_WAIT_SECONDS = 600

# -----------------------------
# Helpers
# -----------------------------
def new_id():
    return secrets.token_hex(10)


def load_json(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def save_json(path, payload):
    path.write_text(
        json.dumps(payload, indent=2, ensure_ascii=False),
        encoding="utf-8"
    )


def replace_exact_values(value, replacements):
    if isinstance(value, dict):
        return {
            key: replace_exact_values(child, replacements)
            for key, child in value.items()
        }
    if isinstance(value, list):
        return [replace_exact_values(child, replacements) for child in value]
    if isinstance(value, str):
        return replacements.get(value, value)
    return value


def set_visual_title(payload, title):
    try:
        payload["visual"]["visualContainerObjects"]["title"][0]["properties"]["text"]["expr"]["Literal"]["Value"] = f"'{title}'"
    except (KeyError, IndexError, TypeError):
        pass


def clone_page(pages_root, source_page_id, display_name):
    page_id = new_id()
    source_directory = pages_root / source_page_id
    target_directory = pages_root / page_id
    shutil.copytree(source_directory, target_directory)

    page_path = target_directory / "page.json"
    page_payload = load_json(page_path)
    page_payload["name"] = page_id
    page_payload["displayName"] = display_name
    save_json(page_path, page_payload)

    visuals_directory = target_directory / "visuals"
    for old_visual_directory in list(visuals_directory.iterdir()):
        if not old_visual_directory.is_dir():
            continue
        visual_id = new_id()
        new_visual_directory = visuals_directory / visual_id
        old_visual_directory.rename(new_visual_directory)
        visual_path = new_visual_directory / "visual.json"
        visual_payload = load_json(visual_path)
        visual_payload["name"] = visual_id
        save_json(visual_path, visual_payload)

    return page_id, target_directory


def iter_visuals(page_directory):
    for visual_path in sorted((page_directory / "visuals").glob("*/visual.json")):
        yield visual_path, load_json(visual_path)


def get_token():
    return mssparkutils.credentials.getToken("pbi")


def raise_api_error(response):
    if response.ok:
        return
    try:
        details = json.dumps(response.json(), indent=2, ensure_ascii=False)
    except Exception:
        details = response.text
    raise RuntimeError(
        f"Fabric API failed. Status: {response.status_code}. "
        f"URL: {response.url}. Response: {details}"
    )


def wait_for_operation(session, response):
    if response.status_code in (200, 201):
        return response.json() if response.content else {}

    if response.status_code != 202:
        raise_api_error(response)

    operation_url = response.headers.get("Location")
    if not operation_url:
        raise RuntimeError("Fabric returned 202 without a Location header.")

    started = time.time()
    while time.time() - started <= MAX_WAIT_SECONDS:
        time.sleep(max(int(response.headers.get("Retry-After", "5")), 1))
        operation_response = session.get(
            operation_url,
            timeout=REQUEST_TIMEOUT
        )
        raise_api_error(operation_response)
        payload = operation_response.json()
        status = str(payload.get("status", "")).lower()

        if status == "succeeded":
            return payload
        if status in {"failed", "cancelled", "canceled"}:
            raise RuntimeError(json.dumps(payload, indent=2, ensure_ascii=False))

    raise TimeoutError("Fabric operation timed out.")


# -----------------------------
# Retrieve the LIVE PBIR definition from Fabric
# No ZIP file is required.
# -----------------------------
if WORK_DIRECTORY.exists():
    shutil.rmtree(WORK_DIRECTORY)
WORK_DIRECTORY.mkdir(parents=True)
report_root = WORK_DIRECTORY / "decoded_report"
report_root.mkdir(parents=True)

session = requests.Session()
session.headers.update(
    {
        "Authorization": f"Bearer {get_token()}",
        "Content-Type": "application/json"
    }
)

reports_url = f"{FABRIC_API_BASE}/workspaces/{WORKSPACE_ID}/reports"
reports_response = session.get(reports_url, timeout=REQUEST_TIMEOUT)
raise_api_error(reports_response)
reports = reports_response.json().get("value", [])

source_matches = [
    report for report in reports
    if str(report.get("displayName", "")).casefold()
    == SOURCE_REPORT_NAME.casefold()
]

if len(source_matches) != 1:
    raise RuntimeError(
        f"Expected exactly one source report named '{SOURCE_REPORT_NAME}', "
        f"but found {len(source_matches)}."
    )

source_report_id = source_matches[0]["id"]
get_definition_url = (
    f"{FABRIC_API_BASE}/workspaces/{WORKSPACE_ID}/reports/"
    f"{source_report_id}/getDefinition?format=PBIR"
)

definition_response = session.post(
    get_definition_url,
    timeout=REQUEST_TIMEOUT
)

if definition_response.status_code not in (200, 202):
    raise_api_error(definition_response)

if definition_response.status_code == 200:
    definition_result = definition_response.json()
else:
    operation_url = definition_response.headers.get("Location")
    if not operation_url:
        raise RuntimeError("getDefinition returned 202 without Location header.")

    started = time.time()
    definition_result = None
    while time.time() - started <= MAX_WAIT_SECONDS:
        time.sleep(max(int(definition_response.headers.get("Retry-After", "5")), 1))
        operation_response = session.get(operation_url, timeout=REQUEST_TIMEOUT)
        raise_api_error(operation_response)
        operation_payload = operation_response.json()
        operation_status = str(operation_payload.get("status", "")).lower()

        if operation_status == "succeeded":
            result_url = (
                operation_payload.get("resultUrl")
                or operation_payload.get("resourceLocation")
                or operation_response.headers.get("Location")
            )
            if result_url:
                result_response = session.get(result_url, timeout=REQUEST_TIMEOUT)
                raise_api_error(result_response)
                definition_result = result_response.json()
            elif "definition" in operation_payload:
                definition_result = operation_payload
            break

        if operation_status in {"failed", "cancelled", "canceled"}:
            raise RuntimeError(
                "getDefinition failed: "
                + json.dumps(operation_payload, indent=2, ensure_ascii=False)
            )

    if definition_result is None:
        raise TimeoutError("Timed out while retrieving the report definition.")

parts_source = definition_result.get("definition", {}).get("parts", [])
if not parts_source:
    raise RuntimeError("The source report definition contains no PBIR parts.")

for part in parts_source:
    relative_path = part.get("path")
    payload = part.get("payload")
    payload_type = part.get("payloadType")

    if not relative_path or payload is None:
        continue

    destination = report_root / relative_path
    destination.parent.mkdir(parents=True, exist_ok=True)

    if payload_type == "InlineBase64":
        padding = "=" * (-len(payload) % 4)
        destination.write_bytes(base64.b64decode(payload + padding))
    else:
        destination.write_text(str(payload), encoding="utf-8")

pages_root = report_root / "definition" / "pages"
pages_metadata_path = pages_root / "pages.json"
if not pages_metadata_path.exists():
    raise RuntimeError("PBIR pages.json was not found in the live report definition.")

pages_metadata = load_json(pages_metadata_path)

# Locate the existing development page by its display name instead of hard-coding an ID.
SOURCE_PAGE_NAME = "Executive Overview v1.2 Dev"
source_page_candidates = []
for page_path in pages_root.glob("*/page.json"):
    page_payload = load_json(page_path)
    if page_payload.get("displayName") == SOURCE_PAGE_NAME:
        source_page_candidates.append(page_path.parent.name)

if len(source_page_candidates) != 1:
    raise RuntimeError(
        f"Expected exactly one page named '{SOURCE_PAGE_NAME}', "
        f"but found {len(source_page_candidates)}."
    )

SOURCE_PAGE_ID = source_page_candidates[0]

# -----------------------------
# Create Time Intelligence page
# -----------------------------
time_page_id, time_page_directory = clone_page(
    pages_root,
    SOURCE_PAGE_ID,
    "Time Intelligence"
)

for visual_path, payload in iter_visuals(time_page_directory):
    visual_type = payload.get("visual", {}).get("visualType")
    serialized = json.dumps(payload, ensure_ascii=False)

    if visual_type == "slicer" and '"Entity": "date"' in serialized and '"Property": "year"' in serialized:
        payload = replace_exact_values(
            payload,
            {
                "date.year": "Metric Selection.Metric Selection",
                "date": "Metric Selection",
                "year": "Metric Selection",
                "2019L": "'Revenue'",
                "Year": "Metric"
            }
        )
        set_visual_title(payload, "Metric")

    if visual_type == "slicer" and "Time Comparison" in serialized:
        set_visual_title(payload, "Time Comparison")

    if visual_type == "lineChart":
        set_visual_title(payload, "Selected Metric Trend")
    elif visual_type == "clusteredBarChart" and "geography" in serialized:
        set_visual_title(payload, "Selected Metric by Region")
    elif visual_type == "clusteredBarChart" and "product_name" in serialized:
        set_visual_title(payload, "Selected Metric by Product")

    save_json(visual_path, payload)

# -----------------------------
# Create KPI Scorecard page
# -----------------------------
kpi_page_id, kpi_page_directory = clone_page(
    pages_root,
    SOURCE_PAGE_ID,
    "KPI Scorecard"
)

card_replacements = {
    "Total Revenue": ("Revenue Budget Attainment %", "Revenue Attainment"),
    "Total Profit": ("Profit Budget Attainment %", "Profit Attainment"),
    "Profit Margin %": ("Budget Profit Margin %", "Budget Margin"),
    "Revenue Budget Attainment %": ("Profit Margin Variance pp", "Margin Variance pp"),
    "Order Count": ("Revenue KPI Status", "Revenue Status")
}

for visual_path, payload in iter_visuals(kpi_page_directory):
    visual_type = payload.get("visual", {}).get("visualType")
    serialized = json.dumps(payload, ensure_ascii=False)

    if visual_type == "slicer" and "Time Comparison" in serialized:
        payload = replace_exact_values(
            payload,
            {
                "Time Comparison.Time Comparison": "date.year",
                "Time Comparison": "date",
                "Current": "2019L"
            }
        )
        set_visual_title(payload, "Year")

    if visual_type == "cardVisual":
        for old_measure, (new_measure, title) in card_replacements.items():
            if old_measure in serialized:
                payload = replace_exact_values(
                    payload,
                    {old_measure: new_measure}
                )
                set_visual_title(payload, title)
                break

    if visual_type == "lineChart":
        set_visual_title(payload, "Actual vs Budget Trend")
    elif visual_type == "clusteredBarChart" and "geography" in serialized:
        set_visual_title(payload, "Revenue by Region")
    elif visual_type == "clusteredBarChart" and "Profit Margin %" in serialized:
        payload = replace_exact_values(
            payload,
            {"Profit Margin %": "Profit Margin Variance pp"}
        )
        set_visual_title(payload, "Margin Variance by Product")
    elif visual_type == "clusteredBarChart" and "Total Profit" in serialized:
        set_visual_title(payload, "Profit by Product")
    elif visual_type == "clusteredBarChart" and "Total Revenue" in serialized:
        set_visual_title(payload, "Revenue by Product")

    save_json(visual_path, payload)

# Append both pages and make Time Intelligence active.
page_order = pages_metadata.get("pageOrder", [])
page_order.extend([time_page_id, kpi_page_id])
pages_metadata["pageOrder"] = list(dict.fromkeys(page_order))
pages_metadata["activePageName"] = time_page_id
save_json(pages_metadata_path, pages_metadata)

# Do not pass .platform when creating the copy. The API receives displayName separately.
platform_path = report_root / ".platform"
if platform_path.exists():
    platform_path.unlink()

# Validate every JSON document before deployment.
validated_json_files = 0
for json_path in report_root.rglob("*.json"):
    load_json(json_path)
    validated_json_files += 1

# -----------------------------
# Build Fabric report definition
# -----------------------------
parts = []
for file_path in sorted(report_root.rglob("*")):
    if not file_path.is_file():
        continue
    relative_path = file_path.relative_to(report_root).as_posix()
    payload = base64.b64encode(file_path.read_bytes()).decode("ascii")
    parts.append(
        {
            "path": relative_path,
            "payload": payload,
            "payloadType": "InlineBase64"
        }
    )

if not any(part["path"] == "definition.pbir" for part in parts):
    raise RuntimeError("definition.pbir is missing from the generated definition.")

# -----------------------------
# Create a NEW report in Fabric
# -----------------------------
existing_response = session.get(reports_url, timeout=REQUEST_TIMEOUT)
raise_api_error(existing_response)
existing_reports = existing_response.json().get("value", [])

if any(
    str(report.get("displayName", "")).casefold()
    == TARGET_REPORT_NAME.casefold()
    for report in existing_reports
):
    raise RuntimeError(
        f"A report named '{TARGET_REPORT_NAME}' already exists. "
        "Delete or rename that copy before running the script again."
    )

request_body = {
    "displayName": TARGET_REPORT_NAME,
    "description": (
        "Portfolio report copy with Time Intelligence and KPI Scorecard pages."
    ),
    "definition": {
        "parts": parts
    }
}

create_response = session.post(
    reports_url,
    json=request_body,
    timeout=REQUEST_TIMEOUT
)

if create_response.status_code not in (201, 202):
    raise_api_error(create_response)

operation_result = wait_for_operation(session, create_response)

print("ENHANCED REPORT CREATED")
print(f"Target report: {TARGET_REPORT_NAME}")
print(f"Added pages: Time Intelligence, KPI Scorecard")
print(f"Validated JSON files: {validated_json_files}")
print(f"Definition parts deployed: {len(parts)}")
print("Original report was not modified.")
print(json.dumps(operation_result, indent=2, ensure_ascii=False))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
