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

import base64
import copy
import json
import time
import notebookutils
import requests

APPLY_CHANGES = False
REPORT_NAME = "Global Sales Performance Dashboard"
API_BASE = "https://api.fabric.microsoft.com/v1"
TIMEOUT_SECONDS = 120
MAX_WAIT_SECONDS = 600

WORKSPACE_ID = notebookutils.runtime.context.get("currentWorkspaceId")
if not WORKSPACE_ID:
    raise RuntimeError("Could not resolve currentWorkspaceId from Fabric runtime context.")


def get_headers() -> dict[str, str]:
    token = notebookutils.credentials.getToken("pbi")
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


def wait_for_operation(response: requests.Response, expect_result: bool) -> dict | None:
    if response.status_code == 200:
        return response.json() if expect_result and response.text else None
    if response.status_code != 202:
        raise RuntimeError(f"Fabric API failed ({response.status_code}): {response.text}")

    location = response.headers.get("Location")
    if not location:
        raise RuntimeError("Async operation returned 202 without Location header.")

    deadline = time.time() + MAX_WAIT_SECONDS
    while time.time() < deadline:
        time.sleep(max(1, int(response.headers.get("Retry-After", "2"))))
        poll = requests.get(location, headers=get_headers(), timeout=TIMEOUT_SECONDS)
        poll.raise_for_status()
        status_payload = poll.json()
        status = status_payload.get("status")
        if status == "Succeeded":
            if not expect_result:
                return None
            result_resp = requests.get(
                f"{location}/result", headers=get_headers(), timeout=TIMEOUT_SECONDS
            )
            result_resp.raise_for_status()
            return result_resp.json()
        if status in {"Failed", "Cancelled"}:
            raise RuntimeError(f"Fabric operation {status}: {status_payload}")
    raise TimeoutError("Timed out waiting for Fabric REST API operation.")


def find_report_id(workspace_id: str, report_name: str) -> str:
    resp = requests.get(
        f"{API_BASE}/workspaces/{workspace_id}/items",
        headers=get_headers(),
        timeout=TIMEOUT_SECONDS,
    )
    resp.raise_for_status()
    for item in resp.json().get("value", []):
        if item.get("displayName") == report_name and item.get("type") == "Report":
            return str(item["id"])
    raise LookupError(f"Report '{report_name}' not found in workspace {workspace_id}.")


def get_report_definition(workspace_id: str, report_id: str) -> list[dict]:
    resp = requests.post(
        f"{API_BASE}/workspaces/{workspace_id}/reports/{report_id}/getDefinition",
        headers=get_headers(),
        timeout=TIMEOUT_SECONDS,
    )
    payload = wait_for_operation(resp, expect_result=True) or {}
    return payload.get("definition", {}).get("parts", [])


def decode_parts(parts: list[dict]) -> dict[str, str]:
    return {
        part["path"]: base64.b64decode(part["payload"]).decode("utf-8")
        for part in parts
        if part.get("payloadType") == "InlineBase64"
    }


def encode_parts(original_parts: list[dict], modified_texts: dict[str, str]) -> dict:
    updated_parts = []
    for part in original_parts:
        path = part["path"]
        if path in modified_texts:
            encoded = base64.b64encode(modified_texts[path].encode("utf-8")).decode("utf-8")
            updated_parts.append({"path": path, "payload": encoded, "payloadType": "InlineBase64"})
        else:
            updated_parts.append(copy.deepcopy(part))
    return {"definition": {"parts": updated_parts}}


report_id = find_report_id(WORKSPACE_ID, REPORT_NAME)
original_parts = get_report_definition(WORKSPACE_ID, report_id)
decoded = decode_parts(original_parts)
rollback_request_body = {"definition": {"parts": copy.deepcopy(original_parts)}}

pages_meta = json.loads(decoded["definition/pages/pages.json"])
print(f"Report: {REPORT_NAME} ({report_id})")
print(f"Pages: {pages_meta.get('pageOrder')} | Active: {pages_meta.get('activePageName')}")

modified_texts: dict[str, str] = {}
for path, content in decoded.items():
    if path.endswith("/visual.json") and "month_start_date" in content:
        updated = content.replace('"Property": "month_start_date"', '"Property": "year_month"')
        updated = updated.replace("date.month_start_date", "date.year_month")
        modified_texts[path] = updated

if APPLY_CHANGES and modified_texts:
    update_body = encode_parts(original_parts, modified_texts)
    resp = requests.post(
        f"{API_BASE}/workspaces/{WORKSPACE_ID}/reports/{report_id}/updateDefinition",
        headers=get_headers(),
        json=update_body,
        timeout=TIMEOUT_SECONDS,
    )
    wait_for_operation(resp, expect_result=False)
    verified = decode_parts(get_report_definition(WORKSPACE_ID, report_id))
    remaining = [p for p, txt in verified.items() if "month_start_date" in txt]
    if remaining:
        raise RuntimeError(f"Post-update verification failed; stale refs in {remaining}")
    print(f"Updated and verified {len(modified_texts)} PBIR files. Rollback payload ready in memory.")
else:
    print(f"Dry run complete. Stale PBIR paths needing update: {list(modified_texts.keys())}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
