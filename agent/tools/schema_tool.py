import ast
import json

import requests
from config import DATABRICKS_HOST, HEADERS, CLUSTER_ID
from tools.monitor_tool import wait_for_run, get_run_error_diagnostics


def _parse_notebook_result(result):
    if result is None:
        return None

    for parser in (json.loads, ast.literal_eval):
        try:
            return parser(result)
        except (ValueError, SyntaxError, TypeError):
            pass

    return result


def get_schema(file_path):
    url = f"{DATABRICKS_HOST}/api/2.1/jobs/runs/submit"

    payload = {
        "run_name": "schema-job",
        "existing_cluster_id": CLUSTER_ID,
        "notebook_task": {
            "notebook_path": "/Shared/get_schema",
            "base_parameters": {
                "file_path": file_path
            }
        }
    }

    submit_response = requests.post(url, json=payload, headers=HEADERS)
     # raise_for_status() ensures that if Databricks returns an error, raise an exception
    submit_response.raise_for_status()

    submitted_run = submit_response.json()
    run_id = submitted_run["run_id"]

    completed_run = wait_for_run(run_id)
    state = completed_run.get("state", {})

    if state.get("result_state") != "SUCCESS":
        error_details = get_run_error_diagnostics(run_id)
        raise RuntimeError(f"Schema job failed: {state.get('result_state', 'UNKNOWN')}\nDetails:\n{error_details}")

    output_url = f"{DATABRICKS_HOST}/api/2.1/jobs/runs/get-output?run_id={run_id}"
    output_response = requests.get(output_url, headers=HEADERS)
    output_response.raise_for_status()

    output = output_response.json()
    notebook_output = output.get("notebook_output", {})

    return _parse_notebook_result(notebook_output.get("result"))
