import requests
from config import DATABRICKS_HOST, HEADERS, CLUSTER_ID

def run_job(notebook_path, parameters):
    url = f"{DATABRICKS_HOST}/api/2.1/jobs/runs/submit"

    payload = {
        "run_name": "ingestion-job",
        "existing_cluster_id": CLUSTER_ID,
        "notebook_task": {
            "notebook_path": notebook_path,
            "base_parameters": parameters
        }
    }

    response = requests.post(url, json=payload, headers=HEADERS)
    response.raise_for_status()
    return response.json()