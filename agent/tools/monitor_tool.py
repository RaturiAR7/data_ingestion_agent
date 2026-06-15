import time
import requests
from config import DATABRICKS_HOST, HEADERS

def cancel_run(run_id):
    url = f"{DATABRICKS_HOST}/api/2.1/jobs/runs/cancel"
    payload = {"run_id": run_id}
    print(f"Cancelling job run {run_id} in Databricks...")
    res = requests.post(url, json=payload, headers=HEADERS)
    res.raise_for_status()
    print(f"Cancel request submitted successfully.")


def get_run_error_diagnostics(run_id):
    """
    Fetches detailed traceback or error message for a failed run.
    """
    url = f"{DATABRICKS_HOST}/api/2.1/jobs/runs/get-output?run_id={run_id}"
    try:
        response = requests.get(url, headers=HEADERS)
        response.raise_for_status()
        data = response.json()

        error_msg = data.get("error")
        error_trace = data.get("error_trace")

        diagnostics = []
        if error_msg:
            diagnostics.append(f"Error Message: {error_msg}")
        if error_trace:
            diagnostics.append(f"Traceback:\n{error_trace}")

        if not diagnostics:
            # Fallback to metadata state message if get-output has nothing
            run_url = f"{DATABRICKS_HOST}/api/2.1/jobs/runs/get?run_id={run_id}"
            run_res = requests.get(run_url, headers=HEADERS).json()
            state_msg = run_res.get("state", {}).get("state_message", "No error details available.")
            diagnostics.append(f"State Message: {state_msg}")

        return "\n".join(diagnostics)
    except Exception as e:
        return f"Could not retrieve error details from Databricks: {e}"


def wait_for_run(run_id, timeout_seconds=600):
    url = f"{DATABRICKS_HOST}/api/2.1/jobs/runs/get?run_id={run_id}"
    start_time = time.time()

    while True:
        res = requests.get(url, headers=HEADERS).json()

        state = res["state"]["life_cycle_state"]
        result = res["state"].get("result_state")

        print(f"[STATE] {state} | {result}")

        if state in ["TERMINATED", "SKIPPED", "INTERNAL_ERROR"]:
            return res

        if time.time() - start_time > timeout_seconds:
            print(f"Timeout of {timeout_seconds}s reached for run {run_id}. Triggering cancellation...")
            try:
                cancel_run(run_id)
            except Exception as e:
                print(f"Failed to cancel run {run_id}: {e}")
            raise TimeoutError(f"Databricks run {run_id} timed out after {timeout_seconds} seconds.")

        time.sleep(5)