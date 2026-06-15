import re
import html
import base64
import requests
from llm import llm
from config import DATABRICKS_HOST, HEADERS
from tools.schema_tool import get_schema
from tools.execution_tool import run_job
from tools.monitor_tool import wait_for_run, get_run_error_diagnostics

FILE_PATH = "abfss://source@datalakeanshul.dfs.core.windows.net/"


def clean_code(code_str):
    # Decode any HTML-escaped entities the LLM may have emitted (e.g. &lt; -> <)
    code_str = html.unescape(code_str)

    # Extract code from markdown blocks if present
    match = re.search(r"```python\s*(.*?)\s*```", code_str, re.DOTALL)
    if match:
        return match.group(1).strip()

    match_any = re.search(r"```\s*(.*?)\s*```", code_str, re.DOTALL)
    if match_any:
        return match_any.group(1).strip()

    return code_str.strip()


def _format_response_metadata(response):
    metadata = getattr(response, "response_metadata", None)
    additional_kwargs = getattr(response, "additional_kwargs", None)
    usage_metadata = getattr(response, "usage_metadata", None)

    details = []
    if metadata:
        details.append(f"response_metadata={metadata}")
    if additional_kwargs:
        details.append(f"additional_kwargs={additional_kwargs}")
    if usage_metadata:
        details.append(f"usage_metadata={usage_metadata}")

    return "\n".join(details) if details else "No response metadata available."


def _to_str(content, response=None):
    """Normalise LLM response content to a plain string.
    Newer LangChain versions may return a list of content blocks.
    An empty list means the model refused to respond (safety filter).
    """
    if isinstance(content, list):
        if len(content) == 0:
            details = _format_response_metadata(response) if response is not None else "No raw response provided."
            raise RuntimeError(
                "LLM returned an empty response (content=[]).\n"
                "This usually means the model refused due to a safety filter, "
                "an invalid model name, or a content policy block.\n"
                "LLM response details:\n"
                f"{details}"
            )
        return "".join(
            part["text"] if isinstance(part, dict) and "text" in part else str(part)
            for part in content
        )
    return str(content)


def _invoke_llm_text(prompt, label):
    raw_response = llm.invoke(prompt)
    print(f"\n[DEBUG] {label} response type: {type(raw_response)}")
    print(f"[DEBUG] {label} .content type: {type(raw_response.content)}")
    print(f"[DEBUG] {label} .content repr: {repr(raw_response.content)[:300]}")
    return _to_str(raw_response.content, raw_response)


def upload_code_to_dbfs(code, dbfs_path):
    """Upload generated code to DBFS from the local agent process."""
    api_path = dbfs_path.replace("dbfs:", "", 1) if dbfs_path.startswith("dbfs:") else dbfs_path
    url = f"{DATABRICKS_HOST}/api/2.0/dbfs/put"
    payload = {
        "path": api_path,
        "contents": base64.b64encode(code.encode("utf-8")).decode("ascii"),
        "overwrite": True,
    }

    response = requests.post(url, json=payload, headers=HEADERS)
    response.raise_for_status()


# STEP 1: Decide ingestion strategy
def decide_strategy(schema):
    prompt = f"""
You are a data engineer.

Schema:
{schema}

Decide ingestion strategy:
- FULL LOAD
- APPEND
- INCREMENTAL MERGE

Return only strategy
"""
    raw_response = llm.invoke(prompt)
    print(raw_response.content)
    return _to_str(raw_response.content, raw_response)


# STEP 2: Generate code
def generate_code(schema, strategy):
    # Extract column names from schema for the prompt
    if isinstance(schema, dict) and "columns" in schema:
        columns = schema["columns"]
    elif isinstance(schema, list):
        columns = [col.get("name", str(col)) if isinstance(col, dict) else str(col) for col in schema]
    else:
        columns = []

    prompt = f"""
Create one Databricks PySpark notebook cell as plain Python code.

Rules:
- Return ONLY valid Python/PySpark code. No markdown, no backticks, no explanations.
- NEVER use placeholder text such as COLUMN_NAME, VALUE, TABLE_NAME, or any other stand-in token that is not a real value.
- Do NOT use angle bracket syntax of any kind in the output.
- Use the ACTUAL column names from the schema below everywhere in the code.
- All SQL strings passed to spark.sql() must be fully complete with real column names, not templates.
- The source file path will be available as the variable: file_path (already defined in the notebook scope)
- Write to a Delta table called: ingestion_output

If the strategy requires a MERGE (INCREMENTAL MERGE), you MUST use this exact DeltaTable API pattern:
    from delta.tables import DeltaTable
    deltaTable = DeltaTable.forName(spark, "ingestion_output")
    (
        deltaTable.alias("target")
        .merge(
            source_df.alias("source"),
            "target.MERGE_KEY = source.MERGE_KEY"  # replace MERGE_KEY with the actual key column
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
Note: .alias("target") on the DeltaTable object is mandatory. Without it, the merge condition cannot resolve "target.*" columns.

Schema columns: {columns}

Full Schema:
{schema}

Strategy:
{strategy}
"""
    try:
        return _invoke_llm_text(prompt, "code generation")
    except RuntimeError as first_error:
        print(f"\n[WARN] Primary code generation returned empty content. Retrying with a compact prompt.")
        print(first_error)

    fallback_prompt = f"""
Return only Python code for a Databricks PySpark notebook cell.

The code must:
- read the input path from the existing variable file_path
- load the source data into a DataFrame named source_df
- write the result to the Delta table ingestion_output
- use this ingestion strategy: {strategy}
- use only these real schema columns: {columns}

Full schema:
{schema}
"""
    return _invoke_llm_text(fallback_prompt, "fallback code generation")


# STEP 3: Run Agent
def run_agent():
    print("\n[1] Extracting schema...")
    schema = get_schema(FILE_PATH)
    print(f"Extracted Schema: {schema}")

    print("\n[2] Using AI to decide strategy...")
    strategy = decide_strategy(schema)

    print("\n[3] Generating ingestion code...")
    code = generate_code(schema, strategy)
    code = clean_code(code)

    print(f"\n[3b] Code generated. Length: {len(code)} chars")
    print("--- Generated Code Preview (first 500 chars) ---")
    print(code[:500])
    print("---")

    if not code or not code.strip():
        raise ValueError("LLM returned empty code. Cannot proceed.")

    # Save code to DBFS so the notebook reads from file instead of widget.
    # Databricks base_parameters have a size limit that can silently drop large strings.
    DBFS_READ_PATH = "dbfs:/tmp/ai_ingestion_code.py"
    upload_code_to_dbfs(code, DBFS_READ_PATH)
    print(f"Code written to DBFS: {DBFS_READ_PATH}")

    print("\n[4] Triggering Databricks ingestion job...")
    submit_result = run_job(
        notebook_path="/Shared/ai_ingestion",
        parameters={
            "code_path": DBFS_READ_PATH,   # path to code file on DBFS
            "strategy": strategy,
            "file_path": FILE_PATH
        }
    )
    run_id = submit_result["run_id"]
    print(f"Ingestion job triggered. Run ID: {run_id}")
    print("Monitoring execution...")

    completed_run = wait_for_run(run_id, timeout_seconds=600)
    state = completed_run.get("state", {})
    result_state = state.get("result_state")

    if result_state != "SUCCESS":
        error_details = get_run_error_diagnostics(run_id)
        raise RuntimeError(f"Ingestion job failed: {result_state}\nDetails:\n{error_details}")

    print("\n[5] Ingestion job completed successfully!")

    return {
        "schema": schema,
        "strategy": strategy,
        "code": code,
        "execution": completed_run
    }


if __name__ == "__main__":
    output = run_agent()
    print("\n===== RESULT =====")
    print(output)
