import boto3, time, os

glue = boto3.client("glue")
JOB_NAME = os.environ.get("GLUE_JOB_NAME", "batch-etl-jsonl-to-iceberg")
COOLDOWN_SECONDS = int(os.environ.get("COOLDOWN_SECONDS", "300"))


def lambda_handler(event, context):
    print(f"Triggered by: {event.get('source', event.get('Records', [{}])[0].get('eventSource', 'manual'))}")
    try:
        runs = glue.get_job_runs(JobName=JOB_NAME, MaxResults=1)
        if runs["JobRuns"]:
            latest = runs["JobRuns"][0]
            status = latest["JobRunState"]
            if status in ("STARTING", "RUNNING", "STOPPING"):
                print(f"Job is {status}, skipping")
                return {"triggered": False, "reason": f"job_{status.lower()}"}
            elapsed = time.time() - latest["StartedOn"].timestamp()
            if elapsed < COOLDOWN_SECONDS:
                print(f"Cooldown: {int(COOLDOWN_SECONDS - elapsed)}s remaining")
                return {"triggered": False, "reason": "cooldown"}
    except Exception as e:
        print(f"Check failed: {e}")

    try:
        resp = glue.start_job_run(JobName=JOB_NAME)
        print(f"Started: {resp['JobRunId']}")
        return {"triggered": True, "jobRunId": resp["JobRunId"]}
    except glue.exceptions.ConcurrentRunsExceededException:
        return {"triggered": False, "reason": "concurrent_limit"}
    except Exception as e:
        print(f"Start failed: {e}")
        return {"triggered": False, "reason": str(e)}
