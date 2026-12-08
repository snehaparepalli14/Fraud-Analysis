# Prefect managed execution with GitHub

This is the selected submission target. Prefect Cloud runs the workflow on its
managed compute and keeps flow history, logs, charts and measured statistics as
artifacts. Google Cloud services and the BITS VM are not part of this route.

## Source repository

Use a private GitHub repository for the assignment. Upload the source package in
`deliverables/Group119_Prefect_Managed_Source.zip`. Extract the ZIP first: upload
its files at the repository root, not the ZIP itself. Do not upload credentials,
virtual environments, logs, report drafts or the large CSV. The managed task
fetches the public Kaggle archive and checks the exact CSV SHA-256 before use.

A private repository requires access for the Prefect Cloud GitHub App. Limit that
installation to this repository. Authorize it only after reviewing the actual
GitHub permission screen. No GitHub token is included in this project.

## Deploy

Use a Python 3.12 virtual environment:

```bash
python -m pip install -r requirements-prefect.txt
python -m pip install prefect-cloud==0.2.0
python scripts/prefect_cloud_cli.py login
python scripts/prefect_cloud_cli.py github setup
python scripts/deploy_prefect_managed.py --repo https://github.com/OWNER/REPOSITORY/tree/COMMIT
```

Pin the source to the actual commit for the final demonstration. The script
creates `fraud_analysis_flow/group119-managed-two-minute-analysis`, adds one
120-second schedule and limits overlapping deployment runs to one. New managed
workers download the public dataset; download/install time can make the first
run slower than later ones. Cloud plan quotas and runtime memory still need to
be checked in the actual workspace. Do not claim a successful deployment until
real runs finish.

## Evidence

Wait for three consecutive scheduled runs to complete, then run:

```bash
python scripts/capture_prefect_api.py
```

Capture successful built-in API responses and these Cloud pages:

- Deployment: actual ID, source commit, managed work pool, version, concurrency.
- Schedule: active two-minute interval.
- Runs: completed scheduled executions and expected/actual start times.
- Logs: ingestion, preprocessing, EDA and visualization events.
- Artifacts: six chart images, full metrics JSON, statistics, amount bands and
  feature importance. Confirm that images actually render in the Cloud UI.

Cloud artifacts retain the result payloads after a worker exits. The worker's
local `/tmp` directory is temporary and is not used as a durability claim. The
local application dashboard remains a separate view; the Prefect Cloud UI is
the managed execution dashboard. Do not relabel local screenshots as cloud.

## Finish

After the three-run demonstration, pause the managed deployment schedule in the
Cloud UI to stop further compute use. Add genuine Cloud/API screenshots to the
report, confirm individual contributions, and record the full demo video.

If testing with the earlier laptop runner, set
`PREFECT_DEPLOYMENT_NAME=group119-two-minute-analysis` for its evidence capture.
That runner proves cloud orchestration only and should be paused before the
managed demonstration.
