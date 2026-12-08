"""Same pipeline under Prefect Cloud or a self-hosted Prefect server."""
import logging
import os
import base64
import json

from prefect import flow, get_run_logger, task
from prefect.artifacts import create_markdown_artifact, create_table_artifact, create_image_artifact

from pipeline import LOGGER, Pipeline
from storage import ArtifactStore


@task(name="preprocess-and-analyze-transactions", persist_result=False)
def analyze_dataset():
    orchestration_logger = get_run_logger()

    class ForwardStageLog(logging.Handler):
        def emit(self, record):
            orchestration_logger.info(record.getMessage())

    handler = ForwardStageLog()
    LOGGER.addHandler(handler)
    LOGGER.setLevel(logging.INFO)
    try:
        if os.getenv("DOWNLOAD_PUBLIC_DATASET", "false").lower() == "true":
            from dataset_download import ensure_public_dataset
            orchestration_logger.info("Checking the public Kaggle dataset on the execution worker")
            ensure_public_dataset(os.getenv("DATASET_PATH", "data/creditcard.csv"))
        store = ArtifactStore(os.getenv("OUTPUT_DIR", "output"), os.getenv("ARTIFACT_BUCKET"))
        runner = Pipeline(os.getenv("DATASET_PATH", "data/creditcard.csv"), store, os.getenv("DATASET_GCS_URI"))
        result = runner.run("prefect_schedule")
        metrics = store.read_json(f"runs/{result['run_id']}/metrics.json")
        # Image data is stored in Prefect artifacts, so managed worker disk
        # deletion does not remove the chart. Verify rendering in Cloud UI.
        for name in metrics["charts"]:
            encoded = base64.b64encode(store.read_bytes(f"runs/{result['run_id']}/{name}")).decode("ascii")
            create_image_artifact(key="group119-" + name.removesuffix(".svg").replace("_", "-"),
                image_url="data:image/svg+xml;base64," + encoded,
                description=f"Measured chart for pipeline run {result['run_id']}")
        create_markdown_artifact(key="group119-metrics-json", markdown="```json\n" + json.dumps(metrics, indent=2) + "\n```",
            description=f"Full measured statistics, data quality and provenance for {result['run_id']}")
        create_table_artifact(key="group119-amount-bands", table=metrics["amount_bands"],
            description="Measured transaction counts and observed fraud rates for this run")
        create_table_artifact(key="group119-feature-statistics", table=[
            {"feature": name, "dtype": metrics["dtypes"][name], **stats}
            for name, stats in metrics["summary_statistics"].items()])
        create_table_artifact(key="group119-feature-importance", table=[
            {"feature": name, "importance": value} for name, value in metrics["feature_importance"].items()])
        create_markdown_artifact(key="group119-run-summary", markdown=(
            f"## Completed analysis\n\nRun: `{result['run_id']}`\n\n"
            f"Rows: **{metrics['rows_processed']:,}** | Observed fraud: **{metrics['fraud_count']:,}**\n\n"
            f"Fraud rate: **{metrics['fraud_rate_pct']:.4f}%** | Missing numeric values: **{metrics['quality']['missing_before']}**\n\n"
            f"Saved charts: **{len(metrics['charts'])}**\n\nDataset SHA-256: `{metrics['dataset_sha256']}`\n\n"
            "The six charts, full metrics JSON and summary tables are published as Prefect artifacts. "
            "Worker disk files may be temporary under managed execution. Feature importance is exploratory; it is not predictive accuracy."))
        orchestration_logger.info("Completed dataset analysis: run=%s rows=%s duration=%ss", result["run_id"], result["rows_processed"], result["duration_seconds"])
        return {"run_id": result["run_id"], "status": result["status"], "rows_processed": result["rows_processed"]}
    finally:
        LOGGER.removeHandler(handler)


@flow(name="group119-fraud-analysis", version="2.0.0", log_prints=True)
def fraud_analysis_flow():
    return analyze_dataset()


if __name__ == "__main__":
    fraud_analysis_flow.serve(name="group119-two-minute-analysis", interval=120, limit=1, pause_on_shutdown=True)
