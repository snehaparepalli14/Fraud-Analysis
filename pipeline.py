"""Reproducible preprocessing and descriptive fraud-pattern analysis for Group 119."""
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
import threading
import time
import uuid

import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.preprocessing import StandardScaler

from charts import render_all
from storage import StoreBusy

LOGGER = logging.getLogger("fraud_observatory")
REQUIRED = ["Time"] + [f"V{i}" for i in range(1, 29)] + ["Amount", "Class"]
AMOUNT_EDGES = [-np.inf, 10, 50, 200, 1000, np.inf]
AMOUNT_LABELS = ["0-10", "10-50", "50-200", "200-1000", ">1000"]


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def safe_json(value):
    """Pandas statistics can contain NaN (e.g. one-row standard deviation)."""
    if isinstance(value, dict):
        return {str(k): safe_json(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [safe_json(v) for v in value]
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, float) and not np.isfinite(value):
        return None
    return value


def validate_and_prepare(raw):
    missing = sorted(set(REQUIRED) - set(raw.columns))
    if missing:
        raise ValueError("Missing required columns: " + ", ".join(missing))
    if raw.empty:
        raise ValueError("Dataset has no records")
    df = raw[REQUIRED].copy()
    for name in REQUIRED:
        if not pd.api.types.is_numeric_dtype(df[name]):
            raise ValueError(f"{name} must be numeric; invalid text is not silently converted")
    if not df.Class.isin([0, 1]).all():
        raise ValueError("Class must contain observed 0/1 labels; labels are never imputed")
    numeric = df.to_numpy(dtype=float)
    if np.isinf(numeric).any():
        raise ValueError("Infinite numeric values are not accepted")
    if (df[["Amount", "Time"]] < 0).any().any():
        raise ValueError("Amount and Time must be non-negative")
    before = df.isna().sum().astype(int).to_dict()
    medians = {}
    for name in REQUIRED[:-1]:
        if before[name]:
            if df[name].isna().all():
                raise ValueError(f"Cannot impute {name}: every value is missing")
            median = df[name].median()
            if pd.isna(median):
                raise ValueError(f"Cannot impute {name}: every value is missing")
            medians[name] = float(median)
            df[name] = df[name].fillna(median)
    df[["Scaled_Time", "Scaled_Amount"]] = StandardScaler().fit_transform(df[["Time", "Amount"]])
    df["Amount_Band"] = pd.cut(df.Amount, AMOUNT_EDGES, labels=AMOUNT_LABELS, right=True)
    # Right-closed: 10 belongs to 0-10; 50 belongs to 10-50; no upper cutoff.
    df["Amount_Band_Code"] = df.Amount_Band.cat.codes
    one_hot = pd.get_dummies(df.Amount_Band, prefix="Amount_Band", dtype=int)
    return df, one_hot, {
        "missing_before_by_column": before,
        "missing_before": sum(before.values()),
        "missing_after": int(df[REQUIRED].isna().sum().sum()),
        "imputation_medians": medians,
        "duplicate_rows": int(raw[REQUIRED].duplicated().sum()),
        "duplicate_policy": "Retained and reported; transaction IDs are unavailable to establish duplication.",
        "normalization": {name: {"mean": float(df[name].mean()), "population_std": float(df[name].std(ddof=0))} for name in ["Scaled_Time", "Scaled_Amount"]},
    }


class PipelineBusy(Exception):
    pass


class PipelineFailed(Exception):
    def __init__(self, record):
        self.record = record
        super().__init__(record["error"])


class Pipeline:
    def __init__(self, dataset_path, store, dataset_gcs_uri=None):
        self.dataset_path = Path(dataset_path)
        self.dataset_gcs_uri = dataset_gcs_uri
        self.store = store
        self.lock = threading.Lock()

    def dataset(self):
        if self.dataset_gcs_uri and not self.dataset_path.exists():
            from google.cloud import storage
            if not self.dataset_gcs_uri.startswith("gs://"):
                raise ValueError("DATASET_GCS_URI must start with gs://")
            bucket, _, key = self.dataset_gcs_uri[5:].partition("/")
            if not bucket or not key:
                raise ValueError("DATASET_GCS_URI must include a bucket and object")
            self.dataset_path.parent.mkdir(parents=True, exist_ok=True)
            temporary = self.dataset_path.with_suffix(".download")
            storage.Client().bucket(bucket).blob(key).download_to_filename(str(temporary))
            os.replace(temporary, self.dataset_path)
        if not self.dataset_path.is_file():
            raise FileNotFoundError("Dataset unavailable. Place creditcard.csv in data/ or configure DATASET_GCS_URI.")
        return self.dataset_path

    def run(self, trigger="manual", scheduler_job=None, scheduled_time=None):
        if not self.lock.acquire(blocking=False):
            raise PipelineBusy("A pipeline run is already in progress")
        try:
            with self.store.execution_guard():
                if scheduler_job and scheduled_time:
                    previous = self.store.scheduled_result(scheduler_job, scheduled_time)
                    if previous:
                        return {**previous, "duplicate_delivery": True}
                return self._execute(trigger, scheduler_job, scheduled_time)
        except StoreBusy as exc:
            raise PipelineBusy(str(exc)) from exc
        finally:
            self.lock.release()

    def _execute(self, trigger, scheduler_job, scheduled_time):
        run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:10]
        start = time.perf_counter()
        record = {"run_id": run_id, "started_at": utc_now(), "status": "RUNNING", "trigger": trigger, "events": []}
        if scheduler_job and scheduled_time:
            record.update(scheduler_job=scheduler_job, scheduled_time=scheduled_time)

        def event(stage, message, **details):
            item = {"timestamp": utc_now(), "stage": stage, "message": message, **safe_json(details)}
            record["events"].append(item)
            LOGGER.info(json.dumps({"run_id": run_id, **item}, allow_nan=False))

        @contextmanager
        def stage(name):
            begin = time.perf_counter()
            event(name, "started")
            yield
            event(name, "completed", duration_seconds=round(time.perf_counter()-begin, 4))

        try:
            with stage("ingestion"):
                path = self.dataset()
                with path.open("rb") as stream:
                    digest = hashlib.file_digest(stream, "sha256").hexdigest()
                raw = pd.read_csv(path)
                event("ingestion", "dataset_loaded", rows=len(raw), columns=len(raw.columns), sha256=digest)
            with stage("preprocessing"):
                df, encoded, quality = validate_and_prepare(raw)
                event("preprocessing", "quality_checked", **quality)
            with stage("eda"):
                numeric = df[REQUIRED].corr()["Class"].drop("Class").dropna()
                ordered = numeric.reindex(numeric.abs().sort_values(ascending=False).index)
                correlations = ordered.head(10).round(6).to_dict()
                amount_bands = []
                for label in AMOUNT_LABELS:
                    group = df[df.Amount_Band == label]
                    amount_bands.append({"band": label, "transactions": len(group), "fraud_count": int(group.Class.sum()), "fraud_rate_pct": float(group.Class.mean()*100) if len(group) else None})
                sample = pd.concat([group.sample(n=min(len(group), 5000 if cls == 0 else 2000), random_state=119) for cls, group in df.groupby("Class")])
                features = [f"V{i}" for i in range(1, 29)] + ["Scaled_Time", "Scaled_Amount"]
                importance = {}
                if sample.Class.nunique() == 2:
                    model = RandomForestClassifier(n_estimators=50, random_state=119, n_jobs=1, class_weight="balanced", max_depth=10)
                    model.fit(sample[features], sample.Class)
                    importance = pd.Series(model.feature_importances_, index=features).sort_values(ascending=False).head(10).round(6).to_dict()
                event("eda", "analysis_computed", model_sample_rows=len(sample), top_features=importance)
                metrics = safe_json({
                    "run_id": run_id, "dataset_source": "https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud",
                    "dataset_sha256": digest, "rows_processed": len(raw), "source_columns": len(raw.columns),
                    "fraud_count": int(df.Class.sum()), "fraud_rate_pct": float(df.Class.mean()*100),
                    "dtypes": raw.dtypes.astype(str).to_dict(), "summary_statistics": raw[REQUIRED].describe().to_dict(),
                    "quality": quality, "amount_bands": amount_bands,
                    "encoding": {"method": "one-hot and ordinal", "columns": list(encoded.columns), "one_hot_totals": encoded.sum().astype(int).to_dict(), "band_boundaries": "[0,10], (10,50], (50,200], (200,1000], (1000,infinity)"},
                    "correlation_with_class": correlations, "feature_importance": importance,
                    "importance_method": "Random Forest mean decrease in impurity; seed 119; at most 5000 legitimate and 2000 fraud records. Exploratory only; not out-of-sample accuracy or calibrated risk scores.",
                    "model_sample_rows": len(sample), "charts": [],
                })
            with stage("visualization"):
                for name, content in render_all(df, importance, amount_bands, correlations, run_id).items():
                    self.store.write_bytes(f"runs/{run_id}/{name}", content, "image/svg+xml")
                    metrics["charts"].append(name)
                self.store.write_json(f"runs/{run_id}/metrics.json", metrics)
                event("visualization", "artifacts_saved", chart_count=len(metrics["charts"]))
            record["status"] = "SUCCESS"
            record["rows_processed"] = len(raw)
        except Exception as exc:
            record["status"] = "FAILED"
            record["error"] = str(exc)
            event("failure", "pipeline_failed", error_type=type(exc).__name__, error=str(exc))
        finally:
            record["finished_at"] = utc_now()
            record["duration_seconds"] = round(time.perf_counter()-start, 4)
            # The cloud execution guard stays held through this state update.
            self.store.save_run(record)
        if record["status"] == "FAILED":
            raise PipelineFailed(record)
        return record
