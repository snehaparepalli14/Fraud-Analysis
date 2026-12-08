"""Run artifacts on disk, with optional durable Google Cloud Storage backing."""
import json
import os
from contextlib import contextmanager
import time
import uuid
from pathlib import Path
from threading import RLock


class StoreBusy(Exception):
    pass


class ArtifactStore:
    def __init__(self, root, bucket_name=None):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.bucket_name = bucket_name
        self._bucket = None
        self.lock = RLock()

    @property
    def bucket(self):
        if self._bucket is None:
            from google.cloud import storage
            self._bucket = storage.Client().bucket(self.bucket_name)
        return self._bucket

    def path(self, name):
        target = (self.root / name).resolve()
        if not target.is_relative_to(self.root.resolve()):
            raise ValueError("Artifact path is outside the output directory")
        return target

    def write_bytes(self, name, content, content_type):
        path = self.path(name)
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix(path.suffix + ".tmp")
        temporary.write_bytes(content)
        os.replace(temporary, path)
        if self.bucket_name:
            self.bucket.blob("artifacts/" + name).upload_from_string(content, content_type=content_type)

    def read_bytes(self, name):
        if self.bucket_name:
            # Cloud state is authoritative across restarts and different instances.
            return self.bucket.blob("artifacts/" + name).download_as_bytes()
        return self.path(name).read_bytes()

    def write_json(self, name, value):
        content = json.dumps(value, indent=2, allow_nan=False).encode()
        self.write_bytes(name, content, "application/json")

    def read_json(self, name, default=None):
        try:
            return json.loads(self.read_bytes(name))
        except FileNotFoundError:
            return default
        except Exception as exc:
            # Only a genuine missing object is an empty state; never hide outages.
            if self.bucket_name and getattr(exc, "code", None) == 404:
                return default
            raise

    def state(self):
        return self.read_json("state.json", {"recent_runs": [], "latest_successful_run_id": None})

    @contextmanager
    def execution_guard(self):
        """One writer across Cloud Run instances, including overlapping revisions.

        Never expire an active lease automatically: a paused worker could resume
        after expiry. A crashed worker leaves a lock that must be inspected and
        removed explicitly after confirming that the request has ended.
        """
        if not self.bucket_name:
            # Prefect runner and dashboard are separate processes on the VM.
            # OS locks are released on a process crash without a stale file lease.
            with self.path(".execution.lock").open("a+b") as handle:
                handle.seek(0, 2)
                if handle.tell() == 0:
                    handle.write(b"0")
                    handle.flush()
                handle.seek(0)
                try:
                    if os.name == "nt":
                        import msvcrt
                        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                    else:
                        import fcntl
                        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError as exc:
                    raise StoreBusy("Another process is running the pipeline") from exc
                try:
                    yield
                finally:
                    handle.seek(0)
                    if os.name == "nt":
                        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                    else:
                        fcntl.flock(handle, fcntl.LOCK_UN)
            return
        from google.api_core.exceptions import PreconditionFailed
        lease = self.bucket.blob("artifacts/execution-lock.json")
        try:
            lease.upload_from_string(json.dumps({"owner": uuid.uuid4().hex,
                "created_unix": time.time(), "revision": os.getenv("K_REVISION")}),
                content_type="application/json", if_generation_match=0)
        except PreconditionFailed as exc:
            raise StoreBusy("Another cloud run holds the execution lock; inspect it if no request is active") from exc
        generation = lease.generation
        try:
            yield
        finally:
            lease.delete(if_generation_match=generation)

    def scheduled_result(self, job, scheduled_time):
        for record in self.state()["recent_runs"]:
            if record.get("scheduler_job") == job and record.get("scheduled_time") == scheduled_time and record["status"] == "SUCCESS":
                return record
        return None

    def save_run(self, record):
        with self.lock:
            self.write_json(f"runs/{record['run_id']}/record.json", record)
            state = self.state()
            state["recent_runs"] = (state["recent_runs"] + [record])[-50:]
            if record["status"] == "SUCCESS":
                state["latest_successful_run_id"] = record["run_id"]
            self.write_json("state.json", state)

    def latest_metrics(self):
        run_id = self.state()["latest_successful_run_id"]
        return self.read_json(f"runs/{run_id}/metrics.json") if run_id else None
