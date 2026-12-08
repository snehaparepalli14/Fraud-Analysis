"""Fetch only the assignment's public Kaggle CSV for ephemeral managed workers."""
import hashlib
from pathlib import Path
import shutil
import tempfile
from urllib.request import urlopen
import zipfile

URL = "https://www.kaggle.com/api/v1/datasets/download/mlg-ulb/creditcardfraud"
SHA256 = "76274b691b16a6c49d3f159c883398e03ccd6d1ee12d9d8ee38f4b4b98551a89"


def ensure_public_dataset(target):
    target = Path(target)
    if target.is_file():
        return target
    target.parent.mkdir(parents=True, exist_ok=True)
    # A temporary directory bounds extraction and is cleaned on failure.
    with tempfile.TemporaryDirectory(dir=target.parent) as folder:
        folder = Path(folder)
        archive = folder / "dataset.zip"
        with urlopen(URL, timeout=120) as response, archive.open("wb") as output:
            total = 0
            while block := response.read(1024 * 1024):
                total += len(block)
                if total > 256 * 1024 * 1024:
                    raise ValueError("Unexpectedly large dataset download")
                output.write(block)
        with zipfile.ZipFile(archive) as zipped:
            candidates = [i for i in zipped.infolist() if Path(i.filename).name == "creditcard.csv"]
            if len(candidates) != 1 or candidates[0].file_size > 512 * 1024 * 1024:
                raise ValueError("Expected exactly one creditcard.csv in the public archive")
            extracted = folder / "creditcard.csv"
            with zipped.open(candidates[0]) as source, extracted.open("wb") as output:
                shutil.copyfileobj(source, output)
        with extracted.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != SHA256:
                raise ValueError("Dataset hash changed; review the new file before using it")
        extracted.replace(target)
    return target
