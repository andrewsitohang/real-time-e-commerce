"""Fetch the public Kaggle archive, or import an already downloaded ZIP."""
import argparse
import csv
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory
from urllib.request import urlopen
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "services/ingestion"))
from contract import SOURCE

URL = "https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--zip", type=Path)
    args = parser.parse_args()
    target = ROOT / "data/raw/olist"
    if target.exists():
        raise SystemExit(f"Destination already exists. Inspect its six CSV files: {target}")
    target.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=target.parent) as folder:
        work = Path(folder)
        archive = args.zip
        if archive is None:
            archive = work / "olist.zip"
            with urlopen(URL, timeout=60) as response, archive.open("wb") as out:
                shutil.copyfileobj(response, out)
        extracted = work / "extracted"
        extracted.mkdir()
        with ZipFile(archive) as source:
            for stem, expected in SOURCE.items():
                name = f"olist_{stem}_dataset.csv"
                with source.open(name) as member, (extracted / name).open("wb") as out:
                    shutil.copyfileobj(member, out)
                with (extracted / name).open(encoding="utf-8-sig", newline="") as data:
                    reader = csv.reader(data)
                    if next(reader, None) != expected or next(reader, None) is None:
                        raise ValueError(f"Missing data or unexpected header: {name}")
        extracted.rename(target)
    print(f"Six Olist source files ready in {target}")


if __name__ == "__main__":
    main()
