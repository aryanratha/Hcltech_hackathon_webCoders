"""
ABC Motors | Upload Raw Batch & CDC Extracts to AWS S3 Data Lake
Uploads local data/raw/day{1,2,3} files into s3://<S3_BUCKET_NAME>/raw/day{1,2,3}/
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data" / "raw"


def upload_batch(batch: str) -> None:
    import boto3

    bucket = os.environ["S3_BUCKET_NAME"]
    region = os.getenv("AWS_REGION", "ap-south-1")
    s3 = boto3.client("s3", region_name=region)

    batches = ["day1", "day2", "day3"] if batch.upper() == "ALL" else [batch.lower()]
    for b in batches:
        folder = DATA_DIR / b
        if not folder.exists():
            print(f"Skipping missing folder: {folder}")
            continue
        for file_path in sorted(folder.iterdir()):
            if file_path.is_file() and file_path.suffix.lower() in {".csv", ".json"}:
                key = f"raw/{b}/{file_path.name}"
                s3.upload_file(str(file_path), bucket, key)
                print(f"Uploaded s3://{bucket}/{key}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Upload ABC Motors raw files to S3.")
    parser.add_argument(
        "--batch",
        default="ALL",
        choices=["DAY1", "DAY2", "DAY3", "ALL"],
        help="Which batch folder(s) to upload.",
    )
    args = parser.parse_args()
    upload_batch(args.batch)
