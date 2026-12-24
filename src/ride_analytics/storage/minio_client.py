import os
from pathlib import Path

from dotenv import load_dotenv
from minio import Minio

PROJECT_ROOT = Path(__file__).resolve().parents[3]
load_dotenv(PROJECT_ROOT / ".env")


def get_minio_client() -> Minio:
    """Create an authenticated MinIO client."""
    return Minio(
        endpoint=os.environ["MINIO_ENDPOINT"],
        access_key=os.environ["MINIO_ACCESS_KEY"],
        secret_key=os.environ["MINIO_SECRET_KEY"],
        secure=os.getenv("MINIO_SECURE", "false").lower() == "true",
    )


def get_bucket_name() -> str:
    """Return the configured object storage bucket."""
    return os.environ["MINIO_BUCKET"]


def initialize_bucket() -> str:
    """Create the project bucket if it does not already exist."""
    client = get_minio_client()
    bucket = get_bucket_name()

    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
        print(f"Bucket created: {bucket}")
    else:
        print(f"Bucket already exists: {bucket}")

    return bucket
