from ride_analytics.storage.minio_client import (
    get_minio_client,
    initialize_bucket,
)


def main() -> None:
    bucket = initialize_bucket()
    client = get_minio_client()

    if client.bucket_exists(bucket):
        print("MinIO connection: SUCCESS")
        print(f"Bucket verification: SUCCESS ({bucket})")
    else:
        raise RuntimeError("Bucket verification failed")


if __name__ == "__main__":
    main()
