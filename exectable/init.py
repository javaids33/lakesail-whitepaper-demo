"""Wait for object storage, then create the demo buckets."""
import time

from exectable.config import s3fs_client

BUCKETS = ("warehouse", "othersite", "jobs")


def main() -> None:
    fs = s3fs_client()
    for attempt in range(30):
        try:
            existing = {b.rstrip("/") for b in fs.ls("", refresh=True)}
            break
        except Exception:
            if attempt == 29:
                raise
            time.sleep(1)
    for bucket in BUCKETS:
        if bucket not in existing:
            fs.mkdir(bucket)
    print("buckets ready:", ", ".join(BUCKETS))


if __name__ == "__main__":
    main()
