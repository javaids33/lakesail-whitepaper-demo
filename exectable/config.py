"""Connection settings, all overridable from the environment."""
import os

CATALOG_URI = os.environ.get("EXT_CATALOG_URI", "http://127.0.0.1:18181")
CATALOG_B_URI = os.environ.get("EXT_CATALOG_B_URI", "http://127.0.0.1:18182")
S3_ENDPOINT = os.environ.get("EXT_S3_ENDPOINT", "http://127.0.0.1:19000")
SAIL_REMOTE = os.environ.get("EXT_SAIL_REMOTE", "sc://127.0.0.1:15051")
ACCESS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "admin")
SECRET_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "password")
SESSION_TOKEN = os.environ.get("AWS_SESSION_TOKEN")  # set when a role is assumed
REGION = os.environ.get("AWS_REGION", "us-east-1")


def s3fs_client():
    import s3fs

    return s3fs.S3FileSystem(
        key=ACCESS_KEY,
        secret=SECRET_KEY,
        token=SESSION_TOKEN,
        client_kwargs={"endpoint_url": S3_ENDPOINT, "region_name": REGION},
    )


def load_catalog(uri: str = CATALOG_URI):
    from pyiceberg.catalog import load_catalog

    return load_catalog(
        "lake",
        **{
            "type": "rest",
            "uri": uri,
            "s3.endpoint": S3_ENDPOINT,
            "s3.access-key-id": ACCESS_KEY,
            "s3.secret-access-key": SECRET_KEY,
            "s3.region": REGION,
            **({"s3.session-token": SESSION_TOKEN} if SESSION_TOKEN else {}),
        },
    )


def spark():
    from pyspark.sql import SparkSession

    return SparkSession.builder.remote(SAIL_REMOTE).getOrCreate()
