"""Read-only Spark probe for one Bronze JSONL object in Ozone S3."""
from __future__ import annotations

import argparse
import os

from pyspark.sql import SparkSession


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", default="lakehouse-bronze")
    parser.add_argument("--object-key", required=True)
    parser.add_argument("--endpoint", default=os.getenv("OZONE_S3_ENDPOINT", "http://ozone-s3g:9878"))
    parser.add_argument("--sample-rows", type=int, default=3)
    return parser


def main() -> int:
    args = build_parser().parse_args()
    access_key = os.getenv("AWS_ACCESS_KEY_ID")
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY")
    if not access_key or not secret_key:
        raise SystemExit("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY are required")
    if args.sample_rows < 0:
        raise SystemExit("--sample-rows must be non-negative")

    spark = (
        SparkSession.builder
        .appName("Bronze-Ozone-ReadOnly-Probe")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.endpoint", args.endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.connection.establish.timeout", "10000")
        .config("spark.hadoop.fs.s3a.connection.timeout", "10000")
        .config("spark.hadoop.fs.s3a.attempts.maximum", "1")
        .config("spark.hadoop.fs.s3a.retry.limit", "1")
        .config("spark.hadoop.fs.s3a.retry.interval", "100")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    path = f"s3a://{args.bucket}/{args.object_key}"
    try:
        frame = spark.read.json(path)
        print(f"READ_OK path={path}")
        print(f"ROW_COUNT={frame.count()}")
        print("SCHEMA:")
        frame.printSchema()
        if args.sample_rows:
            print("SAMPLE:")
            frame.limit(args.sample_rows).show(truncate=False)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
