import gzip
import json

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from provisioning.settings import settings


class ObjectStore:
    def __init__(self) -> None:
        self.bucket = settings.s3_bucket
        self.client = boto3.client(
            "s3",
            endpoint_url=settings.s3_endpoint,
            aws_access_key_id=settings.s3_access_key,
            aws_secret_access_key=settings.s3_secret_key,
            region_name="us-east-1",
            config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 5}),
        )

    def ensure_bucket(self) -> None:
        try:
            self.client.head_bucket(Bucket=self.bucket)
        except ClientError:
            self.client.create_bucket(Bucket=self.bucket)

    def put_jsonl(self, key: str, records: list[dict]) -> None:
        body = gzip.compress("\n".join(json.dumps(r) for r in records).encode())
        self.client.put_object(
            Bucket=self.bucket, Key=key, Body=body, ContentType="application/gzip"
        )

    def get_jsonl(self, key: str) -> list[dict]:
        body = self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        return [json.loads(line) for line in gzip.decompress(body).splitlines() if line]

    def list_keys(self, prefix: str, limit: int = 1000) -> list[str]:
        response = self.client.list_objects_v2(Bucket=self.bucket, Prefix=prefix, MaxKeys=limit)
        return [item["Key"] for item in response.get("Contents", [])]
