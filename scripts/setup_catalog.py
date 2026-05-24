#!/usr/bin/env python3
"""Initialize the Nessie catalog and MinIO bucket."""
import subprocess
import sys
import time
import urllib.request
import urllib.error

def wait_for_service(url: str, name: str, timeout: int = 60) -> None:
    """Wait for a service to become available."""
    start = time.time()
    while time.time() - start < timeout:
        try:
            urllib.request.urlopen(url, timeout=5)
            print(f"  {name} is ready")
            return
        except (urllib.error.URLError, OSError):
            time.sleep(2)
    print(f"  TIMEOUT waiting for {name}")
    sys.exit(1)

def create_minio_bucket() -> None:
    """Create the warehouse bucket in MinIO."""
    try:
        subprocess.run([
            "mc", "alias", "set", "lakehouse",
            "http://localhost:9000", "admin", "password123"
        ], check=True, capture_output=True)
        subprocess.run([
            "mc", "mb", "lakehouse/warehouse", "--ignore-existing"
        ], check=True, capture_output=True)
        print("  MinIO bucket 'warehouse' ready")
    except FileNotFoundError:
        print("  mc (MinIO client) not found, using boto3")
        import boto3
        s3 = boto3.client(
            "s3",
            endpoint_url="http://localhost:9000",
            aws_access_key_id="admin",
            aws_secret_access_key="password123",
        )
        try:
            s3.create_bucket(Bucket="warehouse")
        except s3.exceptions.BucketAlreadyOwnedByYou:
            pass
        print("  MinIO bucket 'warehouse' ready (via boto3)")

def verify_nessie() -> None:
    """Verify Nessie catalog is operational."""
    import json
    resp = urllib.request.urlopen("http://localhost:19120/api/v1/config")
    config = json.loads(resp.read())
    print(f"  Nessie version: {config.get('specVersion', 'unknown')}")
    print(f"  Default branch: {config.get('defaultBranch', 'main')}")

if __name__ == "__main__":
    print("=== Catalog Setup ===")
    print("Waiting for services...")
    wait_for_service("http://localhost:9000/minio/health/live", "MinIO")
    wait_for_service("http://localhost:19120/api/v1/config", "Nessie")
    print("Creating MinIO bucket...")
    create_minio_bucket()
    print("Verifying Nessie...")
    verify_nessie()
    print("=== Setup Complete ===")
