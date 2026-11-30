#!/usr/bin/env python3
"""Helper for test_storage_s3.sh: drives a local moto_server (the S3 fake).

    s3_fake.py setup <endpoint> <bucket>
        Creates an IAM user allowed s3:* with an access key and the bucket,
        then switches on request authentication: from then on moto checks
        every request's AWS Signature V4 (with botocore) and refuses bad
        ones.  Prints "<access key id> <secret access key>".
    s3_fake.py count <endpoint> <bucket> <prefix>
        Number of object-version keys under prefix (uploads/ excluded).
    s3_fake.py etag <endpoint> <bucket> <key>
    s3_fake.py put <endpoint> <bucket> <key>          (a small object)
    s3_fake.py exists <endpoint> <bucket> <key>       (prints 1 or 0)
    s3_fake.py mpu <endpoint> <bucket> <key>          (start a multipart upload)
    s3_fake.py uploads <endpoint> <bucket> <prefix>   (number of multipart uploads)

All but setup read the credentials from S3_AK / S3_SK.  Uses boto3, which
comes with moto.
"""
import os
import sys
import urllib.request

import boto3
import botocore.exceptions


def client(endpoint, service="s3", ak=None, sk=None):
    return boto3.client(service, endpoint_url=endpoint, region_name="us-east-1",
                        aws_access_key_id=ak or os.environ.get("S3_AK"),
                        aws_secret_access_key=sk or os.environ.get("S3_SK"))


cmd, endpoint, bucket = sys.argv[1], sys.argv[2], sys.argv[3]
if cmd == "setup":
    iam = client(endpoint, "iam", "setup", "setup")
    iam.create_user(UserName="aloha")
    iam.put_user_policy(UserName="aloha", PolicyName="s3",
                        PolicyDocument='{"Version": "2012-10-17", "Statement": '
                                       '[{"Effect": "Allow", "Action": "s3:*", "Resource": "*"}]}')
    key = iam.create_access_key(UserName="aloha")["AccessKey"]
    client(endpoint, "s3", "setup", "setup").create_bucket(Bucket=bucket)
    # from now on moto verifies every request's signature
    urllib.request.urlopen(urllib.request.Request(endpoint + "/moto-api/reset-auth", data=b"0",
                                                  headers={"Content-Type": "text/plain"},
                                                  method="POST")).read()
    print(key["AccessKeyId"], key["SecretAccessKey"])
elif cmd == "count":
    n = 0
    for page in client(endpoint).get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=sys.argv[4]):
        n += sum(1 for o in page.get("Contents", []) if "/uploads/" not in o["Key"])
    print(n)
elif cmd == "etag":
    print(client(endpoint).head_object(Bucket=bucket, Key=sys.argv[4])["ETag"])
elif cmd == "put":
    client(endpoint).put_object(Bucket=bucket, Key=sys.argv[4], Body=b"orphan")
elif cmd == "exists":
    try:
        client(endpoint).head_object(Bucket=bucket, Key=sys.argv[4])
        print(1)
    except botocore.exceptions.ClientError:
        print(0)
elif cmd == "mpu":
    client(endpoint).create_multipart_upload(Bucket=bucket, Key=sys.argv[4])
elif cmd == "uploads":
    print(len(client(endpoint).list_multipart_uploads(Bucket=bucket, Prefix=sys.argv[4]).get("Uploads", [])))
else:
    sys.exit("unknown command " + cmd)
