"""Conditionally publish a large S3 object without materializing a part in RAM."""

from contextlib import suppress
from tempfile import SpooledTemporaryFile

MIB = 1024 * 1024
SPOOL_LIMIT = 8 * MIB
COPY_CHUNK = 4 * MIB
MAX_PARTS = 10000
MAX_OBJECT_SIZE = 5 * 1024**4


def choose_part_size(total):
    if total > MAX_OBJECT_SIZE:
        raise ValueError("This Raw artifact exceeds the configured single-artifact size limit. Split the extract.")
    return max(SPOOL_LIMIT, (total + MAX_PARTS - 1) // MAX_PARTS)


def upload_parts(client, bucket, key, upload_id, file, total, part_size):
    parts = []
    for offset in range(0, total, part_size):
        remaining = min(part_size, total - offset)
        with SpooledTemporaryFile(max_size=SPOOL_LIMIT, mode="w+b") as part:
            while remaining:
                chunk = file.read(min(COPY_CHUNK, remaining))
                if not chunk:
                    raise IOError("Unexpected end of the multipart source.")
                part.write(chunk)
                remaining -= len(chunk)
            part.seek(0)
            number = len(parts) + 1
            result = client.upload_part(
                Bucket=bucket, Key=key, UploadId=upload_id, PartNumber=number, Body=part
            )
        evidence = {key: value for key, value in result.items() if key.startswith("Checksum")}
        parts.append({"PartNumber": number, "ETag": result["ETag"], **evidence})
    return parts


def put_multipart(client, bucket, key, file, total, content_type, metadata):
    part_size = choose_part_size(total)
    response = client.create_multipart_upload(
        Bucket=bucket, Key=key, ContentType=content_type, Metadata=metadata
    )
    upload_id = response["UploadId"]
    try:
        parts = upload_parts(client, bucket, key, upload_id, file, total, part_size)
        client.complete_multipart_upload(
            Bucket=bucket, Key=key, UploadId=upload_id, MultipartUpload={"Parts": parts},
            IfNoneMatch="*",
        )
    except BaseException:
        with suppress(client.exceptions.ClientError):
            client.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload_id)
        raise
