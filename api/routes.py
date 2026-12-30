# Copyright 2025 Aman
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.

import asyncio
import logging
import re
from pathlib import Path
from urllib.parse import quote

from botocore.exceptions import BotoCoreError, ClientError
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse, Response, StreamingResponse
from starlette.background import BackgroundTask
from starlette.datastructures import MutableHeaders

from app.client_ip import client_ip
from app.state import s3
from cache.redis import redis_client, limited
from config import GLOBAL_RATE_LIMIT_REQUESTS, GLOBAL_RATE_LIMIT_WINDOW, STORAGE_BACKEND, AWS_S3_BUCKET_NAME
from db.database import STORAGE_TARGET, Database

router = APIRouter()

CORS_HEADERS = {
    "Access-Control-Allow-Origin": "https://animelife-ind.cloud.run",
    "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
    "Access-Control-Allow-Headers": "Range, Content-Type",
    "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
}


class FileCORSMiddleware:
    """Add CORS headers to every /file response, including errors."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or not scope["path"].startswith("/file/"):
            await self.app(scope, receive, send)
            return

        async def send_with_cors(message):
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message).update(CORS_HEADERS)
            await send(message)

        await self.app(scope, receive, send_with_cors)


async def count_download(ip: str, file_id: str):
    try:
        if await redis_client.set(f"downloaded:{ip}:{file_id}", 1, nx=True, ex=3600):
            await Database.pool.execute(
                "UPDATE files SET downloads = downloads + 1 WHERE file_id=$1 AND storage_target=$2",
                file_id, STORAGE_TARGET,
            )
    except Exception:
        logging.exception("Download statistics unavailable")


@router.options("/file/{file_id}")
async def file_options(file_id: str):
    return Response(status_code=204, headers={"Allow": "GET, HEAD, OPTIONS"})


@router.api_route("/file/{file_id}", methods=["GET", "HEAD"])
async def get_file(file_id: str, request: Request):
    ip = client_ip(request)
    if await limited(f"rate:global:{ip}", GLOBAL_RATE_LIMIT_REQUESTS, GLOBAL_RATE_LIMIT_WINDOW):
        raise HTTPException(429, "Rate limited", headers={"Retry-After": str(GLOBAL_RATE_LIMIT_WINDOW)})

    row = await Database.pool.fetchrow(
        """SELECT path, name, storage_target FROM files
           WHERE file_id=$1 AND (expires_at IS NULL OR expires_at > NOW())""", file_id
    )
    if not row:
        raise HTTPException(404, "File not found")
    if row["storage_target"] != STORAGE_TARGET:
        raise HTTPException(503, "This file is offline. Ask the sender to upload it again and share a new link.")

    headers = {"Cache-Control": "private, no-store"}
    # HEAD only reads metadata, so it must not count as a download.
    head = request.method == "HEAD"
    counter = None if head else BackgroundTask(count_download, ip, file_id)
    if STORAGE_BACKEND == "local":
        if not await asyncio.to_thread(Path(row["path"]).is_file):
            raise HTTPException(404, "File missing")
        # Range errors should not count as downloads.
        if head:
            # Range applies only to GET; keep FileResponse from answering 206.
            request.scope["headers"] = [h for h in request.scope["headers"] if h[0] != b"range"]
            headers["Accept-Ranges"] = "bytes"
        response = FileResponse(row["path"], filename=row["name"],
                                media_type="application/octet-stream", headers=headers)
        response.background = counter
        return response

    return await bucket_response(row, request, headers, counter)


class BucketResponse(StreamingResponse):
    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        finally:
            # Also close on client disconnect before the first chunk is sent.
            self.body_stream.close()


async def bucket_response(row, request, headers, counter):
    params = {"Bucket": AWS_S3_BUCKET_NAME, "Key": row["path"]}
    head = request.method == "HEAD"
    requested = "" if head else request.headers.get("range", "")
    # S3 supports a single byte range. Fall back to a full response for
    # multipart or conditional requests where the validator is unknown.
    if not request.headers.get("if-range") and re.fullmatch(r"bytes=(?:[0-9]+-[0-9]*|-[0-9]+)", requested):
        params["Range"] = requested
    try:
        operation = s3.head_object if head else s3.get_object
        obj = await asyncio.to_thread(operation, **params)
    except ClientError as exc:
        status = exc.response["ResponseMetadata"]["HTTPStatusCode"]
        if status == 404:
            raise HTTPException(404, "File missing") from exc
        if status == 416:
            raise HTTPException(416, "Range not satisfiable") from exc
        raise HTTPException(503, "Storage unavailable") from exc
    except BotoCoreError as exc:
        raise HTTPException(503, "Storage unavailable") from exc

    headers["Content-Disposition"] = "attachment; filename*=UTF-8''" + quote(row["name"], safe="")
    headers["Accept-Ranges"] = "bytes"
    headers["Content-Length"] = str(obj["ContentLength"])
    if "ContentRange" in obj:
        headers["Content-Range"] = obj["ContentRange"]
    if head:
        return Response(media_type="application/octet-stream", headers=headers)
    response = BucketResponse(
        obj["Body"].iter_chunks(chunk_size=256 * 1024),
        media_type="application/octet-stream", headers=headers,
        status_code=206 if "ContentRange" in obj else 200, background=counter,
    )
    response.body_stream = obj["Body"]
    return response
