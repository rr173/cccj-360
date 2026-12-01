"""Run the notes service: ``python -m notes_service``."""

from __future__ import annotations

import argparse
import os


def main() -> None:
    parser = argparse.ArgumentParser(description="Multi-tenant notes service with online restore")
    parser.add_argument("--host", default=os.environ.get("NOTES_HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("NOTES_PORT", "8000")))
    parser.add_argument("--data-dir", default=os.environ.get("NOTES_DATA_DIR", "./data"))
    parser.add_argument("--debug", action="store_true", default=os.environ.get("NOTES_DEBUG") == "1")
    parser.add_argument("--workers", type=int, default=int(os.environ.get("NOTES_WORKERS", "1")))
    parser.add_argument(
        "--tenant-quota-bytes",
        type=int,
        default=None,
        help="default per-tenant attachment quota in bytes (env NOTES_TENANT_QUOTA_BYTES)",
    )
    parser.add_argument(
        "--upload-ttl-seconds",
        type=float,
        default=None,
        help="validity window of issued upload credentials (env NOTES_UPLOAD_TTL_SECONDS)",
    )
    parser.add_argument(
        "--sync-change-retention",
        type=int,
        default=None,
        help="number of change-log rows retained per active workspace (env NOTES_SYNC_CHANGE_RETENTION)",
    )
    parser.add_argument(
        "--sync-page-limit",
        type=int,
        default=None,
        help="maximum number of changes delivered per sync page (env NOTES_SYNC_PAGE_LIMIT)",
    )
    parser.add_argument(
        "--tenant-owners-file",
        default=None,
        help="JSON file mapping tenant id to owner user id (env NOTES_TENANT_OWNERS_FILE; "
        "default <data-dir>/tenant_owners.json)",
    )
    args = parser.parse_args()

    os.environ["NOTES_DATA_DIR"] = str(args.data_dir)
    os.environ["NOTES_DEBUG"] = "1" if args.debug else "0"
    if args.tenant_quota_bytes is not None:
        os.environ["NOTES_TENANT_QUOTA_BYTES"] = str(args.tenant_quota_bytes)
    if args.upload_ttl_seconds is not None:
        os.environ["NOTES_UPLOAD_TTL_SECONDS"] = str(args.upload_ttl_seconds)
    if args.sync_change_retention is not None:
        os.environ["NOTES_SYNC_CHANGE_RETENTION"] = str(args.sync_change_retention)
    if args.sync_page_limit is not None:
        os.environ["NOTES_SYNC_PAGE_LIMIT"] = str(args.sync_page_limit)
    if args.tenant_owners_file is not None:
        os.environ["NOTES_TENANT_OWNERS_FILE"] = str(args.tenant_owners_file)

    import uvicorn

    uvicorn.run(
        "notes_service.server:app",
        host=args.host,
        port=args.port,
        workers=args.workers if args.workers > 1 else None,
        log_level="info",
    )


if __name__ == "__main__":
    main()
