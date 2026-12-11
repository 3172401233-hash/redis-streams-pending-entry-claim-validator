#!/usr/bin/env python3
"""Root entry point for the Redis Streams pending-entry claim validator."""

from redis_streams_pending_entry_claim_validator.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
