#!/usr/bin/env python3
import hashlib
from pathlib import Path


def main():
    root = Path(__file__).resolve().parents[2]
    metadata_db = root / "book_datamart" / "metadata.db"
    inverted_index = root / "book_datamart" / "inverted_index.json"

    digest = hashlib.sha256()

    with open(metadata_db, "rb") as metadata:
        for block in iter(lambda: metadata.read(1024 * 1024), b""):
            digest.update(block)

    digest.update(b"\0")

    with open(inverted_index, "rb") as index:
        for block in iter(lambda: index.read(1024 * 1024), b""):
            digest.update(block)

    print(digest.hexdigest())


if __name__ == "__main__":
    main()