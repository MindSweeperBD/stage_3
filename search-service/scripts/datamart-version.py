#!/usr/bin/env python3
import argparse
import hashlib


def main():
    parser = argparse.ArgumentParser(description="Calculate the Stage 3 search datamart version")
    parser.add_argument("--metadata-db", required=True)
    parser.add_argument("--inverted-index", required=True)
    args = parser.parse_args()

    digest = hashlib.sha256()
    with open(args.metadata_db, "rb") as metadata:
        for block in iter(lambda: metadata.read(1024 * 1024), b""):
            digest.update(block)
    digest.update(b"\0")
    with open(args.inverted_index, "rb") as index:
        for block in iter(lambda: index.read(1024 * 1024), b""):
            digest.update(block)
    print(digest.hexdigest())


if __name__ == "__main__":
    main()
