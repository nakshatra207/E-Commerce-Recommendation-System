"""
Upload prepared datasets to HDFS.
"""

from __future__ import annotations

import argparse
import subprocess
from pathlib import Path


def _run(cmd: list[str]) -> None:
    subprocess.run(cmd, check=True)


def upload_to_hdfs(local_path: Path, hdfs_path: str) -> None:
    _run(["hdfs", "dfs", "-mkdir", "-p", hdfs_path])
    _run(["hdfs", "dfs", "-put", "-f", str(local_path), hdfs_path])


def main() -> None:
    parser = argparse.ArgumentParser(description="Upload local files to HDFS")
    parser.add_argument("--input", required=True, help="Local file path")
    parser.add_argument("--hdfs-dir", required=True, help="Target HDFS directory")
    args = parser.parse_args()

    local = Path(args.input)
    if not local.exists():
        raise FileNotFoundError(f"Input file not found: {local}")
    upload_to_hdfs(local, args.hdfs_dir)
    print(f"Uploaded {local} to HDFS directory {args.hdfs_dir}")


if __name__ == "__main__":
    main()
