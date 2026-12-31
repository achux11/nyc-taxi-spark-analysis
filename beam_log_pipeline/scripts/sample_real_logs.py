"""Download the real e-commerce access log and keep the first N lines locally (no Cloud Storage needed).

Free alternative to fetch_real_logs.py, for running the pipeline in Cloud Shell or on a laptop without billing.
Source: Zaker, Farzin (2019), "Online Shopping Store - Web Server Logs", Harvard Dataverse,
https://doi.org/10.7910/DVN/3QBYB5

    python scripts/sample_real_logs.py --lines 1000000 --out data/real_logs.log
"""
import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from fetch_real_logs import download, largest_file, open_log  # noqa: E402

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--lines", type=int, default=1_000_000)
    ap.add_argument("--out", default="data/real_logs.log")
    ap.add_argument("--workdir", default="/tmp/real_logs")
    a = ap.parse_args()
    os.makedirs(a.workdir, exist_ok=True)
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    fid, name, size = largest_file()
    local = os.path.join(a.workdir, name)
    if not os.path.exists(local):
        print(f"Downloading {name} ({size / 1e9:.2f} GB) from Harvard Dataverse ...", flush=True)
        download(fid, local)
    n = 0
    with open_log(local) as src, open(a.out, "wb") as dst:
        for line in src:
            if n >= a.lines:
                break
            dst.write(line)
            n += 1
    info = {"source": "Harvard Dataverse doi:10.7910/DVN/3QBYB5", "file": name,
            "download_bytes": size, "lines_kept": n, "bytes_kept": os.path.getsize(a.out)}
    with open(os.path.join(os.path.dirname(a.out) or ".", "real_source.json"), "w") as f:
        json.dump(info, f)
    print(json.dumps(info))
