"""Download the real e-commerce access log and stage it in Cloud Storage.

Source: Zaker, Farzin (2019), "Online Shopping Store - Web Server Logs", Harvard Dataverse,
https://doi.org/10.7910/DVN/3QBYB5 : nginx access logs from the Iranian shop zanbil.ir, about 3.3 GB.

The script asks the Dataverse API for the dataset's files, downloads the largest one (the log),
unpacks it if it is zipped, uploads the plain log to gs://BUCKET/real/access.log, and keeps the
first N lines locally as the model's training sample.

    python scripts/fetch_real_logs.py --bucket $BUCKET --sample-lines 400000
"""
import argparse
import gzip
import json
import os
import shutil
import subprocess
import urllib.request
import zipfile

DOI = "doi:10.7910/DVN/3QBYB5"
API = "https://dataverse.harvard.edu/api"


def largest_file():
    with urllib.request.urlopen(f"{API}/datasets/:persistentId/?persistentId={DOI}") as r:
        meta = json.load(r)
    files = meta["data"]["latestVersion"]["files"]
    best = max(files, key=lambda f: f["dataFile"].get("filesize", 0))
    return best["dataFile"]["id"], best["dataFile"]["filename"], best["dataFile"].get("filesize", 0)


def download(file_id, dest):
    with urllib.request.urlopen(f"{API}/access/datafile/{file_id}") as r, open(dest, "wb") as f:
        shutil.copyfileobj(r, f, length=16 << 20)


def open_log(path):
    """Return a binary stream of the plain log, whether the download is .zip, .gz or plain."""
    if zipfile.is_zipfile(path):
        z = zipfile.ZipFile(path)
        member = max(z.infolist(), key=lambda i: i.file_size)
        print(f"  zip member: {member.filename} ({member.file_size / 1e9:.2f} GB)")
        return z.open(member)
    with open(path, "rb") as f:
        magic = f.read(2)
    return gzip.open(path, "rb") if magic == b"\x1f\x8b" else open(path, "rb")


def stage(path, bucket, sample_path, sample_lines):
    """Stream the log to GCS once, writing the first lines to a local sample on the way."""
    os.makedirs(os.path.dirname(sample_path), exist_ok=True)
    up = subprocess.Popen(["gsutil", "-q", "cp", "-", f"gs://{bucket}/real/access.log"], stdin=subprocess.PIPE)
    n = 0
    with open_log(path) as src, open(sample_path, "wb") as sample:
        for line in src:
            up.stdin.write(line)
            if n < sample_lines:
                sample.write(line)
            n += 1
    up.stdin.close()
    if up.wait() != 0:
        raise SystemExit("upload to Cloud Storage failed")
    return n


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--sample-lines", type=int, default=400_000)
    ap.add_argument("--workdir", default="/tmp/real_logs")
    a = ap.parse_args()
    os.makedirs(a.workdir, exist_ok=True)
    fid, name, size = largest_file()
    print(f"Downloading {name} ({size / 1e9:.2f} GB) from Harvard Dataverse ...")
    local = os.path.join(a.workdir, name)
    if not os.path.exists(local):
        download(fid, local)
    lines = stage(local, a.bucket, "data/real_sample.log", a.sample_lines)
    print(f"Staged {lines:,} lines to gs://{a.bucket}/real/access.log")
    json.dump({"source": DOI, "file": name, "lines": lines}, open("data/real_source.json", "w"), indent=2)
