"""Train the anomaly model on a sample of logs and score it against the injected incidents.

IsolationForest is unsupervised: it learns what normal traffic looks like without labels.
The incident labels are used only to measure precision and recall afterwards.

    python -m logpipe.train_model --logs "data/logs/*.gz" --labels data/incident_labels.txt --out model.joblib
"""
import argparse
import glob
import gzip
import json

import joblib
import numpy as np
from sklearn.ensemble import IsolationForest

from logpipe.transforms import BadRecord, features, parse_line


def load(pattern, limit):
    recs = []
    for path in sorted(glob.glob(pattern)):
        opener = gzip.open if path.endswith(".gz") else open
        with opener(path, "rt", encoding="utf-8", errors="replace") as f:
            for line in f:
                try:
                    recs.append(parse_line(line)[0])
                except BadRecord:
                    continue
                if len(recs) >= limit:
                    return recs
    return recs


def evaluate(model, baselines, recs, y):
    X = np.array([features(r, baselines) for r in recs])
    pred = model.predict(X) == -1
    tp = int((pred & y).sum())
    return int(pred.sum()), tp / max(int(pred.sum()), 1), tp / max(int(y.sum()), 1)


def train_unlabeled(recs, out, flag_share):
    """Real access logs have no ground truth: learn normal traffic and flag the most unusual share."""
    baselines = {s: float(np.median([r["bytes"] for r in recs if r["service"] == s])) for s in {r["service"] for r in recs}}
    X = np.array([features(r, baselines) for r in recs])
    model = IsolationForest(n_estimators=200, random_state=7).fit(X)
    scores = -model.score_samples(X)
    threshold = float(np.quantile(scores, 1 - flag_share))
    joblib.dump({"model": model, "baselines": baselines, "threshold": threshold}, out)
    report = {"mode": "unlabeled real logs", "train_rows": len(recs), "sections": len(baselines),
              "flag_share_target": flag_share, "bots_in_sample": round(float(np.mean([r["is_bot"] for r in recs])), 3),
              "5xx_in_sample": round(float(np.mean([r["status"] >= 500 for r in recs])), 4)}
    json.dump(report, open(out.replace(".joblib", "_eval.json"), "w"), indent=2)
    print(json.dumps(report, indent=2))
    return report


def main(logs, labels_path, out, sample, contamination):
    recs = load(logs, sample)
    if not labels_path or labels_path == "none":
        return train_unlabeled(recs, out, flag_share=0.01)
    labels = set(open(labels_path).read().split())
    y = np.array([r["event_id"] in labels for r in recs])
    half = len(recs) // 2                               # train on first half, evaluate on second
    train, test = recs[:half], recs[half:]
    report = {"train_rows": half, "test_rows": len(test), "test_incidents": int(y[half:].sum())}

    # v1 baseline: raw latency, no per-service normalization
    v1 = IsolationForest(n_estimators=200, contamination=contamination, random_state=7).fit(
        np.array([features(r) for r in train]))
    _, p1, r1 = evaluate(v1, None, test, y[half:])
    report["v1_raw_latency"] = {"precision": round(p1, 3), "recall": round(r1, 3)}

    # v2: latency relative to each service's median, learned on training rows only
    cut = int(half * 0.75)                              # last quarter of training = validation
    fit, val, y_val = train[:cut], train[cut:], y[cut:half]
    baselines = {s: float(np.median([r["latency_ms"] for r in fit if r["service"] == s]))
                 for s in {r["service"] for r in fit}}
    model = IsolationForest(n_estimators=200, random_state=7).fit(np.array([features(r, baselines) for r in fit]))
    fit_scores = -model.score_samples(np.array([features(r, baselines) for r in fit]))
    val_scores = -model.score_samples(np.array([features(r, baselines) for r in val]))

    # pick the alert threshold that maximizes F1 on validation (test rows never touched)
    best = None
    for q in np.arange(0.95, 0.999, 0.001):
        t = float(np.quantile(fit_scores, q))
        pred = val_scores > t
        tp = int((pred & y_val).sum())
        f1 = 2 * tp / max(int(pred.sum()) + int(y_val.sum()), 1)
        if best is None or f1 > best[0]:
            best = (f1, t)
    threshold = best[1]

    test_scores = -model.score_samples(np.array([features(r, baselines) for r in test]))
    pred = test_scores > threshold
    tp = int((pred & y[half:]).sum())
    precision, recall = tp / max(int(pred.sum()), 1), tp / max(int(y[half:].sum()), 1)
    report["v2_per_service_tuned"] = {"flagged": int(pred.sum()), "precision": round(precision, 3),
                                      "recall": round(recall, 3),
                                      "f1": round(2 * precision * recall / max(precision + recall, 1e-9), 3)}
    joblib.dump({"model": model, "baselines": baselines, "threshold": threshold}, out)
    json.dump(report, open(out.replace(".joblib", "_eval.json"), "w"), indent=2)
    print(json.dumps(report, indent=2))
    return report



if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--logs", default="data/logs/*.gz")
    ap.add_argument("--labels", default="data/incident_labels.txt", help="'none' for real, unlabeled logs")
    ap.add_argument("--out", default="model.joblib")
    ap.add_argument("--sample", type=int, default=200_000)
    ap.add_argument("--contamination", type=float, default=0.012, help="v1 baseline only")
    a = ap.parse_args()
    main(a.logs, a.labels, a.out, a.sample, a.contamination)
