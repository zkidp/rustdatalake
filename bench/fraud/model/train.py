"""Train the W1 scoring model on features exported by `rdl bench fraud features`.

Input CSVs: the 20 model features in CONTRACT.md order, then `label` (0/1).
Outputs in --out:
  model.json            XGBoost JSON model (loaded by the Rust decision service)
  test_predictions.csv  first --samples test rows: 20 features, label, predicted probability
  metrics.json          training parameters and test-set metrics (recorded only)
Training is deterministic: fixed seed, one thread, `hist` tree method.
"""

import argparse
import csv
import json
import os

import numpy as np
import scipy
import scipy.stats
import xgboost as xgb


def load(path):
    with open(path, newline="") as f:
        reader = csv.reader(f)
        header = next(reader)
        rows = [r for r in reader]
    data = np.array(rows, dtype=np.float64)
    # Features were written as shortest round-trip f32 strings; casting restores them exactly.
    return header[:-1], data[:, :-1].astype(np.float32), data[:, -1]


def auc(y, p):
    pos = y == 1
    n_pos, n_neg = int(pos.sum()), int((~pos).sum())
    if n_pos == 0 or n_neg == 0:
        return float("nan")
    ranks = scipy.stats.rankdata(p)
    return float((ranks[pos].sum() - n_pos * (n_pos + 1) / 2) / (n_pos * n_neg))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--train", required=True)
    ap.add_argument("--test", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--trees", type=int, default=100)
    ap.add_argument("--depth", type=int, default=6)
    ap.add_argument("--eta", type=float, default=0.1)
    ap.add_argument("--samples", type=int, default=1000)
    args = ap.parse_args()

    names, x_train, y_train = load(args.train)
    _, x_test, y_test = load(args.test)
    params = {
        "objective": "binary:logistic",
        "max_depth": args.depth,
        "eta": args.eta,
        "tree_method": "hist",
        "seed": 42,
        "nthread": 1,
        "eval_metric": "logloss",
    }
    dtrain = xgb.DMatrix(x_train, label=y_train, feature_names=names)
    dtest = xgb.DMatrix(x_test, label=y_test, feature_names=names)
    booster = xgb.train(params, dtrain, num_boost_round=args.trees)

    os.makedirs(args.out, exist_ok=True)
    booster.save_model(os.path.join(args.out, "model.json"))
    pred = booster.predict(dtest)

    n = min(args.samples, len(y_test))
    with open(os.path.join(args.out, "test_predictions.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(names + ["label", "prediction"])
        for i in range(n):
            w.writerow([repr(float(v)) for v in x_test[i]] + [int(y_test[i]), repr(float(pred[i]))])

    eps = 1e-15
    pc = np.clip(pred.astype(np.float64), eps, 1 - eps)
    flagged = pred >= 0.5
    tp = int((flagged & (y_test == 1)).sum())
    metrics = {
        "params": params,
        "num_boost_round": args.trees,
        "versions": {"xgboost": xgb.__version__, "numpy": np.__version__, "scipy": scipy.__version__},
        "n_train": int(len(y_train)),
        "n_train_pos": int(y_train.sum()),
        "n_test": int(len(y_test)),
        "n_test_pos": int(y_test.sum()),
        "test_auc": auc(y_test, pred),
        "test_logloss": float(-np.mean(y_test * np.log(pc) + (1 - y_test) * np.log(1 - pc))),
        "test_precision_at_0_5": tp / max(int(flagged.sum()), 1),
        "test_recall_at_0_5": tp / max(int(y_test.sum()), 1),
    }
    with open(os.path.join(args.out, "metrics.json"), "w") as f:
        json.dump(metrics, f, indent=2)
    print(json.dumps(metrics, indent=2))


if __name__ == "__main__":
    main()
