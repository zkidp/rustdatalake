# Sparkov W1 scoring model (T33)

XGBoost model trained on the Sparkov dataset (`fraudTrain.csv`), evaluated on `fraudTest.csv`.
It is the model the decision service loads with `rdl bench fraud run --model bench/fraud/model/sparkov/model.json`.
Only the model, its metrics and 1000 test-set predictions are committed; the dataset is not.

| File | Content |
| --- | --- |
| `model.json` | XGBoost 3.4.1 JSON model (100 trees, depth 6) |
| `metrics.json` | training parameters, package versions, test-set metrics (recorded only, not a model evaluation) |
| `test_predictions.csv` | first 1000 test rows: 20 features, label, XGBoost probability |

Regenerate (features in Rust, training in the pinned container, Docker inside the lock):

```sh
rdl bench fraud features --source sparkov --split train --out train.csv
rdl bench fraud features --source sparkov --split test  --out test.csv
docker build -t rdl-fraud-train:local bench/fraud/model
docker run --rm -v "$PWD:/work" rdl-fraud-train:local \
    --train /work/train.csv --test /work/test.csv --out /work/model --samples 1000
rdl bench fraud model-check --model model/model.json --predictions model/test_predictions.csv
```

Features are computed by the reference implementation in original (uncompressed) dataset
time with perfect freshness. A replay compresses time, so window features at serving time
(1 min / 10 min / 1 h counts) cover far more of a card's history than in training; the model is
used to give every stack the same scoring work, not to measure detection quality.
