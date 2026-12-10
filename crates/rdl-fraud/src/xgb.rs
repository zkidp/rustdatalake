//! Pure-Rust inference for XGBoost JSON models (`Booster.save_model("model.json")`).
//!
//! Supported: `gbtree` booster, numerical splits, objectives `binary:logistic` /
//! `reg:logistic`, a single target. Arithmetic mirrors XGBoost's CPU predictor: f32 inputs,
//! `x < split_condition` goes left, NaN follows `default_left`, leaf values are accumulated in
//! f32 in tree order on top of the base margin, then a f32 sigmoid.

use std::path::Path;

use serde_json::Value;

use crate::{FraudError, Result};

#[derive(Clone, Debug)]
struct Tree {
    left: Vec<i32>,
    right: Vec<i32>,
    split_index: Vec<u32>,
    split_condition: Vec<f32>,
    default_left: Vec<bool>,
}

impl Tree {
    fn leaf(&self, x: &[f32]) -> Result<f32> {
        let mut node = 0usize;
        // A tree with n nodes has depth < n; bound the walk to reject cyclic input.
        for _ in 0..=self.left.len() {
            let l = self.left[node];
            if l < 0 {
                return Ok(self.split_condition[node]);
            }
            let fidx = self.split_index[node] as usize;
            let v = x
                .get(fidx)
                .copied()
                .ok_or_else(|| FraudError::Model(format!("feature index {fidx} out of range")))?;
            let go_left = if v.is_nan() {
                self.default_left[node]
            } else {
                v < self.split_condition[node]
            };
            let next = if go_left { l } else { self.right[node] };
            node = usize::try_from(next)
                .ok()
                .filter(|n| *n < self.left.len())
                .ok_or_else(|| FraudError::Model(format!("bad child index {next}")))?;
        }
        Err(FraudError::Model("tree walk did not terminate".into()))
    }
}

#[derive(Clone, Debug)]
pub struct XgbModel {
    trees: Vec<Tree>,
    base_margin: f32,
    num_feature: usize,
}

fn as_str_number(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => {
            let t = s.trim().trim_start_matches('[').trim_end_matches(']');
            t.split(',').next()?.trim().parse().ok()
        }
        Value::Array(a) => a.first().and_then(as_str_number),
        _ => None,
    }
}

fn arr<'a>(tree: &'a Value, key: &str) -> Result<&'a Vec<Value>> {
    tree.get(key)
        .and_then(Value::as_array)
        .ok_or_else(|| FraudError::Model(format!("tree is missing array `{key}`")))
}

fn ints(tree: &Value, key: &str) -> Result<Vec<i64>> {
    arr(tree, key)?
        .iter()
        .map(|v| {
            v.as_i64()
                .or_else(|| v.as_bool().map(i64::from))
                .ok_or_else(|| FraudError::Model(format!("non-integer in `{key}`")))
        })
        .collect()
}

impl XgbModel {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path).map_err(|e| FraudError::io(path, e))?;
        Self::from_json(&text)
    }

    pub fn from_json(text: &str) -> Result<Self> {
        let root: Value = serde_json::from_str(text)?;
        let learner = root
            .get("learner")
            .ok_or_else(|| FraudError::Model("missing `learner`".into()))?;
        let objective = learner
            .pointer("/objective/name")
            .and_then(Value::as_str)
            .unwrap_or("");
        if objective != "binary:logistic" && objective != "reg:logistic" {
            return Err(FraudError::Model(format!(
                "unsupported objective {objective:?} (need binary:logistic)"
            )));
        }
        let param = learner
            .get("learner_model_param")
            .ok_or_else(|| FraudError::Model("missing `learner_model_param`".into()))?;
        let num_class = param
            .get("num_class")
            .and_then(as_str_number)
            .unwrap_or(0.0);
        let num_target = param
            .get("num_target")
            .and_then(as_str_number)
            .unwrap_or(1.0);
        if num_class > 1.0 || num_target > 1.0 {
            return Err(FraudError::Model(
                "multi-class / multi-target models are not supported".into(),
            ));
        }
        let num_feature = param
            .get("num_feature")
            .and_then(as_str_number)
            .ok_or_else(|| FraudError::Model("missing num_feature".into()))?
            as usize;
        let base_score = param
            .get("base_score")
            .and_then(as_str_number)
            .ok_or_else(|| FraudError::Model("missing base_score".into()))?
            as f32;
        if !(base_score > 0.0 && base_score < 1.0) {
            return Err(FraudError::Model(format!(
                "base_score {base_score} not in (0,1)"
            )));
        }
        let base_margin = -((1.0f32 / base_score) - 1.0).ln();

        let booster = learner
            .get("gradient_booster")
            .ok_or_else(|| FraudError::Model("missing gradient_booster".into()))?;
        let name = booster.get("name").and_then(Value::as_str).unwrap_or("");
        if name != "gbtree" {
            return Err(FraudError::Model(format!("unsupported booster {name:?}")));
        }
        let trees_json = booster
            .pointer("/model/trees")
            .and_then(Value::as_array)
            .ok_or_else(|| FraudError::Model("missing model.trees".into()))?;
        let mut trees = Vec::with_capacity(trees_json.len());
        for t in trees_json {
            if let Ok(st) = ints(t, "split_type")
                && st.iter().any(|v| *v != 0)
            {
                return Err(FraudError::Model(
                    "categorical splits are not supported".into(),
                ));
            }
            let left = ints(t, "left_children")?;
            let right = ints(t, "right_children")?;
            let split_index = ints(t, "split_indices")?;
            let default_left = ints(t, "default_left")?;
            let split_condition: Vec<f32> = arr(t, "split_conditions")?
                .iter()
                .map(|v| {
                    v.as_f64()
                        .map(|f| f as f32)
                        .ok_or_else(|| FraudError::Model("non-number split condition".into()))
                })
                .collect::<Result<_>>()?;
            let n = left.len();
            if n == 0
                || right.len() != n
                || split_index.len() != n
                || default_left.len() != n
                || split_condition.len() != n
            {
                return Err(FraudError::Model("inconsistent tree array lengths".into()));
            }
            trees.push(Tree {
                left: left.iter().map(|v| *v as i32).collect(),
                right: right.iter().map(|v| *v as i32).collect(),
                split_index: split_index.iter().map(|v| *v as u32).collect(),
                split_condition,
                default_left: default_left.iter().map(|v| *v != 0).collect(),
            });
        }
        Ok(Self {
            trees,
            base_margin,
            num_feature,
        })
    }

    pub fn num_trees(&self) -> usize {
        self.trees.len()
    }

    pub fn num_feature(&self) -> usize {
        self.num_feature
    }

    /// Raw margin (log-odds).
    pub fn margin(&self, x: &[f32]) -> Result<f32> {
        let mut m = self.base_margin;
        for t in &self.trees {
            m += t.leaf(x)?;
        }
        Ok(m)
    }

    /// Probability of the positive class. Malformed input (wrong length) yields NaN.
    pub fn predict(&self, x: &[f32]) -> f32 {
        match self.margin(x) {
            Ok(m) => 1.0 / (1.0 + (-m).exp()),
            Err(_) => f32::NAN,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TINY: &str = r#"{
      "learner": {
        "learner_model_param": {"base_score": "[5E-1]", "num_class": "0", "num_feature": "2", "num_target": "1"},
        "objective": {"name": "binary:logistic"},
        "gradient_booster": {"name": "gbtree", "model": {"trees": [
          {"left_children": [1, -1, -1], "right_children": [2, -1, -1], "split_indices": [0, 0, 0],
           "split_conditions": [0.5, -1.0, 2.0], "default_left": [1, 0, 0], "split_type": [0, 0, 0]},
          {"left_children": [1, -1, -1], "right_children": [2, -1, -1], "split_indices": [1, 0, 0],
           "split_conditions": [10.0, 0.25, -0.25], "default_left": [false, false, false]}
        ]}}
      }
    }"#;

    #[test]
    fn walks_trees_like_xgboost() -> Result<()> {
        let m = XgbModel::from_json(TINY)?;
        assert_eq!(m.num_trees(), 2);
        // x0 < 0.5 → -1.0 ; x1 < 10 → 0.25 ; base margin 0.
        assert!((m.margin(&[0.0, 0.0])? - (-0.75)).abs() < 1e-7);
        // x0 == split goes right (strict <).
        assert!((m.margin(&[0.5, 10.0])? - 1.75).abs() < 1e-7);
        // NaN follows default_left.
        assert!((m.margin(&[f32::NAN, f32::NAN])? - (-1.25)).abs() < 1e-7);
        let p = m.predict(&[0.5, 10.0]);
        assert!((p - 1.0 / (1.0 + (-1.75f32).exp())).abs() < 1e-7);
        Ok(())
    }

    #[test]
    fn rejects_unsupported_models() {
        let bad = TINY.replace("binary:logistic", "multi:softprob");
        assert!(XgbModel::from_json(&bad).is_err());
        let cat = TINY.replace("\"split_type\": [0, 0, 0]", "\"split_type\": [1, 0, 0]");
        assert!(XgbModel::from_json(&cat).is_err());
    }
}

/// Compare the model with a `train.py` predictions CSV (20 features, `label`, `prediction`).
/// Returns the row count and the largest |Rust - Python| probability difference.
pub fn compare_predictions(model: &XgbModel, csv_path: &Path) -> Result<(usize, f64)> {
    let mut r = csv::Reader::from_path(csv_path).map_err(|e| FraudError::Data(e.to_string()))?;
    let mut n = 0;
    let mut worst = 0f64;
    for rec in r.records() {
        let rec = rec.map_err(|e| FraudError::Data(e.to_string()))?;
        let vals: Vec<f64> = rec
            .iter()
            .map(|s| {
                s.parse::<f64>()
                    .map_err(|_| FraudError::Data(format!("bad number {s:?}")))
            })
            .collect::<Result<_>>()?;
        if vals.len() < model.num_feature() + 2 {
            return Err(FraudError::Data(format!(
                "row {} has {} columns, expected {} features + label + prediction",
                n + 2,
                vals.len(),
                model.num_feature()
            )));
        }
        let nf = model.num_feature();
        let x: Vec<f32> = vals[..nf].iter().map(|v| *v as f32).collect();
        let got = f64::from(model.predict(&x));
        worst = worst.max((got - vals[nf + 1]).abs());
        n += 1;
    }
    Ok((n, worst))
}

#[cfg(test)]
mod python_parity {
    use super::*;

    /// Model trained by `bench/fraud/model/train.py` (pinned container) on synthetic features;
    /// the CSV holds 1000 test rows with XGBoost's own predictions. Rust must agree to 1e-6.
    #[test]
    fn matches_python_predictions() -> Result<()> {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/xgb");
        let model = XgbModel::load(&dir.join("model.json"))?;
        assert_eq!(model.num_feature(), 20);
        let (n, worst) = compare_predictions(&model, &dir.join("test_predictions.csv"))?;
        assert_eq!(n, 1000);
        println!("xgboost parity: {n} rows, max |rust - python| = {worst:e}");
        assert!(worst <= 1e-6, "max |rust - python| = {worst}");
        Ok(())
    }
}
