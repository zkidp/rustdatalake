//! W1 rules and scoring (FRAUD.md "W1 规则与评分"; thresholds in the profile `[w1]` section).

use serde::{Deserialize, Serialize};

use crate::{
    event::{Txn, Verdict},
    features::{WindowFeatures, model_vector},
    history::AccountProfile,
    xgb::XgbModel,
};

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RuleConfig {
    /// `velocity_1m`: review when the 1-minute count is at least this.
    pub velocity_1m_min: i64,
    /// `big_amount_new_device`: decline when amount >= avg × this and the device is new.
    pub big_amount_multiple: i64,
    /// `card_testing`: decline when the 10-minute small-amount count is at least this.
    pub card_testing_min_small: i64,
    /// `geo_jump`: review when the city differs from the last one within this many ms.
    pub geo_jump_window_ms: i64,
    /// `model_score`: review when the score is at least this.
    pub score_review_threshold: f64,
}

impl Default for RuleConfig {
    fn default() -> Self {
        Self {
            velocity_1m_min: 5,
            big_amount_multiple: 10,
            card_testing_min_small: 3,
            geo_jump_window_ms: 1_800_000,
            score_review_threshold: 0.8,
        }
    }
}

/// Scoring model: XGBoost JSON when available, otherwise the built-in logistic regression.
#[derive(Clone, Debug)]
pub enum Scorer {
    Logistic,
    Xgb(XgbModel),
}

impl Scorer {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Logistic => "logistic-fallback",
            Self::Xgb(_) => "xgboost",
        }
    }

    pub fn score(&self, x: &[f32; 20]) -> f64 {
        match self {
            Self::Logistic => logistic_fallback(x),
            Self::Xgb(m) => f64::from(m.predict(x)),
        }
    }
}

/// Fixed-weight logistic regression used only when no model file is given (smoke runs).
fn logistic_fallback(x: &[f32; 20]) -> f64 {
    let f = |i: usize| f64::from(x[i]);
    let z = -6.0
        + 0.6 * f(1) // cnt_1m
        + 0.9 * f(6) // small_10m
        + 0.25 * f(14).min(20.0) // amount_ratio
        + 1.5 * f(15) // new_device
        + 1.0 * f(12) // city_changed
        + 0.8 * f(16); // new_city
    1.0 / (1.0 + (-z).exp())
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Decision {
    pub decision: Verdict,
    /// Fired rule names in fixed order: velocity_1m, big_amount_new_device, card_testing,
    /// geo_jump, model_score.
    pub rules: Vec<String>,
    pub score: f64,
}

pub fn decide(
    txn: &Txn,
    w: &WindowFeatures,
    profile: Option<&AccountProfile>,
    scorer: &Scorer,
    cfg: &RuleConfig,
) -> Decision {
    let mut rules = Vec::new();
    let mut verdict = Verdict::Approve;
    let mut raise = |v: Verdict, name: &str, rules: &mut Vec<String>| {
        rules.push(name.to_owned());
        verdict = verdict.max(v);
    };
    if w.cnt_1m >= cfg.velocity_1m_min {
        raise(Verdict::Review, "velocity_1m", &mut rules);
    }
    if let Some(p) = profile
        && p.avg_amount_cents > 0
        && txn.amount_cents >= p.avg_amount_cents.saturating_mul(cfg.big_amount_multiple)
        && !p.devices.contains(&txn.device_id)
    {
        raise(Verdict::Decline, "big_amount_new_device", &mut rules);
    }
    if w.small_10m >= cfg.card_testing_min_small {
        raise(Verdict::Decline, "card_testing", &mut rules);
    }
    if let (Some(last_t), Some(last_city)) = (w.last_event_time, w.last_city_id)
        && last_city != txn.city_id
        && txn.event_time - last_t < cfg.geo_jump_window_ms
    {
        raise(Verdict::Review, "geo_jump", &mut rules);
    }
    let score = scorer.score(&model_vector(txn, w, profile));
    if score >= cfg.score_review_threshold {
        raise(Verdict::Review, "model_score", &mut rules);
    }
    Decision {
        decision: verdict,
        rules,
        score,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn txn(amount: i64, device: i64, city: i64, t: i64) -> Txn {
        Txn {
            txn_id: 1,
            event_time: t,
            account_id: 1,
            merchant_id: 1,
            category: "grocery_pos".into(),
            amount_cents: amount,
            city_id: city,
            device_id: device,
            channel: "pos".into(),
        }
    }

    fn profile() -> AccountProfile {
        AccountProfile {
            account_id: 1,
            avg_amount_cents: 1_000,
            devices: vec![7],
            cities: vec![3],
        }
    }

    const T: i64 = 1_765_238_400_000;

    #[test]
    fn quiet_transaction_is_approved() {
        let d = decide(
            &txn(1_000, 7, 3, T),
            &WindowFeatures::default(),
            Some(&profile()),
            &Scorer::Logistic,
            &RuleConfig::default(),
        );
        assert_eq!(d.decision, Verdict::Approve);
        assert!(d.rules.is_empty());
        assert!(d.score < 0.01);
    }

    #[test]
    fn velocity_reviews_at_threshold() {
        let w = WindowFeatures {
            cnt_1m: 5,
            ..WindowFeatures::default()
        };
        let d = decide(
            &txn(1_000, 7, 3, T),
            &w,
            Some(&profile()),
            &Scorer::Logistic,
            &RuleConfig::default(),
        );
        assert_eq!(d.decision, Verdict::Review);
        assert_eq!(d.rules, vec!["velocity_1m"]);
        let w4 = WindowFeatures { cnt_1m: 4, ..w };
        let d4 = decide(
            &txn(1_000, 7, 3, T),
            &w4,
            Some(&profile()),
            &Scorer::Logistic,
            &RuleConfig::default(),
        );
        assert!(!d4.rules.contains(&"velocity_1m".to_string()));
    }

    #[test]
    fn big_amount_needs_new_device_and_profile() {
        let cfg = RuleConfig::default();
        let w = WindowFeatures::default();
        let known = decide(
            &txn(10_000, 7, 3, T),
            &w,
            Some(&profile()),
            &Scorer::Logistic,
            &cfg,
        );
        assert!(!known.rules.contains(&"big_amount_new_device".to_string()));
        let new = decide(
            &txn(10_000, 8, 3, T),
            &w,
            Some(&profile()),
            &Scorer::Logistic,
            &cfg,
        );
        assert_eq!(new.decision, Verdict::Decline);
        assert!(new.rules.contains(&"big_amount_new_device".to_string()));
        let just_below = decide(
            &txn(9_999, 8, 3, T),
            &w,
            Some(&profile()),
            &Scorer::Logistic,
            &cfg,
        );
        assert!(
            !just_below
                .rules
                .contains(&"big_amount_new_device".to_string())
        );
        let no_profile = decide(&txn(10_000, 8, 3, T), &w, None, &Scorer::Logistic, &cfg);
        assert!(
            !no_profile
                .rules
                .contains(&"big_amount_new_device".to_string())
        );
    }

    #[test]
    fn card_testing_and_geo_jump() {
        let cfg = RuleConfig::default();
        let w = WindowFeatures {
            small_10m: 3,
            last_event_time: Some(T - 1_799_999),
            last_city_id: Some(4),
            ..WindowFeatures::default()
        };
        let d = decide(
            &txn(1_000, 7, 3, T),
            &w,
            Some(&profile()),
            &Scorer::Logistic,
            &cfg,
        );
        assert_eq!(d.decision, Verdict::Decline);
        assert_eq!(
            d.rules[..2],
            ["card_testing".to_string(), "geo_jump".to_string()]
        );
        let far = WindowFeatures {
            small_10m: 0,
            last_event_time: Some(T - 1_800_000),
            ..w
        };
        let d2 = decide(
            &txn(1_000, 7, 3, T),
            &far,
            Some(&profile()),
            &Scorer::Logistic,
            &cfg,
        );
        assert!(!d2.rules.contains(&"geo_jump".to_string()));
    }

    #[test]
    fn score_threshold_reviews() {
        let cfg = RuleConfig {
            score_review_threshold: 0.0,
            ..RuleConfig::default()
        };
        let d = decide(
            &txn(1_000, 7, 3, T),
            &WindowFeatures::default(),
            None,
            &Scorer::Logistic,
            &cfg,
        );
        assert_eq!(d.decision, Verdict::Review);
        assert_eq!(d.rules, vec!["model_score"]);
    }
}
