/// Match a candidate table name (e.g. `demo.orders_rw`) against one or more
/// comma-separated glob patterns (e.g. `demo.orders_*`) supporting `*` and `?`.
pub fn matches_any_pattern(patterns: &str, candidate: &str) -> bool {
    patterns
        .split(',')
        .map(str::trim)
        .filter(|pattern| !pattern.is_empty())
        .any(|pattern| matches_glob(pattern, candidate))
}

pub fn matches_glob(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti: usize = 0;

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if let Some(saved_pi) = star_pi {
            pi = saved_pi + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }

    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn glob_matches_expected_tables() {
        assert!(matches_any_pattern("demo.orders_*", "demo.orders_rw"));
        assert!(matches_any_pattern("demo.orders_*", "demo.orders_arroyo"));
        assert!(matches_any_pattern("demo.orders_*", "demo.orders_"));
        assert!(!matches_any_pattern("demo.orders_*", "demo.lineitem"));
        assert!(!matches_any_pattern("demo.orders_*", "other.orders_rw"));
        assert!(matches_any_pattern(
            "demo.orders_*,demo.events_?",
            "demo.events_1"
        ));
        assert!(!matches_any_pattern(
            "demo.orders_*,demo.events_?",
            "demo.events_12"
        ));
    }
}
