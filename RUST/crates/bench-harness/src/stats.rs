#[derive(Debug, Clone, Copy, Default)]
pub struct OlsResult {
    pub slope_per_hour: f64,
    pub ci95_low: f64,
    pub ci95_high: f64,
    pub r2: f64,
    #[allow(dead_code)]
    pub t_stat: f64,
    pub p_value: f64,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct Quantiles {
    pub min: f64,
    pub p50: f64,
    pub p90: f64,
    pub p95: f64,
    pub p99: f64,
    pub p999: f64,
    pub max: f64,
    pub mean: f64,
}

/// Ordinary Least Squares regression of `ys` (e.g. MB) against `xs` (seconds),
/// returning slope and 95% confidence interval in units per hour.
pub fn ols_regression(xs: &[f64], ys: &[f64]) -> OlsResult {
    let n = xs.len().min(ys.len());
    if n < 3 {
        return OlsResult {
            p_value: 1.0,
            ..Default::default()
        };
    }

    let nf = n as f64;
    let x_hours: Vec<f64> = xs[..n].iter().map(|&x| x / 3600.0).collect();
    let mean_x = x_hours.iter().sum::<f64>() / nf;
    let mean_y = ys[..n].iter().sum::<f64>() / nf;

    let mut sxx = 0.0;
    let mut syy = 0.0;
    let mut sxy = 0.0;
    for i in 0..n {
        let dx = x_hours[i] - mean_x;
        let dy = ys[i] - mean_y;
        sxx += dx * dx;
        syy += dy * dy;
        sxy += dx * dy;
    }

    if sxx <= 1e-18 {
        return OlsResult {
            p_value: 1.0,
            ..Default::default()
        };
    }

    let slope = sxy / sxx;
    let intercept = mean_y - slope * mean_x;

    let mut sse = 0.0;
    for i in 0..n {
        let pred = intercept + slope * x_hours[i];
        let err = ys[i] - pred;
        sse += err * err;
    }

    let df = nf - 2.0;
    let s2 = (sse / df).max(0.0);
    let se_slope = (s2 / sxx).sqrt();
    let r2 = if syy > 1e-18 {
        (1.0 - sse / syy).clamp(0.0, 1.0)
    } else {
        0.0
    };

    let (t_stat, p_value) = if se_slope > 1e-15 {
        let t = slope / se_slope;
        let p = two_tailed_normal_p(t.abs());
        (t, p)
    } else if slope.abs() > 1e-15 {
        (f64::INFINITY * slope.signum(), 0.0)
    } else {
        (0.0, 1.0)
    };

    let t_crit = t_critical_95(n - 2);
    let margin = t_crit * se_slope;

    OlsResult {
        slope_per_hour: slope,
        ci95_low: slope - margin,
        ci95_high: slope + margin,
        r2,
        t_stat,
        p_value,
    }
}

pub fn quantiles(vals: &[f64]) -> Quantiles {
    if vals.is_empty() {
        return Quantiles::default();
    }
    let mut sorted: Vec<f64> = vals.iter().copied().filter(|v| v.is_finite()).collect();
    if sorted.is_empty() {
        return Quantiles::default();
    }
    sorted.sort_by(|a, b| a.total_cmp(b));

    let n = sorted.len();
    let mean = sorted.iter().sum::<f64>() / (n as f64);

    Quantiles {
        min: sorted[0],
        p50: percentile_sorted(&sorted, 0.50),
        p90: percentile_sorted(&sorted, 0.90),
        p95: percentile_sorted(&sorted, 0.95),
        p99: percentile_sorted(&sorted, 0.99),
        p999: percentile_sorted(&sorted, 0.999),
        max: sorted[n - 1],
        mean,
    }
}

fn percentile_sorted(sorted: &[f64], q: f64) -> f64 {
    let n = sorted.len();
    if n == 1 {
        return sorted[0];
    }
    let pos = q.clamp(0.0, 1.0) * ((n - 1) as f64);
    let lo = pos.floor() as usize;
    let hi = pos.ceil() as usize;
    let frac = pos - (lo as f64);
    sorted[lo] * (1.0 - frac) + sorted[hi] * frac
}

/// Two-sample Mann-Whitney U test returning `(u_stat, z_score, p_value)`.
pub fn mann_whitney_u(a: &[f64], b: &[f64]) -> (f64, f64, f64) {
    let n1 = a.len();
    let n2 = b.len();
    if n1 == 0 || n2 == 0 {
        return (0.0, 0.0, 1.0);
    }

    let mut combined: Vec<(f64, usize)> = Vec::with_capacity(n1 + n2);
    for &v in a {
        if v.is_finite() {
            combined.push((v, 0));
        }
    }
    for &v in b {
        if v.is_finite() {
            combined.push((v, 1));
        }
    }

    let n1 = combined.iter().filter(|x| x.1 == 0).count();
    let n2 = combined.iter().filter(|x| x.1 == 1).count();
    if n1 == 0 || n2 == 0 {
        return (0.0, 0.0, 1.0);
    }

    combined.sort_by(|x, y| x.0.total_cmp(&y.0));

    let total = combined.len();
    let mut r1 = 0.0;
    let mut tie_correction_sum = 0.0;
    let mut i = 0;
    while i < total {
        let mut j = i + 1;
        while j < total && combined[j].0 == combined[i].0 {
            j += 1;
        }
        let count = j - i;
        let avg_rank = ((i + 1 + j) as f64) / 2.0;
        for item in &combined[i..j] {
            if item.1 == 0 {
                r1 += avg_rank;
            }
        }
        if count > 1 {
            let t = count as f64;
            tie_correction_sum += t * t * t - t;
        }
        i = j;
    }

    let n1f = n1 as f64;
    let n2f = n2 as f64;
    let u1 = r1 - (n1f * (n1f + 1.0)) / 2.0;
    let u2 = n1f * n2f - u1;
    let u_stat = u1.min(u2);

    let nf = (n1 + n2) as f64;
    let mean_u = (n1f * n2f) / 2.0;
    let var_u = (n1f * n2f / 12.0) * ((nf + 1.0) - tie_correction_sum / (nf * (nf - 1.0)));

    if var_u <= 1e-18 {
        return (u_stat, 0.0, 1.0);
    }

    let z_score = (u1 - mean_u) / var_u.sqrt();
    let p_value = two_tailed_normal_p(z_score.abs());
    (u_stat, z_score, p_value)
}

fn t_critical_95(df: usize) -> f64 {
    match df {
        0 | 1 => 12.706,
        2 => 4.303,
        3 => 3.182,
        4 => 2.776,
        5 => 2.571,
        6 => 2.447,
        7 => 2.365,
        8 => 2.306,
        9 => 2.262,
        10 => 2.228,
        11..=15 => 2.131,
        16..=20 => 2.086,
        21..=30 => 2.042,
        _ => 1.960 + 2.4 / (df as f64),
    }
}

fn two_tailed_normal_p(z_abs: f64) -> f64 {
    if !z_abs.is_finite() {
        return 0.0;
    }
    let p = erfc_approx(z_abs / std::f64::consts::SQRT_2);
    p.clamp(0.0, 1.0)
}

/// Abramowitz & Stegun 7.1.26 complementary error function approximation.
fn erfc_approx(x: f64) -> f64 {
    let t = 1.0 / (1.0 + 0.3275911 * x);
    let poly = t
        * (0.254829592
            + t * (-0.284496736
                + t * (1.421413741 + t * (-1.453152027 + t * 1.061405429))));
    poly * (-x * x).exp()
}
