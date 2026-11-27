use std::fmt;

use crate::args::parse_size;

/// Object sizes drawn by weight; the size of key `i` is a pure function of `i`, so a `get` run
/// finds every key at the size a `put` run gave it.
#[derive(Clone, Debug, PartialEq)]
pub struct SizeMix {
    classes: Vec<Class>,
}

#[derive(Clone, Debug, PartialEq)]
struct Class {
    size: u64,
    weight: f64,
    /// Upper bound of this class in [0, 1) after normalizing the weights
    upto: f64,
}

impl SizeMix {
    pub fn fixed(size: u64) -> Self {
        Self {
            classes: vec![Class {
                size,
                weight: 1.0,
                upto: 1.0,
            }],
        }
    }

    /// Parses `SIZE:WEIGHT,...`, e.g. `5000:70,5MiB:25,64000000:4,1GiB:1`.
    pub fn parse(s: &str) -> Result<Self, String> {
        let mut classes: Vec<Class> = Vec::new();
        for item in s.split(',').map(str::trim).filter(|i| !i.is_empty()) {
            let (size, weight) = item
                .split_once(':')
                .ok_or_else(|| format!("{item:?}: expected SIZE:WEIGHT"))?;
            let size = parse_size(size)?;
            let weight: f64 = weight
                .trim()
                .parse()
                .map_err(|_| format!("{item:?}: weight is not a number"))?;
            if !(weight.is_finite() && weight > 0.0) {
                return Err(format!("{item:?}: weight must be positive"));
            }
            if classes.iter().any(|c| c.size == size) {
                return Err(format!("size {size} appears twice"));
            }
            classes.push(Class {
                size,
                weight,
                upto: 0.0,
            });
        }
        if classes.is_empty() {
            return Err("empty size mix".to_owned());
        }
        let total: f64 = classes.iter().map(|c| c.weight).sum();
        let mut acc = 0.0;
        for c in &mut classes {
            acc += c.weight / total;
            c.upto = acc;
        }
        if let Some(last) = classes.last_mut() {
            last.upto = 1.0;
        }
        Ok(Self { classes })
    }

    pub fn is_fixed(&self) -> bool {
        self.classes.len() == 1
    }

    pub fn sizes(&self) -> impl Iterator<Item = u64> + '_ {
        self.classes.iter().map(|c| c.size)
    }

    /// Index of the size class of key `index`.
    pub fn class(&self, index: u64) -> usize {
        if self.is_fixed() {
            return 0;
        }
        let u = (splitmix64(index) >> 11) as f64 / (1u64 << 53) as f64;
        self.classes
            .iter()
            .position(|c| u < c.upto)
            .unwrap_or(self.classes.len() - 1)
    }
}

impl fmt::Display for SizeMix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, c) in self.classes.iter().enumerate() {
            if i > 0 {
                f.write_str(",")?;
            }
            write!(f, "{}:{}", c.size, c.weight)?;
        }
        Ok(())
    }
}

fn splitmix64(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_sizes_and_weights() {
        let mix = SizeMix::parse("5000:70, 5MiB:25,64000000:4,1GiB:1").unwrap();
        assert_eq!(
            mix.sizes().collect::<Vec<_>>(),
            [5000, 5 << 20, 64_000_000, 1 << 30]
        );
        assert!(!mix.is_fixed());
        assert_eq!(
            mix.to_string(),
            "5000:70,5242880:25,64000000:4,1073741824:1"
        );
        let fractional = SizeMix::parse("1:0.5,2:0.5").unwrap();
        assert_eq!(fractional.classes[0].upto, 0.5);
    }

    #[test]
    fn rejects_bad_mixes() {
        for bad in [
            "",
            "5000",
            "5000:0",
            "5000:-1",
            "5000:x",
            "5TB:1",
            "5000:1,5000:2",
            "5000:inf",
        ] {
            assert!(SizeMix::parse(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn classes_follow_the_weights() {
        let mix = SizeMix::parse("5000:70,5000000:25,64000000:4,1000000000:1").unwrap();
        let n = 200_000;
        let mut counts = [0u64; 4];
        for i in 0..n {
            counts[mix.class(i)] += 1;
        }
        for (count, want) in counts.iter().zip([0.70, 0.25, 0.04, 0.01]) {
            let got = *count as f64 / n as f64;
            assert!((got - want).abs() < want * 0.05 + 0.001, "{counts:?}");
        }
    }

    #[test]
    fn class_is_a_function_of_the_key() {
        let mix = SizeMix::parse("1:1,2:1,3:1").unwrap();
        for i in 0..1000 {
            assert_eq!(mix.class(i), mix.class(i));
        }
        let fixed = SizeMix::fixed(4096);
        assert!(fixed.is_fixed());
        assert!((0..100).all(|i| fixed.class(i) == 0));
    }
}
