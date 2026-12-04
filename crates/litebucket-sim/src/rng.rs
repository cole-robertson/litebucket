use sha2::{Digest, Sha256};

/// Deterministic SplitMix64 PRNG so every seed replays byte-for-byte identically.
#[derive(Debug, Clone)]
pub struct SimRng {
    state: u64,
}

impl SimRng {
    pub fn new(seed: u64) -> Self {
        Self {
            state: seed.wrapping_add(0x9E37_79B9_7F4A_7C15),
        }
    }

    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub fn gen_range(&mut self, upper: usize) -> usize {
        if upper <= 1 {
            return 0;
        }
        (self.next_u64() as usize) % upper
    }

    pub fn gen_range_i64(&mut self, lo: i64, hi_exclusive: i64) -> i64 {
        let span = (hi_exclusive - lo).max(1) as u64;
        lo + (self.next_u64() % span) as i64
    }

    /// Returns true with probability `num / denom`.
    pub fn chance(&mut self, num: u64, denom: u64) -> bool {
        if num == 0 {
            return false;
        }
        (self.next_u64() % denom) < num
    }
}

/// Records deterministic trace lines and computes a SHA-256 digest for exact replay verification.
#[derive(Debug, Default)]
pub struct TraceLog {
    hasher: Sha256,
    keep_lines: bool,
    pub lines: Vec<String>,
    pub step_count: usize,
}

impl TraceLog {
    pub fn new(keep_lines: bool) -> Self {
        Self {
            hasher: Sha256::new(),
            keep_lines,
            lines: Vec::new(),
            step_count: 0,
        }
    }

    pub fn record(&mut self, line: impl AsRef<str>) {
        let s = line.as_ref();
        self.step_count += 1;
        self.hasher.update(s.as_bytes());
        self.hasher.update(b"\n");
        if self.keep_lines {
            self.lines.push(s.to_string());
        }
    }

    pub fn digest_hex(&self) -> String {
        hex::encode(self.hasher.clone().finalize())
    }
}
