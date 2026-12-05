/// Sixteen buckets per power of two. Percentiles use the inclusive upper
/// bound (exact below 32µs, at most 6.25% high thereafter); max is exact.
pub(super) struct Latency {
    bins: [u64; 64 * 16],
    count: u64,
    pub(super) max: u64,
}

impl Default for Latency {
    fn default() -> Self {
        Self {
            bins: [0; 64 * 16],
            count: 0,
            max: 0,
        }
    }
}

impl Latency {
    pub(super) fn record(&mut self, us: u64) {
        let shift = us.checked_ilog2().unwrap_or(0).saturating_sub(4);
        let bucket = shift as usize * 16 + (us >> shift) as usize;
        self.bins[bucket] += 1;
        self.count += 1;
        self.max = self.max.max(us);
    }

    pub(super) fn percentile(&self, percent: u8) -> u64 {
        let mut rank = (self.count.saturating_sub(1) as u128 * percent as u128 / 100) as u64;
        for (i, &n) in self.bins.iter().enumerate() {
            if rank < n {
                let shift = (i / 16).saturating_sub(1);
                let low = ((i - shift * 16) as u64) << shift;
                return (low | ((1 << shift) - 1)).min(self.max);
            }
            rank -= n;
        }
        0
    }
}

#[test]
fn weighted_percentiles_and_max_cover_the_whole_microsecond_range() {
    let mut h = Latency::default();
    assert_eq!(h.percentile(99), 0);
    for _ in 0..98 {
        h.record(7);
    }
    h.record(32);
    h.record(u64::MAX);
    assert_eq!(h.percentile(50), 7);
    assert_eq!(h.percentile(99), 33);
    assert_eq!(h.max, u64::MAX);
}
