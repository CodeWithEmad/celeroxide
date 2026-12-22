pub struct Histogram {
    /// Per-bucket counts, made cumulative on render. The last one is `+Inf`.
    pub counts: Box<[u64]>,
    pub sum: f64,
}

impl Histogram {
    pub fn observe(slot: &mut Option<Self>, bounds: &[f64], value: f64) {
        let h = slot.get_or_insert_with(|| Self {
            counts: vec![0; bounds.len() + 1].into(),
            sum: 0.0,
        });
        h.counts[bounds.partition_point(|b| *b < value)] += 1;
        h.sum += value;
    }
}
