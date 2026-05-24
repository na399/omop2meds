#[cfg(test)]
mod tests {
    use crate::stable_unit_interval;

    #[test]
    fn stable_split_hash_is_in_unit_interval() {
        let u = stable_unit_interval(42, 123);
        assert!((0.0..=1.0).contains(&u));
        assert_eq!(u, stable_unit_interval(42, 123));
    }
}
