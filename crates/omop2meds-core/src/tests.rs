#[cfg(test)]
mod tests {
    use crate::{
        parse_compression, ConvertConfig, OutputConfig, ProjectConfig, SourceConfig, SplitStrategy,
    };

    fn test_cfg() -> ConvertConfig {
        ConvertConfig {
            project: ProjectConfig {
                dataset_name: "test".into(),
                dataset_version: "1".into(),
                omop_version: "5.4".into(),
                meds_version: "0.4.1".into(),
            },
            source: SourceConfig {
                duckdb_path: "test.duckdb".into(),
                event_schema: "main".into(),
                vocab_schema: "main".into(),
                table_prefix: String::new(),
                duckdb_encryption_key: None,
                duckdb_attach_alias: "encrypted".into(),
            },
            conversion: Default::default(),
            split: Default::default(),
            cache: Default::default(),
            output: OutputConfig {
                path: "out".into(),
                overwrite: false,
                compression: "zstd".into(),
                row_group_size: 131_072,
            },
        }
    }

    #[test]
    fn stable_split_hash_is_in_unit_interval() {
        let u = crate::stable_unit_interval(42, 123);
        assert!((0.0..=1.0).contains(&u));
        assert_eq!(u, crate::stable_unit_interval(42, 123));
    }

    #[test]
    fn random_split_ratios_must_sum_to_one() {
        let mut cfg = test_cfg();
        cfg.split.strategy = SplitStrategy::Random;
        cfg.split.train_ratio = 0.5;
        cfg.split.tuning_ratio = 0.2;
        cfg.split.held_out_ratio = 0.2;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn rejects_zero_buckets() {
        let mut cfg = test_cfg();
        cfg.conversion.num_buckets = 0;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn rejects_empty_duckdb_encryption_key() {
        let mut cfg = test_cfg();
        cfg.source.duckdb_encryption_key = Some(String::new());
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn finite_f32_drops_values_meds_tab_rejects() {
        use std::sync::Arc;

        use arrow::array::Float64Array;
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;

        use crate::arrow_ext::BatchView;

        let values = Float64Array::from(vec![
            Some(140.0),
            Some(1e39),
            Some(f64::INFINITY),
            Some(f64::NAN),
            None,
        ]);
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Float64, true)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(values)]).unwrap();
        let view = BatchView::new(&batch);
        let got: Vec<_> = (0..batch.num_rows())
            .map(|row| view.finite_f32("v", row))
            .collect();
        assert_eq!(got, vec![Some(140.0), None, None, None, None]);
    }

    #[test]
    fn numeric_values_read_decimals_and_integers() {
        use std::sync::Arc;

        use arrow::array::{ArrayRef, Decimal128Array, Int16Array, UInt8Array};
        use arrow::record_batch::RecordBatch;

        use crate::arrow_ext::BatchView;

        let decimal = Decimal128Array::from(vec![Some(140_125), Some(-5), None])
            .with_precision_and_scale(18, 3)
            .unwrap();
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("decimal", Arc::new(decimal)),
            (
                "small",
                Arc::new(Int16Array::from(vec![Some(-7), Some(0), None])),
            ),
            (
                "tiny",
                Arc::new(UInt8Array::from(vec![Some(200), None, Some(1)])),
            ),
        ];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let view = BatchView::new(&batch);
        let read = |name| {
            (0..batch.num_rows())
                .map(|row| view.finite_f32(name, row))
                .collect::<Vec<_>>()
        };
        assert_eq!(read("decimal"), vec![Some(140.125), Some(-0.005), None]);
        assert_eq!(read("small"), vec![Some(-7.0), Some(0.0), None]);
        assert_eq!(read("tiny"), vec![Some(200.0), None, Some(1.0)]);
    }

    #[test]
    fn accepts_supported_compression() {
        assert!(parse_compression("zstd").is_ok());
        assert!(parse_compression("snappy").is_ok());
        assert!(parse_compression("not-real").is_err());
    }
}
