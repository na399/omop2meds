use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

use crate::OutputConfig;

#[derive(Debug, Clone)]
pub struct ParquetWriteSettings {
    pub compression: Compression,
    pub row_group_size: usize,
}

impl ParquetWriteSettings {
    pub fn from_output(cfg: &OutputConfig) -> anyhow::Result<Self> {
        Ok(Self {
            compression: parse_compression(&cfg.compression)?,
            row_group_size: cfg.row_group_size.max(1),
        })
    }

    pub fn writer_properties(&self) -> WriterProperties {
        WriterProperties::builder()
            .set_compression(self.compression)
            .set_max_row_group_row_count(Some(self.row_group_size))
            .build()
    }
}

pub fn parse_compression(name: &str) -> anyhow::Result<Compression> {
    match name.to_ascii_lowercase().as_str() {
        "zstd" => Ok(Compression::ZSTD(Default::default())),
        "snappy" => Ok(Compression::SNAPPY),
        "gzip" | "gz" => Ok(Compression::GZIP(Default::default())),
        "lz4" => Ok(Compression::LZ4),
        "uncompressed" | "none" => Ok(Compression::UNCOMPRESSED),
        other => anyhow::bail!("unsupported parquet compression: {other}"),
    }
}
