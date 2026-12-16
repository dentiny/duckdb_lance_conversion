use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, FieldRef, SchemaRef};
use futures::StreamExt;
use open_arrow_access::{
    self as access,
    decompression::{gzip::Gzip, DecompressionLayer},
    file_format::atif::{AtifAccessor, AtifFormat, AtifMediaLayer},
    layers::ParallelReadLayer,
    Accessor, AccessorExt, ByteAccessor, ReadRequest,
};

use super::{is_gzipped, BatchSource, BatchStream, ReadMetrics};
use crate::atif::{StoragePolicy, SOURCE_TYPE, STORAGE_POLICY};
use crate::storage::InputFile;
use crate::{Error, OpendalConfig, Result, S3StorageConfig};

mod bytes;
use bytes::AtifBytes;

const BATCH_SIZE: usize = 256;

pub fn atif_schema() -> SchemaRef {
    fn embedded_field(field: &FieldRef, path: &str) -> FieldRef {
        let policy = match path {
            "steps.message.text" | "steps.observation.results.content.text" => {
                Some(StoragePolicy::Text)
            }
            "steps.message.source.path" | "steps.observation.results.content.source.path" => {
                Some(StoragePolicy::Blob)
            }
            _ => None,
        };
        let data_type = match field.data_type() {
            _ if policy == Some(StoragePolicy::Blob) => DataType::LargeBinary,
            DataType::Struct(fields) => DataType::Struct(
                fields
                    .iter()
                    .map(|child| embedded_field(child, &format!("{path}.{}", child.name())))
                    .collect(),
            ),
            DataType::List(item) => DataType::List(embedded_field(item, path)),
            other => other.clone(),
        };
        let mut field = field.as_ref().clone().with_data_type(data_type);
        if let Some(policy) = policy {
            field
                .metadata_mut()
                .insert(SOURCE_TYPE.into(), "atif".into());
            field
                .metadata_mut()
                .insert(STORAGE_POLICY.into(), policy.as_str().into());
        }
        Arc::new(field)
    }
    let mut schema = atif_arrow::trajectory_schema().as_ref().clone();
    schema.fields = schema
        .fields
        .iter()
        .map(|field| embedded_field(field, field.name()))
        .collect();
    schema.metadata.insert(SOURCE_TYPE.into(), "atif".into());
    Arc::new(schema)
}

/// `json` holds one trajectory and `jsonl` or `ndjson` one per line. Without
/// an explicit format, the file extension decides, looking past a `.gz` suffix.
fn input_format(path: &str, format: Option<&str>) -> Result<AtifFormat> {
    let format = format
        .or_else(|| {
            let mut path = Path::new(path);
            if is_gzipped(path.to_str()?) {
                path = Path::new(path.file_stem()?);
            }
            path.extension()?.to_str()
        })
        .unwrap_or_default()
        .to_ascii_lowercase();
    match format.as_str() {
        "json" => Ok(AtifFormat::Json),
        "jsonl" | "ndjson" => Ok(AtifFormat::JsonLines),
        _ => Err(Error::message(format!(
            "unsupported ATIF format '{format}' for '{path}'; set format to 'json' or 'jsonl'"
        ))),
    }
}

type RemoteMediaReader = Arc<dyn Fn(&str) -> Result<Option<Vec<u8>>> + Send + Sync>;

pub struct AtifSource {
    pub(crate) remote_media: Option<RemoteMediaReader>,
    path: String,
    format: Option<String>,
    s3_config: Option<S3StorageConfig>,
    opendal_config: OpendalConfig,
    projection: Option<Vec<usize>>,
    metrics: Arc<ReadMetrics>,
}

impl AtifSource {
    pub fn new(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            remote_media: None,
            format: None,
            s3_config: None,
            opendal_config: OpendalConfig::default(),
            projection: None,
            metrics: Arc::new(ReadMetrics::default()),
        }
    }

    /// `json` or `jsonl`; inferred from the file extension when unset. A
    /// `.gz` file is decompressed either way.
    pub fn with_format(mut self, format: impl Into<String>) -> Self {
        self.format = Some(format.into());
        self
    }

    pub fn with_s3_config(mut self, config: S3StorageConfig) -> Self {
        self.s3_config = Some(config);
        self
    }

    pub fn with_opendal_config(mut self, config: OpendalConfig) -> Self {
        self.opendal_config = config;
        self
    }

    /// Top-level column indices in output order; empty reads every column.
    pub fn with_projection(mut self, projection: Vec<usize>) -> Self {
        self.projection = Some(projection);
        self
    }

    pub(crate) fn with_metrics(mut self, metrics: Arc<ReadMetrics>) -> Self {
        self.metrics = metrics;
        self
    }
}

impl BatchSource for AtifSource {
    async fn open(self) -> Result<(SchemaRef, BatchStream)> {
        let input = InputFile::open(&self.path, self.s3_config.as_ref(), &self.opendal_config)?;
        let format = input_format(&input.opendal_path, self.format.as_deref())?;
        let full_schema = atif_schema();
        let mut request = ReadRequest::new(input.uri.clone());
        let schema = match self.projection.as_deref().filter(|cols| !cols.is_empty()) {
            Some(columns) => {
                let projected = full_schema.project(columns)?;
                request = request
                    .with_projection(projected.fields().iter().map(|field| field.name().clone()));
                Arc::new(projected)
            }
            None => full_schema,
        };
        let steps = schema.index_of("steps").ok();
        let gzip = is_gzipped(&input.opendal_path);
        let document = AtifBytes::Document(input, self.metrics.clone());
        let bytes: Arc<dyn ByteAccessor> = if gzip {
            Arc::new(document.layer(DecompressionLayer::new(Gzip)))
        } else {
            Arc::new(document)
        };
        let source = AtifAccessor::new(bytes, format);
        let reader = if steps.is_some() {
            // Bound live media to a single trajectory.
            source
                .layer(AtifMediaLayer::new(AtifBytes::Media(Box::new(self))))
                .open(request.with_batch_size(NonZeroUsize::MIN))
                .await
        } else {
            let threads = std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN);
            source
                .layer(ParallelReadLayer::new(threads, NonZeroUsize::MIN))
                .open(request.with_batch_size(NonZeroUsize::new(BATCH_SIZE).unwrap()))
                .await
        }
        .map_err(read_error)?;

        let output = schema.clone();
        let batches = access::into_stream(reader).map(move |batch| -> Result<RecordBatch> {
            let (_, mut columns, _) = batch.map_err(read_error)?.into_parts();
            // Arrow reuses the payload buffers while applying Lance field metadata.
            if let Some(index) = steps {
                columns[index] =
                    arrow_cast::cast(&columns[index], output.field(index).data_type())?;
            }
            Ok(RecordBatch::try_new(output.clone(), columns)?)
        });
        Ok((schema, Box::pin(batches)))
    }
}

fn read_error(error: access::Error) -> Error {
    let kind = if error.operation() == "atif_media" {
        "ATIF media"
    } else {
        "ATIF read error"
    };
    // OpenDAL keeps the storage diagnostic in the error chain. In particular,
    // missing trajectories must still surface as "entity not found" to DuckDB.
    let error = anyhow::Error::new(error);
    Error::message(format!("{kind}: {error:#}"))
}

#[cfg(test)]
mod tests {
    use arrow_array::{RecordBatch, StringArray, UInt64Array};

    use super::super::test_util::gzip;
    use super::*;
    use futures::TryStreamExt;

    const DOCUMENT: &str = r#"{"schema_version":"ATIF-v1.8","agent":{"name":"test","version":"1"},"steps":[{"step_id":1,"source":"user","message":"hello"}]}"#;

    fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> &'a T {
        batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<T>()
            .unwrap()
    }

    #[test]
    fn infers_format_from_extension() {
        assert!(matches!(
            input_format("a/trajectory.JSON", None).unwrap(),
            AtifFormat::Json
        ));
        assert!(matches!(
            input_format("a/trajectories.jsonl", None).unwrap(),
            AtifFormat::JsonLines
        ));
        assert!(matches!(
            input_format("a/trajectories.txt", Some("ndjson")).unwrap(),
            AtifFormat::JsonLines
        ));
        assert!(matches!(
            input_format("a/trajectory.json.GZ", None).unwrap(),
            AtifFormat::Json
        ));
        assert!(matches!(
            input_format("a/trajectories.ndjson.gz", None).unwrap(),
            AtifFormat::JsonLines
        ));
        assert!(matches!(
            input_format("a/trajectories.gz", Some("jsonl")).unwrap(),
            AtifFormat::JsonLines
        ));
        for (path, format) in [
            ("a/trajectories.txt", None),
            ("a/trajectory.json", Some("csv")),
            ("a/trajectories.gz", None),
            ("a/trajectories.txt.gz", None),
        ] {
            assert!(input_format(path, format)
                .unwrap_err()
                .to_string()
                .contains("unsupported ATIF format"));
        }
    }

    #[tokio::test]
    async fn reads_jsonl_with_projection_and_provenance() {
        let temp = tempfile::TempDir::new().unwrap();
        let path = temp.path().join("trajectories.jsonl");
        tokio::fs::write(&path, format!("{DOCUMENT}\n\n{DOCUMENT}\n"))
            .await
            .unwrap();
        let schema = atif_schema();
        let projection = vec![
            schema.index_of("source_record_index").unwrap(),
            schema.index_of("source_uri").unwrap(),
        ];
        let metrics = Arc::new(ReadMetrics::default());
        let (schema, stream) = AtifSource::new(path.to_string_lossy())
            .with_projection(projection)
            .with_metrics(metrics.clone())
            .open()
            .await
            .unwrap();
        assert_eq!(schema.field(0).name(), "source_record_index");
        assert_eq!(schema.field(1).name(), "source_uri");
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].schema(), schema);
        let indices = column::<UInt64Array>(&batches[0], "source_record_index");
        assert_eq!(indices.values(), &[1, 2]);
        let source_uri = column::<StringArray>(&batches[0], "source_uri").value(0);
        assert!(std::path::Path::new(source_uri).is_absolute());
        assert!(source_uri.ends_with("trajectories.jsonl"));
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.bytes_read, snapshot.total_bytes);
    }

    #[tokio::test]
    async fn reads_gzipped_jsonl_across_members() {
        let temp = tempfile::TempDir::new().unwrap();
        let path = temp.path().join("trajectories.jsonl.gz");
        let mut bytes = gzip(format!("{DOCUMENT}\n").as_bytes());
        bytes.extend(gzip(format!("{DOCUMENT}\n").as_bytes()));
        tokio::fs::write(&path, bytes).await.unwrap();
        let metrics = Arc::new(ReadMetrics::default());
        let (_, stream) = AtifSource::new(path.to_string_lossy())
            .with_metrics(metrics.clone())
            .open()
            .await
            .unwrap();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        let indices = batches
            .iter()
            .flat_map(|batch| {
                column::<UInt64Array>(batch, "source_record_index")
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        assert_eq!(indices, vec![1, 2]);
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.bytes_read, snapshot.total_bytes);
    }

    #[tokio::test]
    async fn remote_media_reaches_the_host_only_when_steps_are_projected() {
        use arrow_array::cast::AsArray;
        let path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../test/data/trajectory_remote.json");
        let mut source = AtifSource::new(path.to_string_lossy());
        source.remote_media = Some(Arc::new(|_| panic!("unexpected media I/O")));
        let (_, stream) = source
            .with_projection(vec![atif_schema().index_of("trajectory_id").unwrap()])
            .open()
            .await
            .unwrap();
        assert_eq!(stream.try_collect::<Vec<_>>().await.unwrap().len(), 1);

        let mut source = AtifSource::new(path.to_string_lossy());
        let metrics = source.metrics.clone();
        source.remote_media = Some(Arc::new(|uri| {
            assert_eq!(uri, "gs://images/frame.png");
            Ok(Some(vec![0, 255]))
        }));
        let (_, mut stream) = source.open().await.unwrap();
        let batch = stream.try_next().await.unwrap().unwrap();
        let steps = batch["steps"].as_list::<i32>().value(0);
        let parts = steps.as_struct()["message"].as_list::<i32>().value(0);
        assert_eq!(
            parts.as_struct()["source"].as_struct()["path"]
                .as_binary::<i64>()
                .value(0),
            &[0, 255]
        );
        let progress = metrics.snapshot();
        assert_eq!(progress.bytes_read, path.metadata().unwrap().len() + 2);
        assert_eq!(progress.total_bytes, progress.bytes_read);
    }

    #[tokio::test]
    async fn reports_invalid_trajectories() {
        let temp = tempfile::TempDir::new().unwrap();
        let path = temp.path().join("trajectory.json");
        tokio::fs::write(&path, r#"{"schema_version":"ATIF-v1.8"}"#)
            .await
            .unwrap();
        let (_, mut stream) = AtifSource::new(path.to_string_lossy())
            .open()
            .await
            .unwrap();
        assert!(stream
            .try_next()
            .await
            .unwrap_err()
            .to_string()
            .contains("ATIF read error"));
    }
}
