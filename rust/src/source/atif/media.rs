//! Materialize media at its native ATIF field position before writing Lance.

use std::path::Path;
use std::sync::Arc;

use arrow_array::{
    builder::LargeBinaryBuilder, cast::AsArray, make_array, Array, ArrayRef, RecordBatch,
    StructArray,
};
use arrow_schema::{DataType, FieldRef, SchemaRef};
use base64::{engine::general_purpose::STANDARD, Engine};
use futures::{future::BoxFuture, AsyncReadExt};
use url::Url;

use crate::atif::{ContentType, StoragePolicy, SOURCE_TYPE, STORAGE_POLICY};
use crate::error::ResultExt;
use crate::source::{read_object, ReadMetrics};
use crate::storage::{InputFile, OpendalStoreProvider};
use crate::{Error, OpendalConfig, Result, S3StorageConfig};

/// Each Arrow struct row is one ContentPart with its own concrete type.
fn content_type(part: &StructArray, index: usize) -> Result<ContentType> {
    match part["type"].as_string::<i32>().value(index) {
        "text" => Ok(ContentType::Text),
        "image" => Ok(ContentType::Image),
        "audio" => Ok(ContentType::Audio),
        kind => Err(Error::message(format!(
            "unsupported ATIF content type: {kind}"
        ))),
    }
}

/// Materialize MediaSource.path in-place. Field metadata describes only storage;
/// each ContentPart.type retains the actual text/image/audio variant.
pub(super) fn embedded_schema() -> SchemaRef {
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

/// Remote documents cannot cause local-file reads or forward S3 credentials to
/// another bucket. Relative remote paths use URL resolution, not host paths.
fn resolve_uri(document: &str, reference: &str) -> Result<String> {
    if reference.starts_with("data:") {
        return Ok(reference.to_owned());
    }
    if let Ok(base) = Url::parse(document) {
        if base.has_host() && base.scheme() != "file" {
            let target = base.join(reference)?;
            if target.scheme() != base.scheme()
                || target.host_str() != base.host_str()
                || target.port_or_known_default() != base.port_or_known_default()
                || !target.username().is_empty()
                || target.password().is_some()
            {
                return Err(Error::message(
                    "ATIF remote media must use the trajectory's storage origin",
                ));
            }
            return Ok(target.to_string());
        }
    }
    if Path::new(reference).is_absolute() {
        return Ok(reference.to_owned());
    }
    if let Ok(url) = Url::parse(reference) {
        if url.scheme() == "file" {
            return url
                .to_file_path()
                .map(|path| path.to_string_lossy().into_owned())
                .map_err(|_| Error::message("invalid ATIF media file URI"));
        }
        if url.has_host() {
            return Ok(url.to_string());
        }
        return Err(Error::message(format!(
            "unsupported ATIF media scheme: {}",
            url.scheme()
        )));
    }
    Ok(Path::new(document)
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(reference)
        .to_string_lossy()
        .into_owned())
}

fn decode_data_uri(uri: &str) -> Result<Vec<u8>> {
    let (header, encoded) = uri
        .split_once(',')
        .ok_or_else(|| Error::message("invalid ATIF media data URI"))?;
    let encoded = percent_encoding::percent_decode_str(encoded).collect::<Vec<_>>();
    if header.ends_with(";base64") {
        STANDARD
            .decode(encoded)
            .map_err(|error| Error::message(format!("invalid ATIF media base64: {error}")))
    } else {
        Ok(encoded)
    }
}

pub(super) struct MediaResolver {
    pub document: String,
    pub remote_media: Option<super::RemoteMediaReader>,
    pub s3_config: Option<S3StorageConfig>,
    pub opendal_config: OpendalConfig,
    pub metrics: Arc<ReadMetrics>,
}

impl MediaResolver {
    async fn read(&self, uri: &str) -> Result<Vec<u8>> {
        if uri.starts_with("data:") {
            return decode_data_uri(uri);
        }
        let remote = Url::parse(uri).ok().filter(Url::has_host);
        if let Some(url) = &remote {
            if let Some(read) = &self.remote_media {
                let read = read.clone();
                let uri = uri.to_owned();
                let result = tokio::task::spawn_blocking(move || read(&uri))
                    .await
                    .map_err(|err| Error::message(format!("ATIF media task: {err}")))??;
                if let Some(bytes) = result {
                    self.metrics.add_total_bytes(bytes.len() as u64);
                    self.metrics.add_bytes_read(bytes.len());
                    return Ok(bytes);
                }
            }
            // OpenDAL otherwise treats unknown schemes as local paths.
            if url.query().is_some() || !OpendalStoreProvider::SCHEMES.contains(&url.scheme()) {
                return Err(Error::message(format!(
                    "load the DuckDB filesystem extension for {} media",
                    url.scheme()
                )));
            }
        }
        let s3 = self
            .s3_config
            .as_ref()
            .filter(|_| remote.as_ref().is_some_and(|url| url.scheme() == "s3"));
        let input = InputFile::open(uri, s3, &self.opendal_config)?;
        let size = input
            .operator
            .stat(&input.opendal_path)
            .await?
            .content_length();
        self.metrics.add_total_bytes(size);
        let mut reader = read_object(
            &input.operator,
            &input.opendal_path,
            size,
            self.metrics.clone(),
        )
        .await?;
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).await?;
        if bytes.len() as u64 != size {
            return Err(Error::message("ATIF media size changed during read"));
        }
        Ok(bytes)
    }

    /// Materialize message/observation media. Projections excluding steps skip this resolver.
    pub async fn resolve(&self, batch: RecordBatch, schema: SchemaRef) -> Result<RecordBatch> {
        let mut columns = Vec::with_capacity(batch.num_columns());
        for (array, field) in batch.columns().iter().zip(schema.fields()) {
            columns.push(self.resolve_array(array, field, None).await?);
        }
        Ok(RecordBatch::try_new(schema, columns)?)
    }

    fn resolve_array<'a>(
        &'a self,
        array: &'a ArrayRef,
        target: &'a FieldRef,
        part: Option<&'a StructArray>,
    ) -> BoxFuture<'a, Result<ArrayRef>> {
        Box::pin(async move {
            if array.data_type() == target.data_type() {
                return Ok(array.clone());
            }
            // The native schema marks ContentPart.text explicitly; no shape inference.
            let part = match target.data_type() {
                DataType::Struct(fields)
                    if fields.iter().any(|field| {
                        field
                            .metadata()
                            .get(STORAGE_POLICY)
                            .is_some_and(|policy| policy == "text")
                    }) =>
                {
                    Some(array.as_struct())
                }
                _ => part,
            };
            if array.data_type() == &DataType::Utf8 && target.data_type() == &DataType::LargeBinary
            {
                let part =
                    part.ok_or_else(|| Error::message("media path outside an ATIF ContentPart"))?;
                let paths = array.as_string::<i32>();
                let mut bytes = LargeBinaryBuilder::new();
                for index in 0..part.len() {
                    if part.is_null(index) {
                        bytes.append_null();
                        continue;
                    }
                    match content_type(part, index)? {
                        ContentType::Text => bytes.append_null(),
                        ContentType::Image | ContentType::Audio => {
                            if part["source"].is_null(index) || paths.is_null(index) {
                                return Err(Error::message("missing ATIF media source path"));
                            }
                            let path = paths.value(index);
                            let uri =
                                resolve_uri(&self.document, path).context("ATIF media URI")?;
                            let payload = self.read(&uri).await.context(format!(
                                "ATIF media {}",
                                path.split('?').next().unwrap_or_default()
                            ))?;
                            bytes.append_value(payload);
                        }
                    }
                }
                return Ok(Arc::new(bytes.finish()) as ArrayRef);
            }
            let children: &[FieldRef] = match target.data_type() {
                DataType::Struct(fields) => fields,
                DataType::List(item) => std::slice::from_ref(item),
                _ => return Err(Error::message("unexpected ATIF media field type")),
            };
            let data = array.to_data();
            let mut transformed = Vec::with_capacity(children.len());
            for (child, field) in data.child_data().iter().zip(children) {
                let child = make_array(child.clone());
                transformed.push(self.resolve_array(&child, field, part).await?.to_data());
            }
            Ok(make_array(
                data.into_builder()
                    .data_type(target.data_type().clone())
                    .child_data(transformed)
                    .build()?,
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_type_is_per_content_part() {
        let parts = StructArray::from(vec![(
            Arc::new(arrow_schema::Field::new("type", DataType::Utf8, false)),
            Arc::new(arrow_array::StringArray::from(vec![
                "text", "image", "audio", "video",
            ])) as ArrayRef,
        )]);
        assert_eq!(content_type(&parts, 0).unwrap(), ContentType::Text);
        assert_eq!(content_type(&parts, 1).unwrap(), ContentType::Image);
        assert_eq!(content_type(&parts, 2).unwrap(), ContentType::Audio);
        assert!(content_type(&parts, 3)
            .unwrap_err()
            .to_string()
            .contains("unsupported ATIF content type: video"));
    }

    #[tokio::test]
    async fn reads_remote_media_through_the_host_only_for_remote_uris() {
        let mut resolver = MediaResolver {
            document: "/runs/trajectory.json".into(),
            remote_media: Some(Arc::new(|uri| match uri {
                "s3://images/frame.png" => Ok(Some(vec![1, 2])),
                "https://example.org/audio?token=test" => Ok(Some(vec![3])),
                "gs://images/frame.png"
                | "az://container/frame.png"
                | "custom://bucket/frame.png" => Ok(Some(vec![4])),
                "gcs://unloaded/frame.png" => Ok(None),
                _ => Err(Error::message("unexpected host read")),
            })),
            s3_config: None,
            opendal_config: OpendalConfig::default(),
            metrics: Arc::new(ReadMetrics::default()),
        };
        assert_eq!(
            resolver.read("s3://images/frame.png").await.unwrap(),
            [1, 2]
        );
        let signed = "https://example.org/audio?token=test";
        assert_eq!(resolver.read(signed).await.unwrap(), [3]);
        assert_eq!(resolver.read("data:image/png,%FF").await.unwrap(), [255]);
        for reference in [
            "gs://images/frame.png",
            "az://container/frame.png",
            "custom://bucket/frame.png",
        ] {
            let uri = resolve_uri(&resolver.document, reference).unwrap();
            assert_eq!(resolver.read(&uri).await.unwrap(), [4]);
        }
        let error = resolver.read("gcs://unloaded/frame.png").await.unwrap_err();
        assert!(error.to_string().contains("filesystem extension"));
        let snapshot = resolver.metrics.snapshot();
        assert_eq!(snapshot.bytes_read, 6);
        assert_eq!(snapshot.total_bytes, 6);
        resolver.remote_media = None;
        let error = resolver.read(signed).await.unwrap_err().to_string();
        assert!(error.contains("filesystem extension") && !error.contains("token=test"));
    }

    #[test]
    fn resolves_media_relative_to_the_document() {
        assert_eq!(
            resolve_uri("/runs/a/trajectory.json", "images/a.png").unwrap(),
            Path::new("/runs/a").join("images/a.png").to_string_lossy()
        );
        assert_eq!(
            resolve_uri("https://example.com/run/t.json", "../image.png").unwrap(),
            "https://example.com/image.png"
        );
        assert_eq!(
            resolve_uri("s3://bucket/run/t.json.gz", "a.png").unwrap(),
            "s3://bucket/run/a.png"
        );
        for path in [
            "file:///etc/passwd",
            "s3://other/image.png",
            "gs://bucket/image.png",
            "az://bucket/image.png",
            "https://other/image.png",
        ] {
            assert!(resolve_uri("s3://bucket/run/t.json", path).is_err());
        }
    }

    #[test]
    fn s3_relative_media_keeps_the_decoded_object_key() {
        let uri = resolve_uri("s3://bucket/run/t.json", "image 1.png").unwrap();
        let input = InputFile::open(
            &uri,
            Some(&S3StorageConfig::default()),
            &OpendalConfig::default(),
        )
        .unwrap();
        assert_eq!(input.opendal_path, "run/image 1.png");
    }

    #[test]
    fn decodes_data_uris() {
        assert_eq!(
            decode_data_uri("data:image/png;base64,AP8=").unwrap(),
            [0, 255]
        );
        assert_eq!(decode_data_uri("data:image/png,%00%ff").unwrap(), [0, 255]);
        assert_eq!(
            decode_data_uri("data:image/png;base64,AP8%3D").unwrap(),
            [0, 255]
        );
        assert!(decode_data_uri("data:image/png").is_err());
        assert!(decode_data_uri("data:image/png;base64,????").is_err());
    }
}
