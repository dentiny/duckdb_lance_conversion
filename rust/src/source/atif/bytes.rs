//! Bridge DuckDB's URI-scoped file systems and progress counters to Open Arrow Access.

use std::sync::Arc;

use futures::TryStreamExt;
use open_arrow_access::{
    self as access, storage::OpenDalAccessor, Accessor, ByteAccessor, ByteReadRequest, ByteReader,
    Capability, ErrorKind, StreamReader,
};
use url::Url;

use super::{AtifSource, InputFile, ReadMetrics};
use crate::storage::OpendalStoreProvider;
use crate::Error;

pub(super) enum AtifBytes {
    Document(InputFile, Arc<ReadMetrics>),
    Media(Box<AtifSource>),
}

impl ByteAccessor for AtifBytes {}

#[async_trait::async_trait]
impl Accessor for AtifBytes {
    type Request = ByteReadRequest;
    type Reader = dyn ByteReader;

    fn capability(&self) -> Capability {
        Capability {
            read: true,
            ..Default::default()
        }
    }

    async fn open(&self, request: ByteReadRequest) -> access::Result<Box<dyn ByteReader>> {
        let (reader, metrics) = match self {
            Self::Document(input, metrics) => (open_file(input).await?, metrics),
            Self::Media(source) => (
                source.open_media(request.object.locator()).await?,
                &source.metrics,
            ),
        };
        let mut metadata = reader.metadata().clone();
        // Preserve the full locator, not the path relative to an OpenDAL operator.
        metadata.source = Some(request.object);
        let size = metadata.content_length.unwrap_or_default();
        match self {
            Self::Document(..) => metrics.set_total_bytes(size),
            Self::Media(..) => metrics.add_total_bytes(size),
        }
        let metrics = metrics.clone();
        let stream = access::into_stream(reader)
            .inspect_ok(move |bytes| metrics.add_bytes_read(bytes.len()));
        Ok(Box::new(StreamReader::bytes(stream, metadata)))
    }
}

async fn open_file(input: &InputFile) -> access::Result<Box<dyn ByteReader>> {
    OpenDalAccessor::new(input.operator.clone())
        .open(ByteReadRequest::new(input.opendal_path.as_str()))
        .await
}

fn media_error(error: Error) -> access::Error {
    access::Error::new(ErrorKind::Io, "atif_media", "cannot open media").with_source(error)
}

impl AtifSource {
    async fn open_media(&self, uri: &str) -> access::Result<Box<dyn ByteReader>> {
        let input = match Url::parse(uri) {
            Ok(url) if url.scheme() == "file" => {
                let path = url
                    .to_file_path()
                    .map_err(|_| media_error(Error::message("invalid ATIF media file URI")))?;
                InputFile::open(&path.to_string_lossy(), None, &self.opendal_config)
            }
            Ok(url) if url.has_host() => {
                if let Some(read) = &self.remote_media {
                    let read = read.clone();
                    let locator = url.to_string();
                    let result = tokio::task::spawn_blocking(move || read(&locator))
                        .await
                        .map_err(Error::from)
                        .and_then(|result| result)
                        .map_err(media_error)?;
                    if let Some(bytes) = result {
                        return Ok(Box::new(access::bytes_reader(bytes.into(), None)));
                    }
                }
                // An absent provider can fall back to OpenDAL. A failed read cannot.
                if url.query().is_some() || !OpendalStoreProvider::SCHEMES.contains(&url.scheme()) {
                    return Err(media_error(Error::message(format!(
                        "load the DuckDB filesystem extension for {} media",
                        url.scheme()
                    ))));
                }
                let s3 = self.s3_config.as_ref().filter(|_| url.scheme() == "s3");
                InputFile::open(url.as_str(), s3, &self.opendal_config)
            }
            Ok(_) if !std::path::Path::new(uri).is_absolute() => {
                return Err(media_error(Error::message("unsupported ATIF media URI")))
            }
            _ => InputFile::open(uri, None, &self.opendal_config),
        }
        .map_err(media_error)?;
        open_file(&input).await.map_err(|error| {
            access::Error::new(error.kind(), "atif_media", "cannot open media").with_source(error)
        })
    }
}
