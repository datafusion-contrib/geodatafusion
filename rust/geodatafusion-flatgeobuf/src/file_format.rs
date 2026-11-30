//! [`FileFormat`] and [`FileSink`] implementations for FlatGeobuf (`.fgb`) files.

use std::collections::HashMap;
use std::fmt::{self, Debug, Formatter};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::catalog::memory::DataSourceExec;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::stats::Precision;
use datafusion::common::{GetExt, Statistics};
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::datasource::file_format::{FileFormat, FileFormatFactory};
use datafusion::datasource::physical_plan::{FileScanConfig, FileSource};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::LexRequirement;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan};
use datafusion_datasource::TableSchema;
use datafusion_datasource::display::FileGroupDisplay;
use datafusion_datasource::file_sink_config::{FileSink, FileSinkConfig};
use datafusion_datasource::sink::{DataSink, DataSinkExec};
use datafusion_datasource::write::ObjectWriterBuilder;
use datafusion_datasource::write::demux::DemuxedStreamReceiver;
use geoarrow_flatgeobuf::reader::FlatGeobufHeaderExt;
use geoarrow_flatgeobuf::reader::schema::FlatGeobufSchemaScanner;
use geoarrow_flatgeobuf::writer::{FlatGeobufWriter, FlatGeobufWriterOptions};
use geoarrow_schema::{CoordType, GeoArrowType};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore};
use tempfile::NamedTempFile;
use tokio::io::AsyncWriteExt;

use crate::source::FlatGeobufSource;
use crate::utils::open_flatgeobuf_reader;

/// Factory used to create [`FlatGeobufFormat`]
#[derive(Debug)]
pub struct FlatGeobufFormatFactory {
    coord_type: CoordType,
    use_view_types: bool,
    max_scan_records: Option<usize>,
}

impl FlatGeobufFormatFactory {
    /// Creates an instance of [`FlatGeobufFormatFactory`]
    pub fn new(coord_type: CoordType, use_view_types: bool) -> Self {
        Self {
            coord_type,
            use_view_types,
            max_scan_records: Some(1000),
        }
    }

    /// Limit records read when inferring a missing property schema; `None` scans all records.
    pub fn with_max_scan_records(mut self, max_scan_records: Option<usize>) -> Self {
        self.max_scan_records = max_scan_records;
        self
    }
}

impl Default for FlatGeobufFormatFactory {
    fn default() -> Self {
        Self {
            coord_type: CoordType::default(),
            use_view_types: true,
            max_scan_records: Some(1000),
        }
    }
}

impl FileFormatFactory for FlatGeobufFormatFactory {
    fn create(
        &self,
        _state: &dyn Session,
        _format_options: &HashMap<String, String>,
    ) -> Result<Arc<dyn FileFormat>> {
        Ok(Arc::new(FlatGeobufFormat {
            coord_type: self.coord_type,
            use_view_types: self.use_view_types,
            max_scan_records: self.max_scan_records,
        }))
    }

    fn default(&self) -> Arc<dyn FileFormat> {
        Arc::new(FlatGeobufFormat {
            coord_type: self.coord_type,
            use_view_types: self.use_view_types,
            max_scan_records: self.max_scan_records,
        })
    }
}

impl GetExt for FlatGeobufFormatFactory {
    fn get_ext(&self) -> String {
        "fgb".to_string()
    }
}

/// FlatGeobuf [`FileFormat`] implementation for reading and writing `.fgb` files.
#[derive(Debug)]
pub struct FlatGeobufFormat {
    coord_type: CoordType,
    use_view_types: bool,
    max_scan_records: Option<usize>,
}

impl FlatGeobufFormat {
    /// Configure the geometry layout and whether string/binary columns use Arrow view types.
    pub fn new(coord_type: CoordType, use_view_types: bool) -> Self {
        Self {
            coord_type,
            use_view_types,
            max_scan_records: Some(1000),
        }
    }

    /// Limit records read when inferring a missing property schema; `None` scans all records.
    pub fn with_max_scan_records(mut self, max_scan_records: Option<usize>) -> Self {
        self.max_scan_records = max_scan_records;
        self
    }
}

impl Default for FlatGeobufFormat {
    fn default() -> Self {
        Self {
            coord_type: CoordType::default(),
            use_view_types: true,
            max_scan_records: Some(1000),
        }
    }
}

/// FlatGeobuf allows for **but does not require** schemas to exist in the file metadata.
/// Therefore, if a schema exists in the header, we use that. But if a schema does not exist, we
/// must scan the file to infer the schema.
async fn infer_flatgeobuf_schema(
    store: Arc<dyn ObjectStore>,
    location: Path,
    coord_type: CoordType,
    use_view_types: bool,
    max_scan_records: Option<usize>,
) -> Result<(SchemaRef, GeoArrowType)> {
    let reader = open_flatgeobuf_reader(store, location).await?;
    let header = reader.header();
    let geometry_type = header
        .geoarrow_type(coord_type)
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    if let Some(schema) = reader.header().properties_schema(use_view_types) {
        Ok((schema, geometry_type))
    } else {
        // Scan to infer schema
        let mut schema_builder = FlatGeobufSchemaScanner::new(use_view_types);
        let selection = reader
            .select_all()
            .await
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
        schema_builder
            .process_async(selection, max_scan_records)
            .await
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
        Ok((schema_builder.finish(), geometry_type))
    }
}

#[async_trait]
impl FileFormat for FlatGeobufFormat {
    fn get_ext(&self) -> String {
        "fgb".to_string()
    }

    fn get_ext_with_compression(
        &self,
        file_compression_type: &FileCompressionType,
    ) -> Result<String> {
        if file_compression_type == &FileCompressionType::UNCOMPRESSED {
            Ok(self.get_ext())
        } else {
            Err(DataFusionError::NotImplemented(format!(
                "FlatGeobuf does not support {:?} compression",
                file_compression_type
            )))
        }
    }

    async fn infer_schema(
        &self,
        _state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        objects: &[ObjectMeta],
    ) -> Result<SchemaRef> {
        let mut schemas = vec![];

        for object in objects {
            let (schema, geometry_type) = infer_flatgeobuf_schema(
                store.clone(),
                object.location.clone(),
                self.coord_type,
                self.use_view_types,
                self.max_scan_records,
            )
            .await?;

            let mut fields = schema.fields().to_vec();
            fields.push(Arc::new(geometry_type.to_field("geometry", true)));
            let schema = Schema::new(fields);

            schemas.push(schema);
        }

        let merged_schema = Schema::try_merge(schemas)?;
        Ok(Arc::new(merged_schema))
    }

    async fn infer_stats(
        &self,
        _state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> Result<Statistics> {
        let reader = open_flatgeobuf_reader(store.clone(), object.location.clone()).await?;
        let num_rows = match reader.header().features_count() {
            0 => Precision::Absent,
            count => Precision::Exact(count as usize),
        };

        Ok(Statistics::new_unknown(&table_schema).with_num_rows(num_rows))
    }

    async fn create_physical_plan(
        &self,
        _state: &dyn Session,
        conf: FileScanConfig,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(DataSourceExec::from_data_source(conf))
    }

    async fn create_writer_physical_plan(
        &self,
        input: Arc<dyn ExecutionPlan>,
        _state: &dyn Session,
        conf: FileSinkConfig,
        order_requirements: Option<LexRequirement>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let sink = Arc::new(FlatGeobufSink::new(conf));
        Ok(Arc::new(DataSinkExec::new(input, sink, order_requirements)))
    }

    fn file_source(&self, table_schema: TableSchema) -> Arc<dyn FileSource> {
        Arc::new(FlatGeobufSource::new(table_schema))
    }

    /// Returns whether this instance uses compression if applicable
    fn compression_type(&self) -> Option<FileCompressionType> {
        Some(FileCompressionType::UNCOMPRESSED)
    }
}

/// [`FileSink`] and [`DataSink`] implementation for writing FlatGeobuf (`.fgb`) files.
#[derive(Debug)]
pub struct FlatGeobufSink {
    config: FileSinkConfig,
}

impl FlatGeobufSink {
    /// Creates a new [`FlatGeobufSink`] from the given [`FileSinkConfig`].
    pub fn new(config: FileSinkConfig) -> Self {
        Self { config }
    }
}

impl DisplayAs for FlatGeobufSink {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "FlatGeobufSink(file_groups=")?;
                FileGroupDisplay(&self.config.file_group).fmt_as(t, f)?;
                write!(f, ")")
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "format: flatgeobuf")?;
                write!(f, "file={}", self.config.original_url)
            }
        }
    }
}

#[async_trait]
impl FileSink for FlatGeobufSink {
    fn config(&self) -> &FileSinkConfig {
        &self.config
    }

    async fn spawn_writer_tasks_and_join(
        &self,
        _context: &Arc<TaskContext>,
        demux_task: SpawnedTask<Result<()>>,
        mut file_stream_rx: DemuxedStreamReceiver,
        object_store: Arc<dyn ObjectStore>,
    ) -> Result<u64> {
        let mut total_rows: u64 = 0;
        while let Some((file_metadata, mut rb_rx)) = file_stream_rx.recv().await {
            let path = file_metadata.path;
            // We create a tempfile on disk because the FlatGeobufWriter is sync only. So we write
            // to a temp file and then upload it to the object store.
            let named_temp_file = NamedTempFile::new()?;
            let output_file = BufWriter::new(named_temp_file);

            // Create FlatGeobufWriter
            let name = path
                .filename()
                .and_then(|name| name.rsplit_once('.').map(|(stem, _)| stem.to_string()))
                .unwrap_or_else(|| "file".to_string());
            let options = FlatGeobufWriterOptions::new(name);
            let mut fgb_writer = FlatGeobufWriter::try_new(
                output_file,
                self.config.output_schema().clone(),
                options,
            )
            .map_err(|err| DataFusionError::External(Box::new(err)))?;

            // For each record batch received, write it to the FlatGeobufWriter
            while let Some(batch) = rb_rx.recv().await {
                total_rows += batch.num_rows() as u64;
                fgb_writer
                    .write(&batch)
                    .map_err(|err| DataFusionError::External(Box::new(err)))?;
            }

            // Finalize the FlatGeobufWriter to the temp file
            let mut output_file = fgb_writer
                .finish()
                .map_err(|err| DataFusionError::External(Box::new(err)))?;
            output_file.flush()?;

            let named_temp_file = output_file
                .into_inner()
                .map_err(|err| DataFusionError::External(Box::new(err)))?;

            // Reopen the temp file for reading
            let mut buf_reader = BufReader::new(File::open(named_temp_file.path())?);

            let mut object_writer = ObjectWriterBuilder::new(
                FileCompressionType::UNCOMPRESSED,
                &path,
                object_store.clone(),
            )
            .with_buffer_size(Some(20 * 1024 * 1024))
            .build()?;

            // Iterate over 20mb chunks of the output_file
            let mut buf = vec![0u8; 20 * 1024 * 1024];
            loop {
                match buf_reader.read(&mut buf) {
                    Ok(0) => break, // End of file
                    Ok(size) => {
                        object_writer.write_all(&buf[..size]).await?;
                    }
                    Err(e) => return Err(DataFusionError::External(Box::new(e))),
                }
            }

            object_writer.shutdown().await?;
        }
        demux_task
            .join()
            .await
            .map_err(|e| DataFusionError::Execution(e.to_string()))??;
        Ok(total_rows)
    }
}

#[async_trait]
impl DataSink for FlatGeobufSink {
    fn schema(&self) -> &SchemaRef {
        self.config.output_schema()
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> Result<u64> {
        FileSink::write_all(self, data, context).await
    }
}
