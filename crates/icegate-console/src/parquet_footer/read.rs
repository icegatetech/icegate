//! Footer loading.

use parquet::{
    arrow::async_reader::AsyncFileReader,
    file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader},
};

use crate::error::ConsoleError;

/// Reads the footer of the Parquet file behind `reader`, whose total length is `file_size`.
///
/// Loads the footer only (`PageIndexPolicy::Skip`): no column or offset index bytes are fetched.
/// Whether a chunk has an index is reported from the offsets recorded on the chunk itself, so
/// a file that lacks an index is still readable.
///
/// # Errors
///
/// Returns [`ConsoleError::Parquet`] when the bytes are not a readable Parquet footer, and
/// whatever error the reader itself raises while fetching them.
pub async fn read_footer<R: AsyncFileReader>(reader: &mut R, file_size: u64) -> Result<ParquetMetaData, ConsoleError> {
    // `&mut R` (not `R`) is what the metadata reader accepts as a byte source, so the caller keeps
    // its reader for further reads.
    Ok(ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Skip)
        .load_and_finish(reader, file_size)
        .await?)
}
