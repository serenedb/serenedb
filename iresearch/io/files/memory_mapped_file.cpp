////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/io/files/memory_mapped_file.hpp"

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

void MemoryMappedFile::PrefetchMissing(idx_t location, idx_t nr_bytes) {
  if (!IsCached(location, nr_bytes)) {
    Prefetch(location, nr_bytes);
  }
}

MappedRange::~MappedRange() { mapping->Release(begin, end - begin); }

const_data_ptr_t MemoryMappedFile::GetData(idx_t location,
                                           idx_t nr_bytes) const {
  if (location + nr_bytes > size) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                    ERR_MSG("Out-of-bounds access in memory-mapped file \"",
                            path, "\" (location=", location,
                            ", nr_bytes=", nr_bytes, ", size=", size, ")"));
  }
  return data + location;
}

std::unique_ptr<MemoryMappedFile> FileSystem::MemoryMapFile(
  const OpenFileInfo& path,
  FileOpenFlags flags,  // NOLINT: signature fixed by virtual API
  const MMapOptions& options, optional_ptr<FileOpener> opener) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("Memory-mapped file access is not supported by this file system (",
            GetName(), ") for path \"", path.path, "\""));
}

}  // namespace duckdb
