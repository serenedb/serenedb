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

#pragma once

#include <absl/synchronization/mutex.h>

#include <span>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/formats/arrow/writer/column_data_collection_serializer.hpp"
#include "server/function/copy_function.hpp"

namespace duckdb {
namespace ext_arrow {

struct ArrowFieldMetadata {
  idx_t column_index;
  std::vector<std::pair<std::string, std::string>> metadata;
};

struct ArrowStreamWriter {
  ArrowStreamWriter(
    const ClientProperties& options, FileSystem& fs,
    const std::string& file_path, const std::vector<LogicalType>& logical_types,
    const ArrowSchema& schema,
    std::span<const std::pair<std::string, std::string>> metadata,
    std::span<const ArrowFieldMetadata> field_metadata,
    const ArrowIpcCompressionOptions& compression, bool file_format,
    bool size_metadata);

  void InitSchema(const ArrowSchema& schema,
                  std::span<const std::pair<std::string, std::string>> metadata,
                  std::span<const ArrowFieldMetadata> field_metadata);

  void InitOutputFile(FileSystem& fs, const std::string& file_path);

  void WriteSchema();

  std::unique_ptr<ColumnDataCollectionSerializer> NewSerializer() const;

  void Flush(ColumnDataCollectionSerializer& serializer);

  void Finalize();

  CopyFileWriter& File() { return *file; }

  static bool IsSizeMetadataKey(const std::string& key);

  //! Describes the type of every field, nested children included, under the
  //! <type_metadata_namespace>:type keys
  static void SetTypeMetadata(ArrowSchema& schema,
                              std::span<const LogicalType> types,
                              const std::string& type_metadata_namespace);
  static bool IsTypeMetadataKey(const std::string& key,
                                const std::string& type_metadata_namespace);

 private:
  void WriteFooter();

  ClientProperties options;
  Allocator& allocator;
  ArrowIpcCompressionOptions compression;
  std::vector<LogicalType> logical_types;
  bool file_format;
  bool size_metadata;
  absl::Mutex lock;
  std::unique_ptr<CopyFileWriter> file;
  irs::TrackedVector<ArrowIpcBlock> blocks;
  idx_t schema_message_size = 0;
  //! The record batch totals SIZE_METADATA writes and RETURN_STATS reports
  ArrowBatchStats batch_stats{};
  Value footer_size_bytes;
  ArrowSchemaWrapper schema;
};

}  // namespace ext_arrow
}  // namespace duckdb
