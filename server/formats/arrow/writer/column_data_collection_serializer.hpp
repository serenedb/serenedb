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

#include <span>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/formats/arrow/batch_stats.hpp"
#include "server/formats/arrow/ipc/codecs.hpp"
#include "server/formats/arrow/ipc/metadata.hpp"
#include "server/formats/arrow/table_schema.hpp"
#include "server/formats/arrow/to_arrow_schema.hpp"
#include "server/formats/copy/file_writer.hpp"
#include "server/session/client_properties.hpp"

namespace duckdb {

class ArrowAppender;

namespace ext_arrow {

//! Encoded bytes of a message
struct ArrowIpcBytes {
  AllocatedData data;
  idx_t size = 0;
};

class ColumnDataCollectionSerializer {
 public:
  ColumnDataCollectionSerializer(ClientProperties options, Allocator& allocator,
                                 ArrowIpcCompressionOptions compression = {},
                                 bool track_body_size = false);

  void Init(const ArrowSchema* schema,
            const std::vector<LogicalType>& logical_types);

  void SerializeSchema(const ArrowSchema* schema, idx_t reserved_size = 0);

  void SerializeFooter(ArrowSchemaWrapper schema,
                       std::span<const ArrowIpcBlock> blocks);

  std::unique_ptr<ArrowAppender> NewAppender(idx_t capacity) const;

  idx_t Serialize(ArrowAppender& appender);

  idx_t Serialize(const ColumnDataCollection& buffer);

  //! Hands the message to the file, which frees it once written
  ArrowIpcBlock Flush(CopyFileWriter& file);

  //! What the last serialized batch contributes to the file's record batch
  //! statistics, measured from the batch as written. Only set when tracking
  //! body sizes.
  const ArrowBatchMeasure& BatchMeasure() const { return batch_measure; }

  ArrowIpcBytes GetHeader();
  //! The header and the body as one message
  ArrowIpcBytes GetMessage();

 private:
  struct BodyPiece {
    const_data_ptr_t data;
    idx_t size;
    idx_t padded_size;
  };

  void SetHeader(const std::string& message);
  void ClearBody();

  ClientProperties options;
  Allocator& allocator;
  ArrowIpcCompressionOptions compression;
  bool track_body_size;
  std::unique_ptr<ArrowIpcEncoder> encoder;
  std::unique_ptr<ArrowIpcBodyCompressor> compressor;
  ArrowArrayWrapper array;
  ArrowIpcCollectedBatch collected;
  std::vector<ArrowIpcCompressedBuffer> compressed;
  std::vector<BodyPiece> body_pieces;
  idx_t body_length = 0;
  ArrowBatchMeasure batch_measure{};
  std::vector<LogicalType> types;
  irs::containers::FlatHashMap<idx_t,
                               const std::shared_ptr<ArrowTypeExtensionData>>
    extension_types;
  ArrowIpcBytes header;
};

// The writer does not emit dictionary messages or support view layouts
ArrowSchemaWrapper CreateArrowIpcSchema(std::span<const LogicalType> types,
                                        std::span<const Identifier> names,
                                        ClientProperties& options);

}  // namespace ext_arrow
}  // namespace duckdb
