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

#include "iresearch/io/files/buffered_file_reader.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "server/formats/arrow/ipc/codecs.hpp"
#include "server/formats/arrow/ipc/metadata.hpp"
#include "server/formats/arrow/scanner/scan_arrow_ipc.hpp"
#include "server/formats/arrow/wrapper.hpp"

namespace duckdb::ext_arrow {

struct ArrowIpcMessagePrefix {
  uint32_t continuation_token;
  int32_t metadata_size;
};

//! Bytes some other object keeps alive
struct IpcBytes {
  IpcBytes() = default;
  template<typename SIZE>
  IpcBytes(const_data_ptr_t data, SIZE size)
    : data(data), size(NumericCast<idx_t>(size)) {}
  const_data_ptr_t data = nullptr;
  idx_t size = 0;
};

//! Base IPC Reader
class IPCStreamReader {
 public:
  virtual ~IPCStreamReader() = default;
  explicit IPCStreamReader(Allocator& allocator) : allocator(allocator) {}
  //! Gets the output schema, which is the file schema with projection pushdown
  //! being considered
  const ArrowSchema* GetOutputSchema();
  //! Gets the next batch
  bool GetNextBatch(ArrowArray* out);
  //! Checks the values that address other data of a batch this reader made, or
  //! of a slice of it
  void ValidateBatch(const ArrowArray& batch) const {
    decoder->Validate(batch, projected_columns);
  }
  void SetValidation(ArrowIpcValidation level) {
    validation = level;
    if (decoder) {
      decoder->SetValidation(level);
    }
  }
  //! The body of the current message and what keeps it alive
  virtual ArrowIpcBody GetBody() {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("IPCStreamReader::GetBody not implemented"));
  }

  //! Sets the projection pushdown for this reader, by top level column index
  void SetColumnProjection(const std::vector<idx_t>& column_indexes);
  //! Gets the base schema with no projection pushdown
  const ArrowSchema* GetBaseSchema();

  ArrowIpcMessageType ReadNextMessage(
    std::span<const ArrowIpcMessageType> expected_types,
    bool end_of_stream_ok = true);
  virtual ArrowIpcMessageType ReadNextMessage() {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("IPCStreamReader::ReadNextMessage not implemented"));
  }

 protected:
  virtual data_ptr_t ReadData(data_ptr_t ptr, idx_t size) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("IPCStreamReader::ReadData not implemented"));
  }
  //! Decode Message is composed of 3 steps
  ArrowIpcMessageType DecodeMessage();
  //! 1. We decode the message prefix, and return the size of the header, the
  //! prefix included
  idx_t DecodeMetadata();
  //! Decodes a complete header, its prefix included, returning true for end of
  //! stream
  bool DecodeHeaderBuffer(const_data_ptr_t header, idx_t size);
  //! Decodes the schema message the reader holds and prepares it for batches
  void DecodeSchema() { SetSchema(ArrowIpcDecodeSchema(message.schema)); }
  //! Prepares the reader for batches of a schema, which a schema message or a
  //! file's footer carries
  void SetSchema(ArrowIpcSchema schema);
  //! 2. We decode the message head, if message is finished we return true
  virtual bool DecodeHeader(idx_t message_header_size) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("IPCStreamReader::DecodeHead not implemented"));
  }
  //! 3. We decode the message body
  virtual void DecodeBody() {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("IPCStreamReader::DecodeBody not implemented"));
  }

  bool HasProjection() const { return !projected_columns.empty(); }
  //! Whether the decoder byte swaps buffers, which rewrites them outside the
  //! body
  bool NeedsEndianSwap() const { return big_endian; }

  static const char* MessageTypeString(ArrowIpcMessageType message_type);

  ArrowIpcValidation validation = ArrowIpcValidation::FULL;
  bool big_endian = false;
  bool finished{false};
  std::unique_ptr<ArrowIpcDecoder> decoder;
  //! The header of the current message, which points into the bytes the reader
  //! keeps for it
  ArrowIpcMessage message;
  //! The size of the current message's header, its prefix included
  idx_t header_size_bytes = 0;
  std::vector<idx_t> projected_columns;
  ArrowSchemaWrapper projected_schema;
  //! Schema without projection applied to it
  ArrowSchemaWrapper base_schema;

  //! Information on current buffer
  const_data_ptr_t cur_ptr{};
  int64_t cur_size{};

  //! Allocator used to allocate buffers with decoded arrow information
  Allocator& allocator;

  ArrowIpcMessagePrefix message_prefix{};
  static constexpr uint32_t kContinuationToken = 0xFFFFFFFF;
};

}  // namespace duckdb::ext_arrow
