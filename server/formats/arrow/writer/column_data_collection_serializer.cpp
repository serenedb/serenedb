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

#include "server/formats/arrow/writer/column_data_collection_serializer.hpp"

#include <absl/base/internal/endian.h>

#include <cstring>
#include <utility>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "server/formats/arrow/appender.hpp"

namespace duckdb {
namespace ext_arrow {
namespace {

void CheckEncodableField(const ArrowSchema& field, const char* column) {
  if (field.dictionary) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Arrow IPC output does not support ENUM values in column \"",
              column, "\", cast it to VARCHAR"));
  }
  const std::string format(field.format);
  if (format == "vu" || format == "vz" || format == "+vl" || format == "+vL") {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Arrow IPC output does not support the Arrow view type \"",
              field.format, "\" in column \"", column,
              "\", reset arrow_output_version or the arrow view settings"));
  }
  for (int64_t i = 0; i < field.n_children; i++) {
    CheckEncodableField(*field.children[i], column);
  }
}

ArrowIpcBytes CopyBytes(Allocator& allocator, const std::string& bytes) {
  ArrowIpcBytes result;
  result.size = bytes.size();
  result.data = allocator.Allocate(std::max<idx_t>(result.size, 1));
  memcpy(result.data.get(), bytes.data(), result.size);
  return result;
}

}  // namespace

ArrowSchemaWrapper CreateArrowIpcSchema(std::span<const LogicalType> types,
                                        std::span<const Identifier> names,
                                        ClientProperties& options) {
  ArrowSchemaWrapper schema;
  ArrowConverter::ToArrowSchema(schema.get(), types,
                                IdentifiersToStrings(names), options);
  for (int64_t i = 0; i < schema->n_children; i++) {
    CheckEncodableField(*schema->children[i], schema->children[i]->name);
  }
  return schema;
}

ColumnDataCollectionSerializer::ColumnDataCollectionSerializer(
  ClientProperties options, Allocator& allocator,
  ArrowIpcCompressionOptions compression, bool track_body_size)
  : options(std::move(options)),
    allocator(allocator),
    compression(compression),
    track_body_size(track_body_size) {}

void ColumnDataCollectionSerializer::Init(
  const ArrowSchema* schema, const std::vector<LogicalType>& logical_types) {
  header = ArrowIpcBytes();
  encoder = std::make_unique<ArrowIpcEncoder>(*schema);
  compressor.reset();
  if (compression.type != ArrowIpcCodec::NONE) {
    compressor = std::make_unique<ArrowIpcBodyCompressor>(
      options.client_context, allocator, compression);
  }
  types = logical_types;
  extension_types = ArrowTypeExtensionData::GetExtensionTypes(
    *options.client_context, logical_types);
}

std::unique_ptr<ArrowAppender> ColumnDataCollectionSerializer::NewAppender(
  idx_t capacity) const {
  return std::make_unique<ArrowAppender>(types, capacity, options,
                                         extension_types);
}

void ColumnDataCollectionSerializer::SetHeader(const std::string& message) {
  header = CopyBytes(allocator, message);
}

void ColumnDataCollectionSerializer::SerializeSchema(const ArrowSchema* schema,
                                                     idx_t reserved_size) {
  ClearBody();
  auto message = ArrowIpcEncoder::EncodeSchema(
    *schema, compression.type != ArrowIpcCodec::NONE);
  if (reserved_size) {
    if (reserved_size < message.size()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Arrow IPC schema does not fit in its reserved message"));
    }
    // Include padding in the message length to keep record batch offsets
    // unchanged
    message.resize(reserved_size, '\0');
    absl::little_endian::Store(
      &message[sizeof(int32_t)],
      NumericCast<int32_t>(reserved_size - 2 * sizeof(int32_t)));
  }
  SetHeader(message);
}

void ColumnDataCollectionSerializer::SerializeFooter(
  ArrowSchemaWrapper schema, std::span<const ArrowIpcBlock> blocks) {
  ClearBody();
  SetHeader(ArrowIpcEncoder::EncodeFooter(
    *schema.get(), blocks, compression.type != ArrowIpcCodec::NONE));
}

idx_t ColumnDataCollectionSerializer::Serialize(ArrowAppender& appender) {
  ClearBody();
  array.arrow_array = appender.Finalize();

  encoder->Collect(array.arrow_array, collected);
  if (track_body_size) {
    // Measured as written: uncompressed buffer sizes, the dropped bitmaps at
    // size 0
    ArrowBatchStatsMeasure(collected, &batch_measure);
  }
  const auto count = collected.buffers.size();
  std::vector<ArrowIpcBufferSpan> spans(count);
  body_pieces.reserve(count);
  const auto add_piece = [&](idx_t i, const_data_ptr_t data, idx_t size) {
    const auto padded = AlignValue<idx_t>(size);
    spans[i] = {NumericCast<int64_t>(body_length), NumericCast<int64_t>(size)};
    body_pieces.push_back({data, size, padded});
    body_length += padded;
  };
  if (compressor) {
    compressed.clear();
    compressed.resize(count);
    for (idx_t i = 0; i < count; i++) {
      const auto& buffer = collected.buffers[i];
      if (buffer.size > 0) {
        compressor->Add(buffer.data, buffer.size, compressed[i]);
      }
    }
    compressor->Wait();
    for (idx_t i = 0; i < count; i++) {
      add_piece(i, compressed[i].data.get(), compressed[i].size);
    }
  } else {
    for (idx_t i = 0; i < count; i++) {
      add_piece(i, collected.buffers[i].data, collected.buffers[i].size);
    }
  }
  SetHeader(ArrowIpcEncoder::EncodeBatch(collected, spans, compression.type,
                                         NumericCast<int64_t>(body_length)));
  return 1;
}

void ColumnDataCollectionSerializer::ClearBody() {
  body_pieces.clear();
  compressed.clear();
  array.reset();
  body_length = 0;
}

idx_t ColumnDataCollectionSerializer::Serialize(
  const ColumnDataCollection& buffer) {
  if (buffer.Count() == 0) {
    return 0;
  }
  auto appender = NewAppender(buffer.Count());
  for (auto& chunk : buffer.Chunks()) {
    appender->Append(chunk, 0, chunk.size(), chunk.size());
  }
  return Serialize(*appender);
}

namespace {

struct ArrowBodyHolder {
  ArrowArrayWrapper array;
  std::vector<ArrowIpcCompressedBuffer> compressed;
};

class ArrowBodyPiece final : public AsyncWriteBuffer {
 public:
  ArrowBodyPiece(std::shared_ptr<ArrowBodyHolder> holder_p,
                 const_data_ptr_t data, idx_t size)
    : holder(std::move(holder_p)), data(data), size(size) {}

  data_ptr_t Ptr() override { return const_cast<data_ptr_t>(data); }
  idx_t Size() const override { return size; }

 private:
  std::shared_ptr<ArrowBodyHolder> holder;
  const_data_ptr_t data;
  idx_t size;
};

constexpr idx_t kOwnedPieceBytes = 64 * 1024;
constexpr uint8_t kPadding[8] = {};

}  // namespace

ArrowIpcBlock ColumnDataCollectionSerializer::Flush(CopyFileWriter& file) {
  auto batch = file.StartBatch();
  ArrowIpcBlock block{NumericCast<int64_t>(batch.GetTotalWritten()),
                      NumericCast<int32_t>(header.size), 0,
                      NumericCast<int64_t>(body_length)};
  batch.WriteData(header.data.get(), header.size);
  auto holder = std::make_shared<ArrowBodyHolder>();
  holder->array = std::move(array);
  holder->compressed = std::move(compressed);
  for (const auto& piece : body_pieces) {
    if (piece.size >= kOwnedPieceBytes) {
      batch.WriteData(
        std::make_unique<ArrowBodyPiece>(holder, piece.data, piece.size));
    } else if (piece.size > 0) {
      batch.WriteData(piece.data, piece.size);
    }
    if (piece.padded_size > piece.size) {
      batch.WriteData(kPadding, piece.padded_size - piece.size);
    }
  }
  ClearBody();
  batch.Finish();
  return block;
}

ArrowIpcBytes ColumnDataCollectionSerializer::GetHeader() {
  auto result = std::move(header);
  header = ArrowIpcBytes();
  return result;
}

ArrowIpcBytes ColumnDataCollectionSerializer::GetMessage() {
  ArrowIpcBytes message;
  message.size = header.size + body_length;
  message.data = allocator.Allocate(std::max<idx_t>(message.size, 1));
  memcpy(message.data.get(), header.data.get(), header.size);
  auto target = message.data.get() + header.size;
  for (const auto& piece : body_pieces) {
    if (piece.size > 0) {
      memcpy(target, piece.data, piece.size);
    }
    memset(target + piece.size, 0, piece.padded_size - piece.size);
    target += piece.padded_size;
  }
  header = ArrowIpcBytes();
  ClearBody();
  return message;
}

}  // namespace ext_arrow
}  // namespace duckdb
