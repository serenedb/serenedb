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

#include "server/formats/arrow/ipc/file_stream_reader.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>

#include "absl/cleanup/cleanup.h"
#include "iresearch/io/files/concurrent_read.hpp"
#include "iresearch/io/files/file_name_extensions.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/map_for_reading.hpp"
#include "iresearch/io/files/memory_mapped_file.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/formats/arrow/ipc/codecs.hpp"
#include "server/formats/arrow/ipc/file_format.hpp"
#include "server/formats/arrow/schema_util.hpp"
#include "server/formats/rows/input.hpp"

namespace duckdb::ext_arrow {
namespace {

//! Ranges nearer than this are read together, sized for one seek on a local
//! disk
constexpr idx_t kCoalesceGapBytes = 64 * 1024;
constexpr idx_t kIndexReadBytes = 1024 * 1024;
constexpr idx_t kIndexHeaderBytes = 4096;
//! Small bodies are read whole, several reads cost more than the bytes they
//! save
constexpr idx_t kMinBodyBytesForRanges = 1024 * 1024;
//! A remote header read is a round trip, which costs more than this many
//! unneeded bytes
constexpr idx_t kRemoteMinBodyBytesForRanges = 8 * 1024 * 1024;
//! Reading most of the body is the whole body read with extra system calls
constexpr double kMaxProjectedFraction = 0.8;
//! Enough for the footer of most files, so reading it costs one request
constexpr idx_t kFooterReadBytes = 64 * 1024;
//! A remote request costs a round trip, which is worth about this many bytes of
//! transfer
constexpr idx_t kRemoteCoalesceGapBytes = 1024 * 1024;

[[noreturn]] void ThrowUnexpectedToken(uint32_t token) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
    ERR_MSG("Expected continuation token (0xFFFFFFFF) but got ", token));
}

//! Whether bytes end with the magic that closes every file, which a cut file
//! lacks
bool EndsWithMagic(const_data_ptr_t end) {
  return std::memcmp(end - kArrowIPCFileMagicSize, kArrowIPCFileMagic,
                     kArrowIPCFileMagicSize) == 0;
}

//! Whether a field or any of its children is dictionary encoded
bool HasDictionary(const ArrowSchema& schema) {
  if (schema.dictionary) {
    return true;
  }
  for (int64_t i = 0; i < schema.n_children; i++) {
    if (HasDictionary(*schema.children[i])) {
      return true;
    }
  }
  return false;
}

//! Checks the blocks a footer lists against the file they are read from
bool CheckFooterBlocks(std::span<const ArrowIpcBlock> blocks, idx_t file_size) {
  // A block naming bytes outside the file would send a positional read anywhere
  for (const auto& block : blocks) {
    // Messages start aligned after the leading magic, and a scan seeks straight
    // to them
    if (block.offset < static_cast<int64_t>(kArrowIPCFileHeaderSize) ||
        block.offset % 8 != 0 || block.body_length < 0 ||
        block.metadata_length <
          static_cast<int32_t>(sizeof(ArrowIpcMessagePrefix))) {
      return false;
    }
    // Each length is bounded by what is left, so their sum cannot wrap around
    const auto offset = static_cast<idx_t>(block.offset);
    const auto metadata_length = static_cast<idx_t>(block.metadata_length);
    if (offset > file_size || metadata_length > file_size - offset ||
        static_cast<idx_t>(block.body_length) >
          file_size - offset - metadata_length) {
      return false;
    }
  }
  return true;
}

}  // namespace
IPCFileStreamReader::IPCFileStreamReader(
  FileSystem& fs, std::unique_ptr<FileHandle> handle, Allocator& allocator,
  optional_ptr<TaskScheduler> scheduler, std::shared_ptr<MappedRowSource> rows,
  std::shared_ptr<RowSource> host_p, QueryContext context_p)
  : allocator(allocator),
    file_reader(fs, std::move(handle)),
    rows(std::move(rows)),
    host(std::move(host_p)),
    context(context_p) {
  if (host || !file_reader.handle) {
    return;
  }
  remote = FileSystem::IsRemoteFile(file_reader.handle->GetPath());
  positional = file_reader.handle->CanSeek();
  if (remote && positional) {
    this->scheduler = scheduler;
  }
}

const ArrowSchema* IPCFileStreamReader::GetBaseSchema() {
  if (base_schema->release) {
    return base_schema.get();
  }
  ReadNextMessage({ArrowIpcMessageType::SCHEMA}, /*end_of_stream_ok*/ false);
  DecodeSchema();
  return base_schema.get();
}

void IPCFileStreamReader::SetSchema(ArrowIpcSchema schema) {
  auto new_decoder = std::make_unique<ArrowIpcDecoder>(schema, allocator);
  new_decoder->SetValidation(validation);
  if (decoder) {
    new_decoder->ShareDictionaries(decoder->Dictionaries());
  }
  decoder = std::move(new_decoder);
  big_endian = schema.big_endian;
  base_schema = std::move(schema.schema);
}

const ArrowSchema* IPCFileStreamReader::GetOutputSchema() {
  if (HasProjection()) {
    return projected_schema.get();
  }
  return GetBaseSchema();
}

bool IPCFileStreamReader::GetNextBatch(ArrowArray* out) {
  while (true) {
    const auto message_type =
      ReadNextMessage({ArrowIpcMessageType::RECORD_BATCH,
                       ArrowIpcMessageType::DICTIONARY_BATCH});
    if (message_type == ArrowIpcMessageType::NONE) {
      out->release = nullptr;
      return false;
    }
    if (message_type == ArrowIpcMessageType::RECORD_BATCH) {
      break;
    }
    decoder->DecodeDictionary(message, GetBody());
  }
  decoder->DecodeBatch(message, GetBody(), projected_columns, *out);
  return true;
}

void IPCFileStreamReader::SetColumnProjection(
  std::span<const idx_t> column_indexes) {
  if (column_indexes.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Can't request zero fields projected from IpcStreamReader"));
  }
  // Ensure we have a file schema to work with
  GetBaseSchema();
  ArrowSchemaWrapper schema;
  ArrowSchemaInitOwned(schema.arrow_schema, "+s", std::string(),
                       column_indexes.size());
  for (idx_t i = 0; i < column_indexes.size(); i++) {
    ArrowSchemaCopy(*base_schema->children[column_indexes[i]],
                    *schema->children[i]);
  }
  projected_columns.assign_range(column_indexes);
  projected_schema = std::move(schema);
}

idx_t IPCFileStreamReader::DecodeMetadata() {
  // A stream written before Arrow 0.15 has no continuation token: its prefix is
  // the size alone
  if (message_prefix.continuation_token != ARROW_IPC_CONTINUATION) {
    const auto size = static_cast<int32_t>(message_prefix.continuation_token);
    if (size < 0) {
      ThrowUnexpectedToken(message_prefix.continuation_token);
    }
    return sizeof(uint32_t) + static_cast<idx_t>(size);
  }
  if (message_prefix.metadata_size < 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Arrow IPC message metadata size ",
                            message_prefix.metadata_size, " is negative"));
  }
  return sizeof(message_prefix) +
         static_cast<idx_t>(message_prefix.metadata_size);
}

bool IPCFileStreamReader::DecodeHeaderBuffer(const_data_ptr_t header,
                                             idx_t size) {
  const idx_t prefix =
    message_prefix.continuation_token == ARROW_IPC_CONTINUATION
      ? sizeof(message_prefix)
      : sizeof(uint32_t);
  header_size_bytes = size;
  if (size <= prefix) {
    finished = true;
    return true;
  }
  message = ArrowIpcMessage::Parse(header + prefix, size - prefix);
  return false;
}

ArrowIpcMessageType IPCFileStreamReader::DecodeMessage() {
  const auto message_header_size = DecodeMetadata();
  if (DecodeHeader(message_header_size)) {
    return ArrowIpcMessageType::NONE;
  }
  DecodeBody();
  return message.type;
}

ArrowIpcMessageType IPCFileStreamReader::ReadNextMessage(
  std::span<const ArrowIpcMessageType> expected_types, bool end_of_stream_ok) {
  const auto actual_type = ReadNextMessage();
  if (end_of_stream_ok && actual_type == ArrowIpcMessageType::NONE) {
    return actual_type;
  }
  for (const auto expected_type : expected_types) {
    if (expected_type == actual_type) {
      return actual_type;
    }
  }
  const auto expected = absl::StrJoin(
    expected_types, " or ", [](std::string* out, ArrowIpcMessageType type) {
      out->append(MessageTypeString(type));
    });
  const char* actual = actual_type == ArrowIpcMessageType::NONE
                         ? "end of stream"
                         : MessageTypeString(actual_type);
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
    ERR_MSG("Expected ", expected, " Arrow IPC message but got ", actual));
}

const char* IPCFileStreamReader::MessageTypeString(
  ArrowIpcMessageType message_type) {
  switch (message_type) {
    case ArrowIpcMessageType::SCHEMA:
      return "Schema";
    case ArrowIpcMessageType::RECORD_BATCH:
      return "RecordBatch";
    case ArrowIpcMessageType::DICTIONARY_BATCH:
      return "DictionaryBatch";
    case ArrowIpcMessageType::TENSOR:
      return "Tensor";
    case ArrowIpcMessageType::SPARSE_TENSOR:
      return "SparseTensor";
    default:
      return "Uninitialized";
  }
}

std::shared_ptr<MappedRowSource> IPCFileStreamReader::MapFile(
  ClientContext& context) {
  if (!positional || remote) {
    return nullptr;
  }
  auto& handle = *file_reader.handle;
  auto mapping = MapForReading(context, handle.GetPath(), handle.OnDiskFile(),
                               file_reader.FileSize(), 0);
  if (mapping) {
    rows = std::make_shared<MappedRowSource>(
      std::shared_ptr<MemoryMappedFile>(std::move(mapping)), context, nullptr);
  }
  return rows;
}

bool IPCFileStreamReader::TryReadFooter() {
  if (footer_read) {
    return !record_batch_blocks.empty();
  }
  footer_read = true;
  if (!positional) {
    return false;
  }
  const auto file_size = file_reader.FileSize();
  if (file_size < kArrowIPCFileHeaderSize + kArrowIPCFileFooterTailSize) {
    file_end_read = true;
    missing_footer = true;
    return false;
  }
  // A remote file pays a round trip per read, so its name says whether it is a
  // stream
  if (remote) {
    if (ParseFileNameExtensions(
          FileNameForRead(file_reader.handle->GetPath(), context))
          .format == "arrows") {
      return false;
    }
  } else {
    char magic[kArrowIPCFileMagicSize];
    file_reader.handle->Read(magic, kArrowIPCFileMagicSize, 0);
    if (std::memcmp(magic, kArrowIPCFileMagic, kArrowIPCFileMagicSize) != 0) {
      return false;
    }
  }
  if (base_schema->release) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("TryReadFooter must run before the schema is read"));
  }

  // One read usually holds the whole footer, which saves a round trip on remote
  // files
  const auto end_size = std::min<idx_t>(file_size, kFooterReadBytes);
  // A mismatch is reported by formatting the end of the buffer, so keep a NUL
  // past it
  auto end = allocator.Allocate(end_size + 1);
  end.get()[end_size] = 0;
  file_reader.handle->Read(end.get(), end_size, file_size - end_size);
  file_end_read = true;
  // The footer size may be corrupt, but a whole file always ends with the magic
  if (!EndsWithMagic(end.get() + end_size)) {
    missing_footer = true;
    return false;
  }

  int32_t footer_size;
  std::memcpy(&footer_size, end.get() + end_size - kArrowIPCFileFooterTailSize,
              sizeof(footer_size));
  if (footer_size <= 0 || static_cast<idx_t>(footer_size) >
                            file_size - kArrowIPCFileFooterTailSize) {
    return false;
  }

  const auto window_size =
    static_cast<idx_t>(footer_size) + kArrowIPCFileFooterTailSize;
  auto window = allocator.Allocate(window_size);
  if (window_size <= end_size) {
    std::memcpy(window.get(), end.get() + end_size - window_size, window_size);
  } else {
    file_reader.handle->Read(window.get(), window_size,
                             file_size - window_size);
  }
  auto footer = DecodeFooter(IpcBytes(window.get(), window_size));
  if (!footer || !CheckFooterBlocks(footer->record_batches, file_size) ||
      !CheckFooterBlocks(footer->dictionaries, file_size) ||
      footer->record_batches.empty()) {
    return false;
  }
  record_batch_blocks = std::move(footer->record_batches);
  dictionary_blocks = std::move(footer->dictionaries);
  footer_window = std::move(window);
  // The footer is the schema of record of a file, as other readers of the
  // format take it
  SetSchema(std::move(footer->schema));
  return true;
}

std::unique_ptr<ArrowIpcFooter> IPCFileStreamReader::DecodeFooter(
  IpcBytes window) {
  const auto footer_size = window.size - kArrowIPCFileFooterTailSize;
  try {
    return std::make_unique<ArrowIpcFooter>(
      ArrowIpcDecodeFooter(window.data, footer_size));
  } catch (const irs::SqlError&) {
    return nullptr;
  }
}

void IPCFileStreamReader::LoadFooter(IpcBytes window) {
  SetSchema(ArrowIpcDecodeFooterSchema(
    window.data, window.size - kArrowIPCFileFooterTailSize));
}

bool IPCFileStreamReader::TryIndexStream() {
  if (!positional || remote || !record_batch_blocks.empty() ||
      HasDictionary(*GetBaseSchema())) {
    return false;
  }
  const auto file_size = file_reader.FileSize();
  auto& handle = *file_reader.handle;
  ArrowIpcMessagePrefix prefix{};
  idx_t walked = 0;
  absl::Cleanup restore = [&] {
    if (rows) {
      rows->Mapping()->Release(0, walked);
    }
  };
  AllocatedData buffer;
  idx_t buffer_offset = 0;
  idx_t buffer_size = 0;
  idx_t index_ahead = kIndexHeaderBytes;
  std::unique_ptr<RowSourceCursor> ahead;
  if (rows) {
    ahead = rows->Cursor();
  }
  const auto view = [&](idx_t offset, idx_t size) -> const_data_ptr_t {
    if (rows && index_ahead == kIndexReadBytes) {
      ahead->ReadInPlace(offset, offset + size);
      return Mapped(offset, size);
    }
    if (offset < buffer_offset || offset + size > buffer_offset + buffer_size) {
      const auto want =
        std::min(std::max(size, index_ahead), file_size - offset);
      if (buffer.GetSize() < want) {
        buffer = allocator.Allocate(want);
      }
      handle.Read(buffer.get(), want, offset);
      buffer_offset = offset;
      buffer_size = want;
    }
    return buffer.get() + (offset - buffer_offset);
  };
  const auto read_prefix = [&](idx_t offset) {
    if (offset % 8 != 0 || file_size - offset < sizeof(prefix)) {
      return false;
    }
    std::memcpy(&prefix, view(offset, sizeof(prefix)), sizeof(prefix));
    return prefix.continuation_token == ARROW_IPC_CONTINUATION &&
           prefix.metadata_size >= 0;
  };
  const_data_ptr_t header = nullptr;
  ArrowIpcMessage scratch;
  const auto read_header = [&](idx_t offset, idx_t size) {
    header = view(offset, size);
    try {
      scratch =
        ArrowIpcMessage::Parse(header + sizeof(prefix), size - sizeof(prefix));
    } catch (const irs::SqlError&) {
      return false;
    }
    return true;
  };
  if (!read_prefix(0) || prefix.metadata_size == 0) {
    return false;
  }
  const auto schema_size =
    sizeof(prefix) + static_cast<idx_t>(prefix.metadata_size);
  if (schema_size > file_size || !read_header(0, schema_size) ||
      scratch.type != ArrowIpcMessageType::SCHEMA || scratch.body_length != 0) {
    return false;
  }
  auto schema = allocator.Allocate(schema_size);
  std::memcpy(schema.get(), header, schema_size);
  std::vector<ArrowIpcBlock> blocks;
  std::vector<idx_t> lengths;
  bool counted = CanCountWithoutBodies() && !NeedsEndianSwap() && decoder;
  idx_t offset = schema_size;
  while (offset < file_size) {
    if (!read_prefix(offset)) {
      return false;
    }
    if (prefix.metadata_size == 0) {
      break;
    }
    const auto header_size =
      sizeof(prefix) + static_cast<idx_t>(prefix.metadata_size);
    if (header_size > file_size - offset ||
        header_size > static_cast<idx_t>(std::numeric_limits<int32_t>::max()) ||
        !read_header(offset, header_size) ||
        scratch.type != ArrowIpcMessageType::RECORD_BATCH) {
      return false;
    }
    const auto body_size = static_cast<idx_t>(scratch.body_length);
    if (body_size > file_size - offset - header_size) {
      return false;
    }
    index_ahead =
      body_size < kCoalesceGapBytes ? kIndexReadBytes : kIndexHeaderBytes;
    if (counted && scratch.codec == ArrowIpcCodec::NONE) {
      try {
        lengths.push_back(static_cast<idx_t>(decoder->CountedLength(
          scratch, ArrowIpcBody{nullptr, nullptr, body_size}, count_column)));
      } catch (const irs::SqlError&) {
        counted = false;
      }
    } else {
      counted = false;
    }
    blocks.push_back(ArrowIpcBlock{static_cast<int64_t>(offset),
                                   static_cast<int32_t>(header_size), 0,
                                   static_cast<int64_t>(body_size)});
    offset += header_size + body_size;
    walked = offset;
  }
  if (blocks.empty()) {
    return false;
  }
  record_batch_blocks = std::move(blocks);
  if (counted) {
    record_batch_lengths = std::move(lengths);
  }
  schema_window = std::move(schema);
  return true;
}

IpcBytes IPCFileStreamReader::SchemaWindow() const {
  return IpcBytes(schema_window.get(),
                  static_cast<int64_t>(schema_window.GetSize()));
}

void IPCFileStreamReader::LoadSchemaMessage(IpcBytes window) {
  std::memcpy(&message_prefix, window.data, sizeof(message_prefix));
  if (DecodeHeaderBuffer(window.data, window.size) ||
      message.type != ArrowIpcMessageType::SCHEMA) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(
        "LoadSchemaMessage needs the schema message TryIndexStream read"));
  }
  DecodeSchema();
}

void IPCFileStreamReader::ReadFileEnd() {
  file_end_read = true;
  const auto file_size = file_reader.FileSize();
  if (file_size < kArrowIPCFileHeaderSize + kArrowIPCFileFooterTailSize) {
    missing_footer = true;
    return;
  }
  char magic[kArrowIPCFileMagicSize];
  file_reader.handle->Read(magic, kArrowIPCFileMagicSize,
                           file_size - kArrowIPCFileMagicSize);
  missing_footer = !EndsWithMagic(reinterpret_cast<const_data_ptr_t>(magic) +
                                  kArrowIPCFileMagicSize);
}

ArrowIpcBody IPCFileStreamReader::GetBody() {
  // A fetched block shares its allocation with neighbours, so the body points
  // where it starts
  ArrowIpcBody body;
  body.owner = message_body;
  body.data = cur_ptr;
  body.size = static_cast<idx_t>(cur_size);
  return body;
}
bool IPCFileStreamReader::DecodeHeader(const idx_t message_header_size) {
  // The size comes from the file, so it is checked before that much is
  // allocated
  CheckInFile(SequentialOffset(), message_header_size - sizeof(message_prefix));
  if (message_header.GetSize() < message_header_size) {
    message_header = allocator.Allocate(message_header_size);
  }
  std::memcpy(message_header.get(), &message_prefix, sizeof(message_prefix));
  SequentialRead(message_header.get() + sizeof(message_prefix),
                 message_header_size - sizeof(message_prefix));

  return DecodeHeaderBuffer(message_header.get(), message_header_size);
}

void IPCFileStreamReader::CheckInFile(idx_t start, idx_t size) {
  // A pipe has no size, so its sequential read reports the truncation instead
  if (!positional) {
    return;
  }
  const auto file_size = file_reader.FileSize();
  if (start > file_size || size > file_size - start) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Arrow IPC stream is truncated, it ends inside a message"));
  }
}

void IPCFileStreamReader::ReadBodyPositionally(data_ptr_t body,
                                               idx_t body_start,
                                               idx_t body_size) {
  // A body smaller than the buffer reads through it, which also buffers the
  // next header
  if (body_size < BufferedFileReader::BUFFER_SIZE) {
    SequentialRead(body, body_size);
    return;
  }
  ReadFileAt(*file_reader.handle, FileRead{body, body_size, body_start},
             context);
  file_reader.Seek(body_start + body_size);
}

bool IPCFileStreamReader::ProjectedRanges(idx_t body_size,
                                          std::vector<FileRange>& ranges) {
  if (!HasProjection() || body_size < kMinBodyBytesForRanges) {
    return false;
  }
  // Dictionary batches are decoded whole, and only a record batch has projected
  // fields
  if (message.type != ArrowIpcMessageType::RECORD_BATCH) {
    return false;
  }
  // Unions carried an extra buffer before V5, which shifts every later buffer
  // index
  if (message.version < ARROW_IPC_METADATA_V5) {
    return false;
  }
  // A swap rewrites buffers into scratch space, so their addresses stop meaning
  // offsets
  if (NeedsEndianSwap()) {
    return false;
  }

  try {
    // Compressed buffers are found at the same offsets, only their contents
    // differ
    decoder->ColumnRanges(message, projected_columns, ranges);
  } catch (const irs::SqlError&) {
    return false;
  }
  if (ranges.empty() || absl::c_any_of(ranges, [&](const FileRange& range) {
        return range.End() > body_size;
      })) {
    return false;
  }
  JoinRanges(ranges, CoalesceGap());

  idx_t projected_bytes = 0;
  for (const auto& range : ranges) {
    projected_bytes += range.size;
  }
  return static_cast<double>(projected_bytes) <=
         static_cast<double>(body_size) * kMaxProjectedFraction;
}

bool IPCFileStreamReader::TryReadProjectedBody(data_ptr_t body,
                                               idx_t body_start,
                                               idx_t body_size) {
  std::vector<FileRange> ranges;
  if (!ProjectedRanges(body_size, ranges)) {
    return false;
  }
  for (const auto& range : ranges) {
    ReadFileAt(
      *file_reader.handle,
      FileRead{body + range.offset, range.size, body_start + range.offset},
      context);
  }
  file_reader.Seek(body_start + body_size);
  return true;
}

void IPCFileStreamReader::DecodeBody() {
  message_body.reset();
  cur_ptr = nullptr;
  cur_size = 0;
  if (message.body_length <= 0) {
    return;
  }
  EnsureInputStreamAligned();
  // The padding belongs to the previous message, so take the offset after it
  const auto body_start = SequentialOffset();
  const auto body_size = static_cast<idx_t>(message.body_length);
  CheckInFile(body_start, body_size);
  // A swap reads the buffers it rewrites, and a compressed body must be decoded
  // to count
  if (skip_bodies && !NeedsEndianSwap() &&
      message.codec == ArrowIpcCodec::NONE) {
    // The read ahead fetches every byte anyway, and seeking drops a small
    // body's buffer
    if (scheduler || host) {
      SequentialSeek(body_start + body_size);
      SetUnreadBody(body_size);
      return;
    }
    if (body_size >= BufferedFileReader::BUFFER_SIZE && positional) {
      file_reader.Seek(body_start + body_size);
      SetUnreadBody(body_size);
      return;
    }
  }
  if (host && ViewHostBody(body_size)) {
    return;
  }
  auto body = std::make_shared<AllocatedData>(allocator.Allocate(body_size));
  if (scheduler || host || !positional) {
    SequentialRead(body->get(), body_size);
  } else if (!TryReadProjectedBody(body->get(), body_start, body_size)) {
    ReadBodyPositionally(body->get(), body_start, body_size);
  }
  cur_ptr = body->get();
  cur_size = static_cast<int64_t>(body_size);
  message_body = std::move(body);
}

void IPCFileStreamReader::SetUnreadBody(idx_t size) {
  // The view takes offsets inside the body and reads no byte, so untouched
  // pages back it
  if (unread_body.GetSize() < size) {
    unread_body = Allocator::DefaultAllocator().Allocate(size);
  }
  cur_ptr = unread_body.get();
  cur_size = static_cast<int64_t>(size);
}

bool IPCFileStreamReader::ViewHostBody(idx_t body_size) {
  std::vector<RowView> views;
  if (host->View(read_offset, body_size, views) < body_size ||
      views.size() != 1 || views[0].size < body_size ||
      reinterpret_cast<uintptr_t>(views[0].data) % 8 != 0) {
    return false;
  }
  cur_ptr = const_data_ptr_cast(views[0].data);
  cur_size = static_cast<int64_t>(body_size);
  message_body = std::move(views[0].owner);
  read_offset += body_size;
  return true;
}

void IPCFileStreamReader::SequentialRead(data_ptr_t target, idx_t size) {
  if (host) {
    idx_t done = 0;
    while (done < size) {
      const auto got = host->Read(char_ptr_cast(target + done), size - done,
                                  read_offset + done);
      if (got == 0 && (host->End().IsValid() || !host->Live())) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATA_CORRUPTED),
          ERR_MSG("not enough data in file to deserialize result"));
      }
      done += got;
    }
    read_offset += size;
    return;
  }
  if (!scheduler) {
    file_reader.ReadData(target, size);
    return;
  }
  // A remote stream is read in order, so the bytes after the current ones
  // download early
  if (!read_ahead) {
    read_ahead.emplace(remote_file.emplace(*file_reader.handle,
                                           file_reader.FileSize(), allocator,
                                           *scheduler, context));
    read_offset = 0;
  }
  const auto got = read_ahead->Read(char_ptr_cast(target), size, read_offset);
  read_offset += got;
  if (got < size) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
                    ERR_MSG("not enough data in file to deserialize result"));
  }
}

void IPCFileStreamReader::SequentialSeek(idx_t location) {
  if (host) {
    read_offset = location;
    return;
  }
  if (read_ahead) {
    if (location > file_reader.FileSize()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
                      ERR_MSG("not enough data in file to deserialize result"));
    }
    read_offset = location;
  } else {
    file_reader.Seek(location);
  }
}

bool IPCFileStreamReader::CanCountWithoutBodies() {
  GetBaseSchema();
  for (int64_t i = 0; i < base_schema->n_children; i++) {
    // A skipped dictionary batch leaves its fields without the values a decode
    // needs
    if (!HasDictionary(*base_schema->children[i])) {
      count_column = static_cast<idx_t>(i);
      countable = true;
      return true;
    }
  }
  return false;
}

void IPCFileStreamReader::CountOnly() {
  if (!countable && !CanCountWithoutBodies()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("NextBatchLength needs a field without dictionaries"));
  }
  skip_bodies = true;
}

bool IPCFileStreamReader::NextBatchLength(idx_t& length) {
  if (next_length) {
    if (next_block == end_block) {
      return false;
    }
    next_block++;
    length = *next_length++;
    return true;
  }
  CountOnly();
  ArrowIpcMessageType message_type;
  do {
    message_type = ReadNextMessage({ArrowIpcMessageType::RECORD_BATCH,
                                    ArrowIpcMessageType::DICTIONARY_BATCH});
    if (message_type == ArrowIpcMessageType::NONE) {
      return false;
    }
  } while (message_type != ArrowIpcMessageType::RECORD_BATCH);
  // The buffer sizes bound the rows, so a header cannot claim more than the
  // body holds
  length = static_cast<idx_t>(
    decoder->CountedLength(message, GetBody(), count_column));
  return true;
}

idx_t IPCFileStreamReader::CoalesceGap() const {
  return remote ? kRemoteCoalesceGapBytes : kCoalesceGapBytes;
}

idx_t IPCFileStreamReader::BlockBytes() const {
  idx_t bytes = 0;
  for (auto block = next_block; block != end_block; block++) {
    bytes += static_cast<idx_t>(block->metadata_length);
    if (!skip_bodies) {
      bytes += static_cast<idx_t>(block->body_length);
    }
  }
  return bytes;
}

bool IPCFileStreamReader::BlocksResident() const {
  if (!rows || next_block == end_block) {
    return false;
  }
  const auto& last = *(end_block - 1);
  const auto begin = static_cast<idx_t>(next_block->offset);
  const auto end = static_cast<idx_t>(last.offset) +
                   static_cast<idx_t>(last.metadata_length) +
                   (skip_bodies ? 0 : static_cast<idx_t>(last.body_length));
  return rows->Mapping()->IsCached(begin, end - begin);
}

bool IPCFileStreamReader::TryFetchBlocksWithoutWaiting() {
  if (rows) {
    if (!BlocksResident()) {
      return false;
    }
    FetchBlocks();
    return true;
  }
  return !remote && FetchBlocks(false, true);
}

bool IPCFileStreamReader::FetchBlocks(bool whole, bool without_waiting) {
  const auto count = static_cast<idx_t>(end_block - next_block);
  // Blocks are published after every read succeeded, so a failed fetch leaves
  // none
  fetched_blocks.clear();
  fetched_index = 0;
  std::vector<FetchedBlock> fetched(count);
  // Every column needs the whole body, which one read per run of blocks covers
  const bool projected =
    !whole && !skip_bodies && HasProjection() && !NeedsEndianSwap() &&
    projected_columns.size() < static_cast<idx_t>(GetBaseSchema()->n_children);
  std::vector<idx_t> whole_blocks;
  std::vector<idx_t> ranged_blocks;
  const auto min_ranged_body =
    remote ? kRemoteMinBodyBytesForRanges : kMinBodyBytesForRanges;
  for (idx_t i = 0; i < count; i++) {
    // Several reads of a small body cost more than the bytes they would save
    if (projected &&
        static_cast<idx_t>(next_block[i].body_length) >= min_ranged_body) {
      ranged_blocks.push_back(i);
    } else {
      whole_blocks.push_back(i);
    }
  }
  std::vector<FileRead> reads;
  PlanRuns(whole_blocks, skip_bodies, fetched, reads);
  // The header says where the projected buffers are, so it comes first
  if (rows) {
    for (const auto i : ranged_blocks) {
      const auto& block = next_block[i];
      ReadInPlace(static_cast<idx_t>(block.offset),
                  static_cast<idx_t>(block.metadata_length));
    }
  } else {
    PlanRuns(ranged_blocks, true, fetched, reads);
  }
  if (!ReadAll(reads, without_waiting)) {
    return false;
  }
  reads.clear();
  for (const auto i : ranged_blocks) {
    PlanProjectedBlock(next_block[i], fetched[i], reads);
  }
  if (!ReadAll(reads, without_waiting)) {
    return false;
  }
  fetched_blocks = std::move(fetched);
  return true;
}

void IPCFileStreamReader::PlanRuns(std::span<const idx_t> indexes,
                                   bool headers_only,
                                   std::span<FetchedBlock> fetched,
                                   std::vector<FileRead>& reads) {
  const auto gap = CoalesceGap();
  auto end_of = [&](const ArrowIpcBlock& block) {
    auto end = static_cast<idx_t>(block.offset) +
               static_cast<idx_t>(block.metadata_length);
    return headers_only ? end : end + static_cast<idx_t>(block.body_length);
  };
  idx_t i = 0;
  while (i < indexes.size()) {
    // Blocks next to each other in the file are read together, gaps included
    const auto begin = static_cast<idx_t>(next_block[indexes[i]].offset);
    auto end = end_of(next_block[indexes[i]]);
    idx_t j = i + 1;
    for (; j < indexes.size(); j++) {
      const auto& block = next_block[indexes[j]];
      const auto offset = static_cast<idx_t>(block.offset);
      if (offset < end || offset - end > gap) {
        break;
      }
      end = end_of(block);
    }
    std::shared_ptr<void> owner;
    const_data_ptr_t run;
    if (rows && !headers_only) {
      owner = MappedOwner(begin, end);
      run = Mapped(begin, end - begin);
      ReadInPlace(begin, end - begin);
    } else {
      auto data =
        std::make_shared<AllocatedData>(allocator.Allocate(end - begin));
      reads.push_back(FileRead{data->get(), end - begin, begin});
      run = data->get();
      owner = std::move(data);
    }
    for (idx_t k = i; k < j; k++) {
      const auto offset = static_cast<idx_t>(next_block[indexes[k]].offset);
      fetched[indexes[k]] = FetchedBlock{owner, run + (offset - begin)};
    }
    i = j;
  }
}

void IPCFileStreamReader::PlanProjectedBlock(const ArrowIpcBlock& block,
                                             FetchedBlock& fetched,
                                             std::vector<FileRead>& reads) {
  const auto metadata_size = static_cast<idx_t>(block.metadata_length);
  const auto body_size = static_cast<idx_t>(block.body_length);
  const auto block_start = static_cast<idx_t>(block.offset);
  data_ptr_t body = nullptr;
  if (rows) {
    fetched = FetchedBlock{
      MappedOwner(block_start, block_start + metadata_size + body_size),
      Mapped(block_start, metadata_size + body_size)};
  } else {
    auto data = std::make_shared<AllocatedData>(
      allocator.Allocate(metadata_size + body_size));
    std::memcpy(data->get(), fetched.ptr, metadata_size);
    body = data->get() + metadata_size;
    fetched = FetchedBlock{std::move(data), body - metadata_size};
  }

  std::vector<FileRange> ranges;
  // The header decodes here only to find the buffers, the scan decodes it again
  if (!DecodeBlockHeader(block, fetched) ||
      !ProjectedRanges(body_size, ranges)) {
    ranges.assign(1, {.offset = 0, .size = body_size});
  }
  const auto body_start = block_start + metadata_size;
  for (const auto& range : ranges) {
    if (rows) {
      ReadInPlace(body_start + range.offset, range.size);
    } else {
      reads.push_back(
        FileRead{body + range.offset, range.size, body_start + range.offset});
    }
  }
}

bool IPCFileStreamReader::ReadAll(std::span<const FileRead> reads,
                                  bool without_waiting) {
  if (without_waiting) {
    for (const auto& read : reads) {
      if (!file_reader.handle->TryReadWithoutWaiting(
            context, read.target, read.size, read.location)) {
        return false;
      }
    }
    return true;
  }
  // Local reads are cheap one after another, remote ones each wait a round trip
  if (scheduler && reads.size() > 1) {
    ReadConcurrently(*scheduler, *file_reader.handle, reads, context);
    return true;
  }
  for (const auto& read : reads) {
    ReadFileAt(*file_reader.handle, read, context);
  }
  return true;
}

void IPCFileStreamReader::ReadInPlace(idx_t location, idx_t size) {
  rows->Want(location, location + size);
  file_reader.handle->ReadInPlace(context, size, location);
}

bool IPCFileStreamReader::DecodeBlockHeader(const ArrowIpcBlock& block,
                                            const FetchedBlock& fetched) {
  std::memcpy(&message_prefix, fetched.ptr, sizeof(message_prefix));
  if (message_prefix.continuation_token != ARROW_IPC_CONTINUATION) {
    ThrowUnexpectedToken(message_prefix.continuation_token);
  }
  const auto header_size = DecodeMetadata();
  if (header_size > static_cast<idx_t>(block.metadata_length)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Arrow IPC message header is larger than its footer block"));
  }
  // An end of stream marker has no body, and a footer block should never name
  // one
  return !DecodeHeaderBuffer(fetched.ptr, header_size);
}

ArrowIpcMessageType IPCFileStreamReader::DecodeFetchedBlock(
  const ArrowIpcBlock& block, const FetchedBlock& fetched) {
  if (!DecodeBlockHeader(block, fetched)) {
    return ArrowIpcMessageType::NONE;
  }
  // A dictionary batch among the record batches would change dictionaries
  // readers share
  if (!reading_dictionaries &&
      message.type == ArrowIpcMessageType::DICTIONARY_BATCH) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG(
        "Arrow IPC footer names a dictionary batch as a record batch block"));
  }
  message_body.reset();
  cur_ptr = nullptr;
  cur_size = 0;
  if (message.body_length > 0) {
    const auto body_size = static_cast<idx_t>(message.body_length);
    if (body_size > static_cast<idx_t>(block.body_length)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Arrow IPC message body is larger than its footer block"));
    }
    if (skip_bodies && !NeedsEndianSwap() &&
        message.codec == ArrowIpcCodec::NONE) {
      SetUnreadBody(body_size);
    } else if (fetched.body) {
      message_body = fetched.body;
      cur_ptr = fetched.body_ptr;
      cur_size = static_cast<int64_t>(body_size);
    } else if (skip_bodies) {
      // Only the header was fetched, and a swapped or compressed body is read
      // to count it
      const auto body_start = static_cast<idx_t>(block.offset) +
                              static_cast<idx_t>(block.metadata_length);
      if (rows) {
        if (NeedsEndianSwap()) {
          ReadInPlace(body_start, body_size);
        }
        message_body = MappedOwner(body_start, body_start + body_size);
        cur_ptr = Mapped(body_start, body_size);
      } else {
        auto body =
          std::make_shared<AllocatedData>(allocator.Allocate(body_size));
        ReadFileAt(*file_reader.handle,
                   FileRead{body->get(), body_size, body_start}, context);
        cur_ptr = body->get();
        message_body = std::move(body);
      }
      cur_size = static_cast<int64_t>(body_size);
    } else {
      message_body = fetched.data;
      cur_ptr = fetched.ptr + block.metadata_length;
      cur_size = static_cast<int64_t>(body_size);
    }
  }
  return message.type;
}

bool IPCFileStreamReader::NeedsDictionaries() {
  return HasDictionary(*GetOutputSchema());
}

void IPCFileStreamReader::LoadDictionaries(
  std::span<const ArrowIpcBlock> blocks) {
  if (blocks.empty()) {
    return;
  }
  SetBlocks(blocks.data(), blocks.data() + blocks.size());
  // Dictionaries are decoded whole, so a projection has no ranges to read
  FetchBlocks(true);
  // Only dictionary blocks are named, so the read decodes them all and reaches
  // the end
  ArrowArrayWrapper none;
  reading_dictionaries = true;
  if (GetNextBatch(none.get())) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Arrow IPC footer names a record batch as a dictionary block"));
  }
  reading_dictionaries = false;
}

bool IPCFileStreamReader::PlainRecordBatch(const ArrowIpcBlock& block) {
  const auto offset = static_cast<idx_t>(block.offset);
  const auto size = static_cast<idx_t>(block.metadata_length);
  ReadInPlace(offset, size);
  return DecodeBlockHeader(block,
                           FetchedBlock{nullptr, Mapped(offset, size)}) &&
         message.type == ArrowIpcMessageType::RECORD_BATCH &&
         message.codec == ArrowIpcCodec::NONE && !NeedsEndianSwap();
}

void IPCFileStreamReader::SetBlocks(const ArrowIpcBlock* begin,
                                    const ArrowIpcBlock* end,
                                    const idx_t* lengths) {
  next_block = begin;
  end_block = end;
  next_length = lengths;
  finished = false;
  fetched_blocks.clear();
  fetched_index = 0;
}

bool IPCFileStreamReader::ClaimsStream() {
  return !positional && !HasDictionary(*GetBaseSchema());
}

bool IPCFileStreamReader::ReadMessages(idx_t min_body_bytes,
                                       StreamMessages& out) {
  out = StreamMessages();
  idx_t body_bytes = 0;
  while (body_bytes < min_body_bytes &&
         ReadNextMessage({ArrowIpcMessageType::RECORD_BATCH}) !=
           ArrowIpcMessageType::NONE) {
    const auto header_size = static_cast<idx_t>(header_size_bytes);
    auto header =
      std::make_shared<AllocatedData>(allocator.Allocate(header_size));
    std::memcpy(header->get(), message_header.get(), header_size);
    const auto header_ptr = header->get();
    out.blocks.push_back(
      ArrowIpcBlock{0, static_cast<int32_t>(header_size), 0, cur_size});
    out.fetched.push_back(FetchedBlock{std::move(header), header_ptr,
                                       std::move(message_body), cur_ptr});
    body_bytes += static_cast<idx_t>(cur_size);
  }
  return !out.blocks.empty();
}

void IPCFileStreamReader::SetMessages(StreamMessages messages) {
  message_blocks = std::move(messages.blocks);
  SetBlocks(message_blocks.data(),
            message_blocks.data() + message_blocks.size());
  fetched_blocks = std::move(messages.fetched);
}

ArrowIpcMessageType IPCFileStreamReader::ReadNextMessage() {
  if (next_block) {
    if (next_block == end_block) {
      // The decoded arrays keep what they use, so the claim's buffers can go
      // now
      fetched_blocks.clear();
      message_body.reset();
      return ArrowIpcMessageType::NONE;
    }
    // A scan that scheduled no reads ahead fetches its blocks on the first
    // message
    if (fetched_blocks.empty()) {
      FetchBlocks();
    }
    // TryReadFooter checked that the block lies inside the file on an aligned
    // offset
    const auto& block = *next_block++;
    return DecodeFetchedBlock(block, fetched_blocks[fetched_index++]);
  }
  if (finished) {
    return ArrowIpcMessageType::NONE;
  }
  if (progress_offset) {
    progress_offset->store(SequentialOffset());
  }
  if (host) {
    host->Release(read_offset);
  }

  // If there is no more data to be read, we're done!
  idx_t message_start = SequentialOffset();
  try {
    EnsureInputStreamAligned();
    message_start = SequentialOffset();
    SequentialRead(reinterpret_cast<data_ptr_t>(&message_prefix),
                   sizeof(message_prefix));

    // Read the embedded stream after the file header.
    if (SequentialOffset() == kArrowIPCFileHeaderSize &&
        std::memcmp(kArrowIPCFileMagic, &message_prefix,
                    kArrowIPCFileHeaderSize) == 0) {
      // A file ends with its footer, so one without it is a partial copy
      if (positional && !file_end_read) {
        ReadFileEnd();
      }
      if (missing_footer) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
          ERR_MSG("Arrow IPC file \"", file_reader.handle->GetPath(),
                  "\" is truncated, it has no footer"));
      }
      uint32_t token;
      do {
        SequentialRead(reinterpret_cast<data_ptr_t>(&token), sizeof(token));
      } while (token != ARROW_IPC_CONTINUATION);
      // Read the metadata size
      message_prefix.continuation_token = ARROW_IPC_CONTINUATION;
      SequentialRead(
        reinterpret_cast<data_ptr_t>(&message_prefix.metadata_size),
        sizeof(message_prefix.metadata_size));
    } else if (message_prefix.continuation_token != ARROW_IPC_CONTINUATION) {
      ThrowUnexpectedToken(message_prefix.continuation_token);
    }
  } catch (const irs::DataCorrupted&) {
    // A stream may stop at a message boundary, but a pipe has no size to
    // compare against
    if (SequentialOffset() > message_start ||
        (positional && message_start < file_reader.FileSize())) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG(
          "Arrow IPC stream is truncated, it ends inside a message prefix"));
    }
    finished = true;
    return ArrowIpcMessageType::NONE;
  }

  try {
    return DecodeMessage();
  } catch (const irs::DataCorrupted&) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Arrow IPC stream is truncated, it ends inside a message"));
  }
}

void IPCFileStreamReader::EnsureInputStreamAligned() {
  uint8_t padding[8];
  int padding_bytes = 8 - (SequentialOffset() % 8);
  if (padding_bytes != 8) {
    SequentialRead(padding, padding_bytes);
  }
  D_ASSERT((SequentialOffset() % 8) == 0);
}

}  // namespace duckdb::ext_arrow
