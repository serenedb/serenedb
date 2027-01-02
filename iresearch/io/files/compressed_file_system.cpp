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

#include "iresearch/io/files/compressed_file_system.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <zlib.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/log/manager.hpp"
#include "iresearch/utils/compression/block_codecs.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

namespace duckdb {

static constexpr idx_t DIRECT_READ_BYTES = 1 << 16;

FileCompressionType FileStreamDecoder::Verify(
  const FileCompressionType& candidate, idx_t size,
  absl::FunctionRef<void(char*, idx_t)> read) {
  char prefix[SIGNATURE_SIZE];
  size = std::min<idx_t>(size, sizeof(prefix));
  if (size) {
    read(prefix, size);
  }
  return Detect({prefix, size}, true, candidate);
}

FileCompressionType FileStreamDecoder::Detect(
  std::string_view prefix, bool at_eof, const FileCompressionType& candidate) {
  constexpr std::string_view gzip = "\x1f\x8b";
  constexpr std::string_view zstd = "\x28\xb5\x2f\xfd";
  constexpr std::string_view skippable_tail = "\x2a\x4d\x18";
  const bool skippable =
    !prefix.empty() && (static_cast<uint8_t>(prefix[0]) & 0xf0) == 0x50;
  const bool any = candidate.IsAutoDetect();
  const bool allow_gzip = any || candidate == FileCompressionType::GZIP;
  const bool allow_zstd = any || candidate == FileCompressionType::ZSTD;
  if (allow_gzip && prefix.starts_with(gzip)) {
    return FileCompressionType::GZIP;
  }
  if (allow_zstd &&
      (prefix.starts_with(zstd) ||
       (skippable && prefix.substr(1).starts_with(skippable_tail)))) {
    return FileCompressionType::ZSTD;
  }
  const bool partial_zstd =
    zstd.starts_with(prefix) ||
    (skippable && skippable_tail.starts_with(prefix.substr(1)));
  if (!at_eof && ((allow_gzip && gzip.starts_with(prefix)) ||
                  (allow_zstd && partial_zstd))) {
    return FileCompressionType::AUTO_DETECT;
  }
  return FileCompressionType::UNCOMPRESSED;
}

void FileStreamDecoder::Start(CompressedFileSystem& fs) {
  name = absl::AsciiStrToUpper(fs.GetCompressionType().ToString());
  decoder.emplace(fs.GetStreamCodec());
}

void FileStreamDecoder::Start(const FileCompressionType& type,
                              FileSystem& codecs) {
  registry = type.IsAutoDetect() ? &codecs : nullptr;
  if (type.IsCompressed()) {
    auto fs = codecs.GetCompressedFileSystem(type, {});
    if (!fs) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Unsupported stream compression: ", type.ToString()));
    }
    Start(*fs);
  }
}

std::string_view FileStreamDecoder::Probe(
  std::string_view& input, const FileCompressionType& candidate) {
  D_ASSERT(Detecting() && !input.empty());
  if (!size && input.size() > sizeof(prefix)) {
    Start(Detect(input, false, candidate), *registry);
    return {};
  }
  auto n = std::min(input.size(), sizeof(prefix) - size);
  memcpy(prefix + size, input.data(), n);
  size += NumericCast<uint8_t>(n);
  input.remove_prefix(n);
  std::string_view bytes(prefix, size);
  Start(Detect(bytes, false, candidate), *registry);
  if (decoder) {
    buffered = bytes;
    return {};
  }
  return Detecting() ? std::string_view{} : bytes;
}

idx_t FileStreamDecoder::Decode(std::string_view& input,
                                std::span<char> output) {
  auto& bytes = buffered.empty() ? input : buffered;
  auto in = const_data_ptr_cast(bytes.data());
  auto out = data_ptr_cast(output.data());
  idx_t left = bytes.size();
  idx_t room = output.size();
  std::string error;
  if (!decoder->Decode(in, left, out, room, error)) {
    if (error == "incorrect header check") {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Input is not a ", name, " stream: ", path));
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Failed to decode ", name, " stream ", path, ": ", error));
  }
  bytes.remove_prefix(bytes.size() - left);
  drain = room == 0;
  return output.size() - room;
}

std::string_view FileStreamDecoder::Finish() const {
  if (!decoder) {
    return Detecting() ? std::string_view(prefix, size) : std::string_view{};
  }
  if (!decoder->Started()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Input is not a ", name, " stream: ", path));
  }
  if (decoder->InStream()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Unexpected end of ", name, " stream: ", path));
  }
  return {};
}

namespace {

class CodecPieceCompressor : public PieceCompressor {
 public:
  CodecPieceCompressor(BlockCodec codec, int level, bool whole_frames_p,
                       bool crc_p)
    : compressor(codec, level), whole_frames(whole_frames_p), crc(crc_p) {}

  void Compress(std::span<const std::span<const data_t>> inputs, bool last,
                CompressedPiece& piece) override {
    idx_t total = 0;
    auto checksum = crc32_z(0, nullptr, 0);
    for (auto& input : inputs) {
      total += input.size();
      if (crc) {
        checksum = crc32_z(checksum, input.data(), input.size());
      }
    }
    piece.size = 0;
    piece.Reserve(compressor.MaxCompressedSize(total));
    piece.size = compressor.Compress(inputs, whole_frames || last,
                                     piece.data.get(), piece.data.GetSize());
    piece.input_size = total;
    piece.input_crc = crc ? UnsafeNumericCast<uint32_t>(checksum) : 0;
    piece.last = last;
  }

 private:
  BlockCompressor compressor;
  const bool whole_frames;
  const bool crc;
};

}  // namespace

std::unique_ptr<PieceCompressor> CreateCodecPieceCompressor(BlockCodec codec,
                                                            int level,
                                                            bool whole_frames,
                                                            bool crc) {
  return std::make_unique<CodecPieceCompressor>(codec, level, whole_frames,
                                                crc);
}

data_ptr_t CompressedPiece::Reserve(idx_t count) {
  if (data.GetSize() - size < count) {
    GrowAllocatedData(Allocator::DefaultAllocator(), data, size,
                      std::max(size + count, 2 * data.GetSize()));
  }
  return data.get() + size;
}

void PieceCompressor::Compress(const_data_ptr_t data, idx_t size,
                               CompressedPiece& piece, bool last) {
  const std::span<const data_t> input(data, size);
  Compress(std::span<const std::span<const data_t>>(&input, 1), last, piece);
}

BlockCodec CompressedFileSystem::GetStreamCodec() const {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), " does not support stream decompression"));
}

std::unique_ptr<PiecedFile> CreatePiecedFile(
  FileSystem& fs, const FileCompressionType& compression,
  const std::string& path, std::optional<int64_t> level) {
  auto compressed = fs.GetCompressedFileSystem(compression, path);
  return compressed ? compressed->CreatePieces(level) : nullptr;
}

FileStreamReader::FileStreamReader(CompressedFileSystem& fs,
                                   std::string_view path)
  : decoder(path),
    input_size(fs.InBufferSize()),
    output_size(fs.OutBufferSize()) {
  decoder.Start(fs);
}

FileStreamReader::FileStreamReader(FileSystem& codecs, std::string_view path,
                                   FileCompressionType candidate)
  : decoder(path),
    candidate(std::move(candidate)),
    input_size(DIRECT_READ_BYTES),
    output_size(DIRECT_READ_BYTES) {
  decoder.Start(FileCompressionType::AUTO_DETECT, codecs);
}

CompressedFile::CompressedFile(CompressedFileSystem& fs,
                               std::unique_ptr<FileHandle>&& child_handle_p)
  : FileHandle(fs, child_handle_p->path, child_handle_p->GetFlags()),
    compressed_fs(fs),
    child_handle(std::move(child_handle_p)) {
  // The real on-disk I/O happens on the (compressed) child handle; attribute
  // the bytes there instead of double-counting the uncompressed bytes that pass
  // through this wrapper handle.
  track_io = false;
}

CompressedFile::~CompressedFile() {
  try {
    if (write && !initialized) {
      AbortCompressedWrite();
    } else {
      Close();
    }
  } catch (std::exception& ex) {
    if (child_handle) {
      // FIXME: Make any log context available here.
      try {
        if (const auto& logger = child_handle->logger) {
          DUCKDB_LOG_ERROR(
            logger,
            absl::StrCat("CompressedFile::~CompressedFile()\t\t",
                         irs::pg::FullMessage(irs::pg::ToSqlError(ex))));
        }
      } catch (...) {  // NOLINT
      }
    }
  } catch (...) {  // NOLINT
  }
}

void CompressedFile::Initialize(QueryContext context, bool write) {
  Clear();
  initialized = false;

  this->context = context;
  this->write = write;
  compressed_bytes_consumed.store(0, std::memory_order_relaxed);
  if (write) {
    pieced = compressed_fs.CreatePieces(std::nullopt);
    if (!pieced) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Writing is not supported for compressed file \"", path, "\""));
    }
    compressor = pieced->CreateCompressor();
    auto head = pieced->Head();
    if (!head.empty()) {
      child_handle->Write(context, head.data(), head.size());
    }
  } else {
    reader = std::make_unique<FileStreamReader>(compressed_fs, path);
    if (ignore_checksums) {
      reader->decoder.IgnoreChecksums();
    }
  }
  initialized = true;
}

void CompressedFile::IgnoreChecksums() {
  ignore_checksums = true;
  if (reader) {
    reader->decoder.IgnoreChecksums();
  }
}

int64_t CompressedFile::ReadData(void* buffer, int64_t remaining) {
  return reader ? reader->Read(context, *child_handle, buffer, remaining,
                               &compressed_bytes_consumed)
                : 0;
}

int64_t FileStreamReader::Read(QueryContext context, FileHandle& child,
                               void* buffer, int64_t remaining,
                               std::atomic<idx_t>* progress) {
  std::span destination(static_cast<char*>(buffer),
                        NumericCast<idx_t>(remaining));
  const bool direct = destination.size() >= DIRECT_READ_BYTES;
  while (!destination.empty()) {
    // first check if there are decoded bytes available in the internal buffer
    if (!decoded.empty()) {
      // there are! copy them into the output buffer
      const auto available = std::min(destination.size(), decoded.size());
      memcpy(destination.data(), decoded.data(), available);
      decoded.remove_prefix(available);
      destination = destination.subspan(available);
      if (!decoder.IsCompressed()) {
        break;
      }
      continue;
    }
    if (eof) {
      break;
    }
    if (decoder.Detecting()) {
      char header[FileStreamDecoder::SIGNATURE_SIZE];
      const auto n = child.Read(context, header, decoder.ProbeSize());
      if (!n) {
        eof = true;
        decoded = decoder.Finish();
      } else {
        std::string_view bytes(header, NumericCast<idx_t>(n));
        decoded = decoder.Probe(bytes, candidate);
      }
      continue;
    }
    if (!decoder.IsCompressed()) {
      return child.Read(context, buffer, destination.size());
    }
    // ran out of buffer: read more data from the child stream if none available
    if (!decoder.HasInput(encoded)) {
      // empty input buffer: refill from the start
      if (!input) {
        input = std::make_unique_for_overwrite<char[]>(input_size);
      }
      auto size = child.Read(context, input.get(), input_size);
      if (size <= 0) {
        decoder.Finish();
        eof = true;
        break;
      }
      encoded = {input.get(), NumericCast<idx_t>(size)};
      bytes_read += encoded.size();
    }

    if (!direct && !output) {
      output = std::make_unique_for_overwrite<char[]>(output_size);
    }
    auto target = direct
                    ? destination.first(std::min<idx_t>(
                        destination.size(), NumericLimits<uint32_t>::Maximum()))
                    : std::span(output.get(), output_size);
    const auto produced = decoder.Decode(encoded, target);
    if (direct) {
      destination = destination.subspan(produced);
    } else {
      decoded = {target.data(), produced};
    }
    // the input that remains in the buffer has not been consumed by the
    // decompressor yet
    if (progress) {
      progress->store(bytes_read - encoded.size(), std::memory_order_relaxed);
    }
  }
  return remaining - NumericCast<int64_t>(destination.size());
}

int64_t CompressedFile::WriteData(data_ptr_t buffer, int64_t nr_bytes) {
  const auto total = UnsafeNumericCast<idx_t>(nr_bytes);
  idx_t offset = 0;
  while (offset < total) {
    if (pending_size == 0 && total - offset >= PIECE_BYTES) {
      WritePiece(buffer + offset, PIECE_BYTES, false);
      offset += PIECE_BYTES;
      continue;
    }
    if (!pending) {
      pending = std::make_unique_for_overwrite<data_t[]>(PIECE_BYTES);
    }
    const auto count = std::min(PIECE_BYTES - pending_size, total - offset);
    memcpy(pending.get() + pending_size, buffer + offset, count);
    pending_size += count;
    offset += count;
    if (pending_size == PIECE_BYTES) {
      WritePiece(pending.get(), pending_size, false);
      pending_size = 0;
    }
  }
  return nr_bytes;
}

void CompressedFile::WritePiece(const_data_ptr_t data, idx_t size, bool last) {
  compressor->Compress(data, size, piece, last);
  child_handle->Write(context, piece.data.get(), piece.size);
  pieced->Append(piece);
}

// Clear does most of the heavy lifting of a close, but leaves the child_handle
// intact. Specifically it is separated out to support upstream Reset() calls
// from the FileSystem, which should tear down / reset ephemeral state but leave
// persistent state (child_handle) intact.
void CompressedFile::Clear() {
  if (pieced) {
    if (pending_size > 0) {
      WritePiece(pending.get(), pending_size, true);
      pending_size = 0;
    }
    auto tail = pieced->Tail();
    pieced.reset();
    compressor.reset();
    pending.reset();
    if (!tail.empty()) {
      child_handle->Write(context, tail.data(), tail.size());
    }
  }
  reader.reset();
}

void CompressedFile::Close() {
  try {
    Clear();
  } catch (...) {
    auto error = std::current_exception();
    try {
      AbortCompressedWrite();
    } catch (...) {  // NOLINT
    }
    std::rethrow_exception(error);
  }

  auto child = std::move(child_handle);
  if (child) {
    child->Close();
  }
}

void CompressedFile::AbortCompressedWrite() {
  initialized = false;
  pieced.reset();
  compressor.reset();
  pending.reset();
  pending_size = 0;
  reader.reset();
  auto child = std::move(child_handle);
  if (child) {
    child->AbortWrite();
  }
}

std::unique_ptr<FileHandle> CompressedFileSystem::OpenCompressedFile(
  QueryContext context, std::unique_ptr<FileHandle> handle, bool write) {
  absl::Cleanup abort = [&] {
    if (handle) {
      handle->AbortWriteQuietly();
    }
  };
  auto file = std::make_unique<CompressedFile>(*this, std::move(handle));
  file->Initialize(context, write);
  return file;
}

int64_t CompressedFileSystem::Read(FileHandle& handle, void* buffer,
                                   int64_t nr_bytes) {
  auto& compressed_file = downCast<CompressedFile>(handle);
  return compressed_file.ReadData(buffer, nr_bytes);
}

int64_t CompressedFileSystem::Write(FileHandle& handle, void* buffer,
                                    int64_t nr_bytes) {
  auto& compressed_file = downCast<CompressedFile>(handle);
  return compressed_file.WriteData(data_ptr_cast(buffer), nr_bytes);
}

void CompressedFileSystem::Reset(FileHandle& handle) {
  auto& compressed_file = downCast<CompressedFile>(handle);
  compressed_file.child_handle->Reset();
  // Preserve the query context across a reset so re-reads (e.g. the scan after
  // the CSV sniffer) stay attributed.
  compressed_file.Initialize(compressed_file.context, compressed_file.write);
}

FileMetadata CompressedFileSystem::Stats(FileHandle& handle) {
  return downCast<CompressedFile>(handle).child_handle->Stats();
}

timestamp_t CompressedFileSystem::GetLastModifiedTime(FileHandle& handle) {
  auto& child = *downCast<CompressedFile>(handle).child_handle;
  return child.file_system.GetLastModifiedTime(child);
}

int64_t CompressedFileSystem::GetFileSize(FileHandle& handle) {
  auto& compressed_file = downCast<CompressedFile>(handle);
  return NumericCast<int64_t>(compressed_file.child_handle->GetFileSize());
}

bool CompressedFileSystem::OnDiskFile(FileHandle& handle) {
  auto& compressed_file = downCast<CompressedFile>(handle);
  return compressed_file.child_handle->OnDiskFile();
}

void CompressedFileSystem::AbortFileWrite(FileHandle& handle) {
  downCast<CompressedFile>(handle).AbortCompressedWrite();
}

}  // namespace duckdb
