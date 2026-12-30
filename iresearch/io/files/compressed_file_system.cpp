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

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <zlib.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/log/manager.hpp"
#include "iresearch/utils/compression/block_codecs.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

namespace duckdb {

static constexpr idx_t DIRECT_READ_BYTES = 1 << 16;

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
      throw NotImplementedException("Unsupported stream compression: %s",
                                    type.ToString());
    }
    Start(*fs);
  }
}

std::string_view FileStreamDecoder::Probe(std::string_view& input) {
  D_ASSERT(Detecting() && !input.empty());
  if (!size && input.size() >= sizeof(prefix)) {
    Start(Detect(input, false, FileCompressionType::AUTO_DETECT), *registry);
    return {};
  }
  auto n = std::min(input.size(), sizeof(prefix) - size);
  memcpy(prefix + size, input.data(), n);
  size += NumericCast<uint8_t>(n);
  input.remove_prefix(n);
  std::string_view bytes(prefix, size);
  Start(Detect(bytes, false, FileCompressionType::AUTO_DETECT), *registry);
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
      throw IOException("Input is not a %s stream: %s", name,
                        std::string(path));
    }
    throw IOException("Failed to decode %s stream %s: %s", name,
                      std::string(path), error);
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
    throw IOException("Input is not a %s stream: %s", name, std::string(path));
  }
  if (decoder->InStream()) {
    throw IOException("Unexpected end of %s stream: %s", name,
                      std::string(path));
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

PieceCompressor::~PieceCompressor() = default;

void PieceCompressor::Compress(const_data_ptr_t data, idx_t size,
                               CompressedPiece& piece, bool last) {
  const std::span<const data_t> input(data, size);
  Compress(std::span<const std::span<const data_t>>(&input, 1), last, piece);
}

PiecedFile::~PiecedFile() = default;

std::string PiecedFile::Head() const { return std::string(); }

void PiecedFile::Append(const CompressedPiece&) {}

std::string PiecedFile::Tail() const { return std::string(); }

bool CompressedFileSystem::CanHandleFile(const std::string& fpath) {
  return false;
}

BlockCodec CompressedFileSystem::GetStreamCodec() const {
  throw NotImplementedException("%s does not support stream decompression",
                                GetName());
}

std::unique_ptr<PiecedFile> CompressedFileSystem::CreatePieces(
  std::optional<int64_t>) {
  return nullptr;
}

bool CompressedFileSystem::FindPieces(const_data_ptr_t, idx_t,
                                      std::vector<PieceSpan>&) {
  return false;
}

std::unique_ptr<PieceDecompressor> CompressedFileSystem::CreateDecompressor() {
  return nullptr;
}

PieceDecompressor::~PieceDecompressor() = default;

std::unique_ptr<PiecedFile> CreatePiecedFile(
  FileSystem& fs, const FileCompressionType& compression,
  const std::string& path, std::optional<int64_t> level) {
  auto compressed = fs.GetCompressedFileSystem(compression, path);
  return compressed ? compressed->CreatePieces(level) : nullptr;
}

struct CompressedFile::ReadState {
  ReadState(CompressedFileSystem& fs, std::string_view path)
    : decoder(path),
      input_size(fs.InBufferSize()),
      output_size(fs.OutBufferSize()),
      input(std::make_unique_for_overwrite<char[]>(input_size)),
      output(std::make_unique_for_overwrite<char[]>(output_size)) {
    decoder.Start(fs);
  }

  FileStreamDecoder decoder;
  // various buffers & views
  const idx_t input_size;
  const idx_t output_size;
  std::unique_ptr<char[]> input;
  std::unique_ptr<char[]> output;
  std::string_view encoded;
  std::string_view decoded;
};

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
      ErrorData data(ex);
      try {
        if (const auto& logger = child_handle->logger) {
          DUCKDB_LOG_ERROR(logger,
                           absl::StrCat("CompressedFile::~CompressedFile()\t\t",
                                        data.Message()));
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
  compressed_bytes_read = 0;
  compressed_bytes_consumed.store(0, std::memory_order_relaxed);
  if (write) {
    pieced = compressed_fs.CreatePieces(std::nullopt);
    if (!pieced) {
      throw NotImplementedException(
        "Writing is not supported for compressed file \"%s\"", path);
    }
    compressor = pieced->CreateCompressor();
    auto head = pieced->Head();
    if (!head.empty()) {
      child_handle->Write(context, head.data(), head.size());
    }
  } else {
    reader = std::make_unique<ReadState>(compressed_fs, path);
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

idx_t CompressedFile::GetProgress() {
  return compressed_bytes_consumed.load(std::memory_order_relaxed);
}

bool CompressedFile::IsPipe() { return child_handle->IsPipe(); }

void CompressedFile::Prime(std::string_view bytes) {
  D_ASSERT(bytes.size() <= reader->input_size);
  memcpy(reader->input.get(), bytes.data(), bytes.size());
  reader->encoded = {reader->input.get(), bytes.size()};
  compressed_bytes_read += bytes.size();
}

int64_t CompressedFile::ReadData(void* buffer, int64_t remaining) {
  std::span destination(static_cast<char*>(buffer),
                        NumericCast<idx_t>(remaining));
  const bool direct = destination.size() >= DIRECT_READ_BYTES;
  while (reader && !destination.empty()) {
    auto& state = *reader;
    // first check if there are decoded bytes available in the internal buffer
    if (!state.decoded.empty()) {
      // there are! copy them into the output buffer
      const auto available = std::min(destination.size(), state.decoded.size());
      memcpy(destination.data(), state.decoded.data(), available);
      state.decoded.remove_prefix(available);
      destination = destination.subspan(available);
      continue;
    }
    // ran out of buffer: read more data from the child stream if none available
    if (!state.decoder.HasInput(state.encoded)) {
      // empty input buffer: refill from the start
      auto size =
        child_handle->Read(context, state.input.get(), state.input_size);
      if (size <= 0) {
        state.decoder.Finish();
        reader.reset();
        break;
      }
      state.encoded = {state.input.get(), NumericCast<idx_t>(size)};
      compressed_bytes_read += state.encoded.size();
    }

    auto target = direct
                    ? destination.first(std::min<idx_t>(
                        destination.size(), NumericLimits<uint32_t>::Maximum()))
                    : std::span(state.output.get(), state.output_size);
    const auto produced = state.decoder.Decode(state.encoded, target);
    if (direct) {
      destination = destination.subspan(produced);
    } else {
      state.decoded = {target.data(), produced};
    }
    // the input that remains in the buffer has not been consumed by the
    // decompressor yet
    compressed_bytes_consumed.store(
      compressed_bytes_read - state.encoded.size(), std::memory_order_relaxed);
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
