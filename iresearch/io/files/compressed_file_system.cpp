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

namespace {

class CodecStreamWrapper : public StreamWrapper {
 public:
  CodecStreamWrapper(BlockCodec codec_p, std::string name_p,
                     bool require_stream_p)
    : codec(codec_p),
      require_stream(require_stream_p),
      name(std::move(name_p)) {}

  void Initialize(QueryContext context, CompressedFile& file_p,
                  bool write) override {
    D_ASSERT(!write);
    file = &file_p;
    started = false;
    decoder = std::make_unique<BlockStreamDecoder>(codec);
    if (file->ignore_checksums) {
      decoder->IgnoreChecksums();
    }
  }
  bool Read(StreamData& sd) override {
    if (sd.in_buff_start == sd.in_buff_end) {
      return false;
    }
    started = true;
    const_data_ptr_t in = sd.in_buff_start;
    idx_t in_size = NumericCast<idx_t>(sd.in_buff_end - sd.in_buff_start);
    data_ptr_t out = sd.out_buff_end;
    idx_t out_size = NumericCast<idx_t>(sd.out_buff_limit - sd.out_buff_end);
    std::string error;
    if (!decoder->Decode(in, in_size, out, out_size, error)) {
      if (require_stream && error == "incorrect header check") {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
          ERR_MSG("Input is not a ", name, " stream: ", file->path));
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Failed to decode ", name, " stream ", file->path,
                              ": ", error));
    }
    sd.in_buff_start = const_cast<data_ptr_t>(in);
    sd.out_buff_end = out;
    return false;
  }
  void FinalizeRead(StreamData&) override {
    if (require_stream && !started) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Input is not a ", name, " stream: ", file->path));
    }
    if (decoder->InStream()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Unexpected end of ", name, " stream: ", file->path));
    }
  }
  void IgnoreChecksums() override {
    if (decoder) {
      decoder->IgnoreChecksums();
    }
  }
  void Close() override {
    decoder.reset();
    file = nullptr;
  }

 private:
  const BlockCodec codec;
  const bool require_stream;
  bool started = false;
  const std::string name;
  CompressedFile* file = nullptr;
  std::unique_ptr<BlockStreamDecoder> decoder;
};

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

std::unique_ptr<StreamWrapper> CreateCodecStream(BlockCodec codec,
                                                 std::string name,
                                                 bool require_stream) {
  return std::make_unique<CodecStreamWrapper>(codec, std::move(name),
                                              require_stream);
}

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

StreamWrapper::~StreamWrapper() = default;

void StreamWrapper::FinalizeRead(StreamData&) {}

void StreamWrapper::Write(CompressedFile& file, StreamData&, data_ptr_t,
                          int64_t) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Writing is not supported for compressed file \"",
                          file.path, "\""));
}

void StreamWrapper::AbortWrite() { Close(); }

bool CompressedFileSystem::CanHandleFile(const std::string& fpath) {
  return false;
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

CompressedFile::CompressedFile(CompressedFileSystem& fs,
                               std::unique_ptr<FileHandle> child_handle_p,
                               const std::string& path) try
  : FileHandle(fs, path, child_handle_p->GetFlags()),
    compressed_fs(fs),
    child_handle(std::move(child_handle_p)) {
  // The real on-disk I/O happens on the (compressed) child handle; attribute
  // the bytes there instead of double-counting the uncompressed bytes that pass
  // through this wrapper handle.
  track_io = false;

} catch (...) {
  auto error = std::current_exception();
  if (child_handle_p) {
    try {
      child_handle_p->AbortWrite();
    } catch (...) {  // NOLINT
    }
  }
  std::rethrow_exception(error);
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
  compressed_bytes_read = 0;
  compressed_bytes_consumed.store(0, std::memory_order_relaxed);
  if (write) {
    pieced = compressed_fs.CreatePieces(std::nullopt);
  }
  if (pieced) {
    compressor = pieced->CreateCompressor();
    auto head = pieced->Head();
    if (!head.empty()) {
      child_handle->Write(context, head.data(), head.size());
    }
    initialized = true;
    return;
  }
  stream_data.in_buf_size = compressed_fs.InBufferSize();
  stream_data.out_buf_size = compressed_fs.OutBufferSize();
  stream_data.in_buff =
    std::make_unique_for_overwrite<data_t[]>(stream_data.in_buf_size);
  stream_data.in_buff_start = stream_data.in_buff.get();
  stream_data.in_buff_end = stream_data.in_buff.get();
  stream_data.out_buff =
    std::make_unique_for_overwrite<data_t[]>(stream_data.out_buf_size);
  stream_data.out_buff_start = stream_data.out_buff.get();
  stream_data.out_buff_end = stream_data.out_buff.get();
  stream_data.out_buff_limit =
    stream_data.out_buff.get() + stream_data.out_buf_size;

  stream_wrapper = compressed_fs.CreateStream();
  stream_wrapper->Initialize(context, *this, write);
  initialized = true;
}

void CompressedFile::IgnoreChecksums() {
  ignore_checksums = true;
  if (stream_wrapper) {
    stream_wrapper->IgnoreChecksums();
  }
}

void StreamWrapper::IgnoreChecksums() {}

idx_t CompressedFile::GetProgress() {
  return compressed_bytes_consumed.load(std::memory_order_relaxed);
}

bool CompressedFile::IsPipe() { return child_handle->IsPipe(); }

int64_t CompressedFile::ReadData(void* buffer, int64_t remaining) {
  idx_t total_read = 0;
  const bool direct = UnsafeNumericCast<idx_t>(remaining) >= DIRECT_READ_BYTES;
  while (true) {
    // first check if there are input bytes available in the output buffers
    if (stream_data.out_buff_start != stream_data.out_buff_end) {
      // there is! copy it into the output buffer
      auto available =
        std::min<idx_t>(UnsafeNumericCast<idx_t>(remaining),
                        UnsafeNumericCast<idx_t>(stream_data.out_buff_end -
                                                 stream_data.out_buff_start));
      memcpy(static_cast<data_ptr_t>(buffer) + total_read,
             stream_data.out_buff_start, available);

      // increment the total read variables as required
      stream_data.out_buff_start += available;
      total_read += available;
      remaining = UnsafeNumericCast<int64_t>(
        UnsafeNumericCast<idx_t>(remaining) - available);
      if (remaining == 0) {
        // done! read enough
        return UnsafeNumericCast<int64_t>(total_read);
      }
    }
    if (!stream_wrapper) {
      return UnsafeNumericCast<int64_t>(total_read);
    }
    // ran out of buffer: read more data from the child stream
    stream_data.out_buff_start = stream_data.out_buff.get();
    stream_data.out_buff_end = stream_data.out_buff.get();
    stream_data.out_buff_limit =
      stream_data.out_buff.get() + stream_data.out_buf_size;
    D_ASSERT(stream_data.in_buff_start <= stream_data.in_buff_end);
    D_ASSERT(stream_data.in_buff_end <=
             stream_data.in_buff_start + stream_data.in_buf_size);

    // read more input if none available
    if (stream_data.in_buff_start == stream_data.in_buff_end) {
      // empty input buffer: refill from the start
      stream_data.in_buff_start = stream_data.in_buff.get();
      stream_data.in_buff_end = stream_data.in_buff_start;
      auto sz = child_handle->Read(context, stream_data.in_buff.get(),
                                   stream_data.in_buf_size);
      if (sz <= 0) {
        stream_wrapper->FinalizeRead(stream_data);
        stream_wrapper.reset();
        compressed_bytes_consumed.store(compressed_bytes_read,
                                        std::memory_order_relaxed);
        break;
      } else {
        stream_data.in_buff_end = stream_data.in_buff_start + sz;
        compressed_bytes_read += UnsafeNumericCast<idx_t>(sz);
      }
    }

    if (direct) {
      stream_data.out_buff_start = static_cast<data_ptr_t>(buffer) + total_read;
      stream_data.out_buff_end = stream_data.out_buff_start;
      stream_data.out_buff_limit =
        stream_data.out_buff_start +
        std::min<idx_t>(UnsafeNumericCast<idx_t>(remaining),
                        std::numeric_limits<uint32_t>::max());
    }
    auto finished = stream_wrapper->Read(stream_data);
    if (direct) {
      const auto produced = UnsafeNumericCast<idx_t>(
        stream_data.out_buff_end - stream_data.out_buff_start);
      total_read += produced;
      remaining = UnsafeNumericCast<int64_t>(
        UnsafeNumericCast<idx_t>(remaining) - produced);
      stream_data.out_buff_start = stream_data.out_buff.get();
      stream_data.out_buff_end = stream_data.out_buff.get();
      stream_data.out_buff_limit =
        stream_data.out_buff.get() + stream_data.out_buf_size;
    }
    // the input that remains in the buffer has not been consumed by the
    // decompressor yet
    auto unconsumed =
      static_cast<idx_t>(stream_data.in_buff_end - stream_data.in_buff_start);
    compressed_bytes_consumed.store(
      compressed_bytes_read - std::min(unconsumed, compressed_bytes_read),
      std::memory_order_relaxed);
    if (finished) {
      stream_wrapper.reset();
    }
    if (remaining == 0) {
      return UnsafeNumericCast<int64_t>(total_read);
    }
  }
  return UnsafeNumericCast<int64_t>(total_read);
}

int64_t CompressedFile::WriteData(data_ptr_t buffer, int64_t nr_bytes) {
  if (!pieced) {
    stream_wrapper->Write(*this, stream_data, buffer, nr_bytes);
    return nr_bytes;
  }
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
  if (stream_wrapper) {
    stream_wrapper->Close();
    stream_wrapper.reset();
  }
  ResetStreamData();
}

void CompressedFile::ResetStreamData() {
  stream_data.in_buff.reset();
  stream_data.out_buff.reset();
  stream_data.out_buff_start = nullptr;
  stream_data.out_buff_end = nullptr;
  stream_data.out_buff_limit = nullptr;
  stream_data.in_buff_start = nullptr;
  stream_data.in_buff_end = nullptr;
  stream_data.in_buf_size = 0;
  stream_data.out_buf_size = 0;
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
  std::exception_ptr error;
  auto wrapper = std::move(stream_wrapper);
  if (wrapper) {
    try {
      wrapper->AbortWrite();
    } catch (...) {
      error = std::current_exception();
    }
  }
  ResetStreamData();
  auto child = std::move(child_handle);
  if (child) {
    try {
      child->AbortWrite();
    } catch (...) {
      if (!error) {
        error = std::current_exception();
      }
    }
  }
  if (error) {
    std::rethrow_exception(error);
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

int64_t CompressedFileSystem::GetFileSize(FileHandle& handle) {
  auto& compressed_file = downCast<CompressedFile>(handle);
  return NumericCast<int64_t>(compressed_file.child_handle->GetFileSize());
}

bool CompressedFileSystem::OnDiskFile(FileHandle& handle) {
  auto& compressed_file = downCast<CompressedFile>(handle);
  return compressed_file.child_handle->OnDiskFile();
}

bool CompressedFileSystem::CanSeek() { return false; }

void CompressedFileSystem::AbortFileWrite(FileHandle& handle) {
  downCast<CompressedFile>(handle).AbortCompressedWrite();
}

}  // namespace duckdb
