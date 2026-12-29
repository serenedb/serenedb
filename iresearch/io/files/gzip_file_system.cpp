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

#include "iresearch/io/files/gzip_file_system.hpp"

#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>
#include <zlib.h>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/compression/block_codecs.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {
namespace {

class GZipPiecedFile : public PiecedFile {
 public:
  explicit GZipPiecedFile(int level) : level(level) {}

  std::unique_ptr<PieceCompressor> CreateCompressor() const override {
    return CreateCodecPieceCompressor(BlockCodec::DEFLATE, level, false, true);
  }
  std::string Head() const override {
    const unsigned char header[GZIP_HEADER_MINSIZE] = {
      0x1F, 0x8B, GZIP_COMPRESSION_DEFLATE, 0, 0, 0, 0, 0, 0, 0xFF};
    return std::string(const_char_ptr_cast(header), GZIP_HEADER_MINSIZE);
  }
  void Append(const CompressedPiece& piece) override {
    crc = crc32_combine(crc, piece.input_crc,
                        UnsafeNumericCast<z_off64_t>(piece.input_size));
    size += piece.input_size;
    ended = piece.last;
  }
  std::string Tail() const override {
    unsigned char footer[GZIP_FOOTER_SIZE];
    absl::little_endian::Store32(footer, static_cast<uint32_t>(crc));
    absl::little_endian::Store32(footer + sizeof(uint32_t),
                                 static_cast<uint32_t>(size));
    return absl::StrCat(
      ended ? std::string_view()
            : std::string_view(const_char_ptr_cast(FINAL_BLOCK),
                               sizeof(FINAL_BLOCK)),
      std::string_view(const_char_ptr_cast(footer), GZIP_FOOTER_SIZE));
  }

 private:
  static constexpr unsigned char FINAL_BLOCK[] = {0x03, 0x00};

  const int level;
  bool ended = false;
  uLong crc = 0;
  idx_t size = 0;
};

struct GZipFileSystemHolder {
  GZipFileSystem gzip_fs;
};

class GZipFile : private GZipFileSystemHolder, public CompressedFile {
 public:
  GZipFile(QueryContext context, std::unique_ptr<FileHandle> child_handle_p,
           const std::string& path, bool write)
    : CompressedFile(gzip_fs, std::move(child_handle_p), path) {
    Initialize(context, write);
  }
  FileCompressionType GetFileCompressionType() override {
    return FileCompressionType::GZIP;
  }
};

}  // namespace

std::string GZipFileSystem::UncompressGZIPString(const std::string& in) {
  return UncompressGZIPString(in.data(), in.size());
}

std::string GZipFileSystem::UncompressGZIPString(const char* data, idx_t size) {
  BlockDecompressor decompressor;
  AllocatedData decompressed;
  idx_t decompressed_size;
  std::string error;
  if (!decompressor.TryDecompress(BlockCodec::GZIP, const_data_ptr_cast(data),
                                  size, Allocator::DefaultAllocator(), 0,
                                  decompressed, decompressed_size, error)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Failed to uncompress a GZIP stream: ", error));
  }
  return std::string(const_char_ptr_cast(decompressed.get()),
                     decompressed_size);
}

std::unique_ptr<FileHandle> GZipFileSystem::OpenCompressedFile(
  QueryContext context, std::unique_ptr<FileHandle> handle, bool write) {
  try {
    auto path = handle->path;
    return std::make_unique<GZipFile>(context, std::move(handle), path, write);
  } catch (...) {
    auto error = std::current_exception();
    if (handle) {
      try {
        handle->AbortWrite();
      } catch (...) {  // NOLINT
      }
    }
    std::rethrow_exception(error);
  }
}

std::unique_ptr<StreamWrapper> GZipFileSystem::CreateStream() {
  return CreateCodecStream(BlockCodec::GZIP, "GZIP", true);
}

std::unique_ptr<PiecedFile> GZipFileSystem::CreatePieces(
  std::optional<int64_t> level) {
  return std::make_unique<GZipPiecedFile>(
    BlockCompressor::CheckLevel(BlockCodec::GZIP, level));
}

idx_t GZipFileSystem::InBufferSize() { return BUFFER_SIZE; }

idx_t GZipFileSystem::OutBufferSize() { return BUFFER_SIZE; }

}  // namespace duckdb
