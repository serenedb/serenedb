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

#include "iresearch/io/files/zstd_file_system.hpp"

#include <absl/base/internal/endian.h>

#include <exception>
#include <memory>
#include <string>
#include <utility>

#include "iresearch/io/files/compression_type.hpp"
#include "iresearch/utils/compression/block_codecs.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "zstd.h"

namespace duckdb {
namespace {

class ZstdPiecedFile : public PiecedFile {
 public:
  explicit ZstdPiecedFile(int level) : level(level) {}

  std::unique_ptr<PieceCompressor> CreateCompressor() const override {
    return CreateCodecPieceCompressor(BlockCodec::ZSTD, level, true, false);
  }

 private:
  const int level;
};

class ZstdPieceDecompressor : public PieceDecompressor {
 public:
  ZstdPieceDecompressor()
    : scratch(std::make_unique_for_overwrite<data_t[]>(ZstdStreamOutSize())) {}

  void DecompressAll(const_data_ptr_t piece, const PieceSpan& span,
                     data_ptr_t out) override {
    std::string error;
    if (!decompressor.TryDecompress(BlockCodec::ZSTD, piece, span.size, out,
                                    span.output_size, error)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT), ERR_MSG(error));
    }
  }
  void Begin(const_data_ptr_t piece, const PieceSpan& span) override {
    if (!decoder) {
      decoder = std::make_unique<BlockStreamDecoder>(BlockCodec::ZSTD);
    } else {
      decoder->Reset();
    }
    input = piece;
    input_size = span.size;
  }
  void Continue(data_ptr_t out, idx_t count) override {
    while (count > 0) {
      const auto step =
        out ? count : std::min<idx_t>(count, ZstdStreamOutSize());
      data_ptr_t target = out ? out : scratch.get();
      idx_t room = step;
      while (room > 0) {
        const auto before = room;
        const auto consumed = input_size;
        std::string error;
        if (!decoder->Decode(input, input_size, target, room, error)) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                          ERR_MSG(error));
        }
        if (room == before && input_size == consumed) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                          ERR_MSG("A ZSTD frame ends before its content size"));
        }
      }
      count -= step;
      if (out) {
        out += step;
      }
    }
  }

 private:
  std::unique_ptr<BlockStreamDecoder> decoder;
  std::unique_ptr<data_t[]> scratch;
  const_data_ptr_t input = nullptr;
  idx_t input_size = 0;
  BlockDecompressor decompressor;
};

constexpr uint32_t ZSTD_SKIPPABLE_MAGIC = 0x184D2A50;
constexpr uint32_t ZSTD_SKIPPABLE_MASK = 0xFFFFFFF0;
constexpr idx_t ZSTD_SKIPPABLE_HEADER = 8;
constexpr idx_t ZSTD_PIECE_LIMIT = idx_t(1) << 26;

struct ZStdFileSystemHolder {
  ZStdFileSystem zstd_fs;
};

class ZStdFile : private ZStdFileSystemHolder, public CompressedFile {
 public:
  ZStdFile(QueryContext context, std::unique_ptr<FileHandle> child_handle_p,
           const std::string& path, bool write)
    : CompressedFile(zstd_fs, std::move(child_handle_p), path) {
    Initialize(context, write);
  }

  FileCompressionType GetFileCompressionType() override {
    return FileCompressionType::ZSTD;
  }
};

}  // namespace

std::unique_ptr<FileHandle> ZStdFileSystem::OpenCompressedFile(
  QueryContext context, std::unique_ptr<FileHandle> handle, bool write) {
  try {
    auto path = handle->path;
    return std::make_unique<ZStdFile>(context, std::move(handle), path, write);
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

std::unique_ptr<StreamWrapper> ZStdFileSystem::CreateStream() {
  return CreateCodecStream(BlockCodec::ZSTD, "ZSTD", false);
}

std::unique_ptr<PiecedFile> ZStdFileSystem::CreatePieces(
  std::optional<int64_t> level) {
  return std::make_unique<ZstdPiecedFile>(
    BlockCompressor::CheckLevel(BlockCodec::ZSTD, level));
}

bool ZStdFileSystem::FindPieces(const_data_ptr_t data, idx_t size,
                                std::vector<PieceSpan>& pieces) {
  pieces.clear();
  idx_t offset = 0;
  idx_t output = 0;
  while (offset < size) {
    const auto remaining = size - offset;
    if (remaining >= ZSTD_SKIPPABLE_HEADER &&
        (absl::little_endian::Load32(data + offset) & ZSTD_SKIPPABLE_MASK) ==
          ZSTD_SKIPPABLE_MAGIC) {
      const auto skipped =
        ZSTD_SKIPPABLE_HEADER + absl::little_endian::Load32(data + offset + 4);
      if (skipped > remaining) {
        return false;
      }
      offset += skipped;
      continue;
    }
    ZstdFrame frame;
    if (!TryGetZstdFrame(data + offset, remaining, frame) ||
        frame.content > ZSTD_PIECE_LIMIT) {
      return false;
    }
    pieces.push_back(
      PieceSpan{offset, frame.compressed, output, frame.content});
    output += frame.content;
    offset += frame.compressed;
  }
  return true;
}

std::unique_ptr<PieceDecompressor> ZStdFileSystem::CreateDecompressor() {
  return std::make_unique<ZstdPieceDecompressor>();
}

idx_t ZStdFileSystem::InBufferSize() { return ZstdStreamInSize(); }

idx_t ZStdFileSystem::OutBufferSize() { return ZstdStreamOutSize(); }

int64_t ZStdFileSystem::DefaultCompressionLevel() {
  return ZSTD_defaultCLevel();
}

int64_t ZStdFileSystem::MaximumCompressionLevel() { return ZSTD_maxCLevel(); }

}  // namespace duckdb
