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

#include <stdint.h>

#include <memory>
#include <string>

#include "iresearch/io/files/compressed_file_system.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

class ZStdFileSystem : public CompressedFileSystem {
 public:
  std::unique_ptr<FileHandle> OpenCompressedFile(
    QueryContext context, std::unique_ptr<FileHandle> handle,
    bool write) override;

  std::string GetName() const override { return "ZStdFileSystem"; }

  FileCompressionType GetCompressionType() override {
    return FileCompressionType::ZSTD;
  }

  bool CanHandleFile(const std::string& fpath) override {
    return IsFileCompressed(fpath, FileCompressionType::ZSTD);
  }

  std::unique_ptr<StreamWrapper> CreateStream() override;
  idx_t InBufferSize() override;
  idx_t OutBufferSize() override;
  std::unique_ptr<PiecedFile> CreatePieces(
    std::optional<int64_t> level) override;
  bool FindPieces(const_data_ptr_t data, idx_t size,
                  irs::TrackedVector<PieceSpan>& pieces) override;
  std::unique_ptr<PieceDecompressor> CreateDecompressor() override;

  static int64_t DefaultCompressionLevel();
  static int64_t MaximumCompressionLevel();
};

}  // namespace duckdb
