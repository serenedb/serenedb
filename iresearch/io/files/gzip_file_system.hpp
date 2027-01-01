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

#include "iresearch/io/files/compressed_file_system.hpp"

namespace duckdb {

class GZipFileSystem : public CompressedFileSystem {
  static constexpr const idx_t BUFFER_SIZE = 1u << 18;

 public:
  std::unique_ptr<FileHandle> OpenCompressedFile(
    QueryContext context, std::unique_ptr<FileHandle> handle,
    bool write) override;

  std::string GetName() const override { return "GZipFileSystem"; }

  FileCompressionType GetCompressionType() override {
    return FileCompressionType::GZIP;
  }

  bool CanHandleFile(const std::string& fpath) override {
    return IsFileCompressed(fpath, FileCompressionType::GZIP);
  }

  //! Consumes a byte stream as a gzip string, returning the decompressed string
  static std::string UncompressGZIPString(const std::string& in) {
    return UncompressGZIPString(in.data(), in.size());
  }
  static std::string UncompressGZIPString(const char* length, idx_t size);

  std::unique_ptr<StreamWrapper> CreateStream() override;
  idx_t InBufferSize() override { return BUFFER_SIZE; }
  idx_t OutBufferSize() override { return BUFFER_SIZE; }
  std::unique_ptr<PiecedFile> CreatePieces(
    std::optional<int64_t> level) override;
};

static constexpr const uint8_t GZIP_COMPRESSION_DEFLATE = 0x08;

static constexpr const uint8_t GZIP_HEADER_MINSIZE = 10;
static constexpr const uint8_t GZIP_FOOTER_SIZE = 8;

}  // namespace duckdb
