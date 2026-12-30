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

#include "iresearch/io/files/buffered_file_writer.hpp"
#include "iresearch/utils/serializer/read_stream.hpp"

namespace duckdb {

class BufferedFileReader : public ReadStream {
 public:
  //! The bytes of the file read at once
  static constexpr idx_t BUFFER_SIZE = 64ULL * 1024;

  BufferedFileReader(FileSystem& fs, std::unique_ptr<FileHandle> handle);
  //! The stream's window points into its buffer
  BufferedFileReader(const BufferedFileReader&) = delete;
  BufferedFileReader& operator=(const BufferedFileReader&) = delete;

  FileSystem& fs;
  std::unique_ptr<data_t[]> data;
  std::unique_ptr<FileHandle> handle;

 public:
  idx_t FileSize() { return file_size; }

  void Seek(uint64_t location);
  uint64_t CurrentOffset() {
    return total_read + UnsafeNumericCast<idx_t>(read_pos - data.get());
  }

 protected:
  void Underflow(QueryContext context, data_ptr_t buffer,
                 uint64_t read_size) override;

 private:
  idx_t file_size;
  //! The bytes of the file before the ones in the buffer
  idx_t total_read{0};
};

}  // namespace duckdb
