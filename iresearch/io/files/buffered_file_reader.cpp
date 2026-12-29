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

#include "iresearch/io/files/buffered_file_reader.hpp"

#include <algorithm>
#include <cstring>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

BufferedFileReader::BufferedFileReader(FileSystem& fs,
                                       std::unique_ptr<FileHandle> handle_p)
  : fs(fs),
    data(std::make_unique_for_overwrite<data_t[]>(BUFFER_SIZE)),
    handle(std::move(handle_p)),
    total_read(0) {
  SetReadWindow(data.get(), 0);
  file_size = NumericCast<idx_t>(fs.GetFileSize(*handle));
}

void BufferedFileReader::Underflow(QueryContext context,
                                   data_ptr_t target_buffer,
                                   uint64_t read_size) {
  // first copy anything we can from the buffer
  data_ptr_t end_ptr = target_buffer + read_size;
  while (true) {
    idx_t to_read = std::min<idx_t>(
      UnsafeNumericCast<idx_t>(end_ptr - target_buffer), ReadWindowRoom());
    if (to_read > 0) {
      memcpy(target_buffer, read_pos, to_read);
      read_pos += to_read;
      target_buffer += to_read;
    }
    if (target_buffer < end_ptr) {
      D_ASSERT(read_pos == read_end);
      // did not finish reading yet but exhausted buffer
      // read data into buffer
      total_read += UnsafeNumericCast<idx_t>(read_end - data.get());
      SetReadWindow(data.get(), 0);
      const auto read_data =
        UnsafeNumericCast<idx_t>(fs.Read(*handle, data.get(), BUFFER_SIZE));
      if (read_data == 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("not enough data in file to deserialize result"));
      }
      SetReadWindow(data.get(), read_data);
    } else {
      return;
    }
  }
}

void BufferedFileReader::Seek(uint64_t location) {
  D_ASSERT(location <= file_size);
  handle->Seek(location);
  total_read = location;
  SetReadWindow(data.get(), 0);
}

uint64_t BufferedFileReader::CurrentOffset() {
  return total_read + UnsafeNumericCast<idx_t>(read_pos - data.get());
}

}  // namespace duckdb
