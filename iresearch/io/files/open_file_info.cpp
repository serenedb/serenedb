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

#include "iresearch/io/files/open_file_info.hpp"

#include <utility>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

void OpenFileInfo::SetReadCompression(const FileCompressionType& compression) {
  if (compression == ReadCompression()) {
    return;
  }
  if (!extended_info) {
    extended_info = std::make_shared<ExtendedOpenFileInfo>();
  } else if (extended_info.use_count() > 1) {
    extended_info = std::make_shared<ExtendedOpenFileInfo>(*extended_info);
  }
  extended_info->read_compression = compression;
}

void ExtendedOpenFileInfo::SetOption(const std::string& name,
                                     const Value& value) {
  if (name == "file_size") {
    file_size = OpenOptionAs<idx_t>(name, value);
  } else if (name == "last_modified") {
    last_modified = OpenOptionAs<timestamp_t>(name, value);
  } else if (name == "etag") {
    etag = OpenOptionAs<std::string>(name, value);
  } else if (name == "type") {
    directory = OpenOptionAs<std::string>(name, value) == "directory";
  } else {
    options[name] = value;
  }
}

OpenFileInfo ImmutableFile(std::string path, optional_idx size) {
  OpenFileInfo file{std::move(path)};
  file.extended_info = std::make_shared<ExtendedOpenFileInfo>();
  auto& info = *file.extended_info;
  info.options.emplace("validate_external_file_cache", Value::BOOLEAN(false));
  info.file_size = size;
  info.last_modified = timestamp_t(0);
  info.etag.emplace();
  return file;
}

}  // namespace duckdb
