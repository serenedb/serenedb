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

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "iresearch/io/files/compression_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/optional_idx.hpp"

namespace duckdb {

template<typename T>
T OpenOptionAs(const std::string& name, const Value& value) {
  constexpr bool kText = std::is_same_v<T, std::string>;
  const auto type = [] {
    if constexpr (kText) {
      return LogicalType{LogicalTypeId::VARCHAR};
    } else {
      return Value::CreateValue(T{}).type();
    }
  }();
  if constexpr (std::is_same_v<T, idx_t>) {
    if (value.type().id() == LogicalTypeId::BIGINT && !value.IsNull() &&
        BigIntValue::Get(value) >= 0) {
      return UnsafeNumericCast<idx_t>(BigIntValue::Get(value));
    }
  }
  std::string error_message;
  // VARCHAR and BLOB are read back as-is - casting a BLOB to VARCHAR would
  // escape the bytes it holds
  const auto cast =
    kText && value.type().InternalType() == PhysicalType::VARCHAR
      ? std::optional{value}
      : value.DefaultTryCastAs(type, &error_message);
  if (!cast || cast->IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Invalid value for file option \"", name,
                            "\" - expected a ", type.ToString(), ", but \"",
                            value.ToString(), "\" was provided"));
  }
  if constexpr (kText) {
    return StringValue::Get(*cast);
  } else {
    return cast->template GetValueUnsafe<T>();
  }
}

struct ExtendedOpenFileInfo {
  irs::containers::FlatHashMap<std::string, Value> options;
  optional_idx file_size;
  std::optional<timestamp_t> last_modified;
  std::optional<std::string> etag;
  std::optional<bool> directory;
  std::optional<FileCompressionType> read_compression;
  std::string indexed_by;
  std::optional<uint32_t> indexed_tail;

 public:
  //! Read an option as a T - returns false when the option is not set, throws
  //! when it is set to a value that cannot be read as a T
  template<typename T>
  bool TryGetOption(const std::string& name, T& result) const {
    const auto entry = options.find(name);
    if (entry == options.end()) {
      return false;
    }
    result = OpenOptionAs<T>(name, entry->second);
    return true;
  }
  void SetOption(const std::string& name, const Value& value);
};

struct OpenFileInfo {
  OpenFileInfo() = default;
  OpenFileInfo(
    std::string path_p)  // NOLINT: allow implicit conversion from string
    : path(std::move(path_p)) {}

  std::string path;
  std::shared_ptr<ExtendedOpenFileInfo> extended_info;
  optional_idx file_index;

 public:
  void SetReadCompression(const FileCompressionType& compression);
  const FileCompressionType& ReadCompression() const {
    return extended_info && extended_info->read_compression
             ? *extended_info->read_compression
             : FileCompressionType::AUTO_DETECT;
  }

  const ExtendedOpenFileInfo* Indexed() const {
    return extended_info && !extended_info->indexed_by.empty()
             ? extended_info.get()
             : nullptr;
  }
  bool operator<(const OpenFileInfo& rhs) const { return path < rhs.path; }
};

OpenFileInfo ImmutableFile(std::string path, optional_idx size = {});

}  // namespace duckdb
