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

#include "iresearch/utils/error/exception.hpp"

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

static bool OptionAsBoolean(const std::string& name, const Value& value) {
  std::string error_message;
  auto bool_value =
    value.DefaultTryCastAs(LogicalType::BOOLEAN, &error_message);
  if (!bool_value || bool_value->IsNull()) {
    throw InvalidInputException(
      "Invalid value for file option \"%s\" - expected a BOOLEAN, but \"%s\" "
      "was provided",
      name, value.ToString());
  }
  return BooleanValue::Get(*bool_value);
}

static std::string OptionAsVarchar(const std::string& name,
                                   const Value& value) {
  if (value.IsNull()) {
    throw InvalidInputException(
      "Invalid value for file option \"%s\" - expected a VARCHAR, but \"%s\" "
      "was provided",
      name, value.ToString());
  }
  // VARCHAR and BLOB are read back as-is - casting a BLOB to VARCHAR would
  // escape the bytes it holds
  if (value.type().InternalType() == PhysicalType::VARCHAR) {
    return StringValue::Get(value);
  }
  return value.ToString();
}

static idx_t OptionAsUBigint(const std::string& name, const Value& value) {
  if (!value.IsNull()) {
    switch (value.type().id()) {
      case LogicalTypeId::UBIGINT:
        return UBigIntValue::Get(value);
      case LogicalTypeId::BIGINT:
        if (BigIntValue::Get(value) >= 0) {
          return UnsafeNumericCast<idx_t>(BigIntValue::Get(value));
        }
        break;
      default:
        break;
    }
  }
  std::string error_message;
  auto ubigint_value =
    value.DefaultTryCastAs(LogicalType::UBIGINT, &error_message);
  if (!ubigint_value || ubigint_value->IsNull()) {
    throw InvalidInputException(
      "Invalid value for file option \"%s\" - expected a UBIGINT, but \"%s\" "
      "was provided",
      name, value.ToString());
  }
  return UBigIntValue::Get(*ubigint_value);
}

static timestamp_t OptionAsTimestamp(const std::string& name,
                                     const Value& value) {
  if (!value.IsNull() && value.type().id() == LogicalTypeId::TIMESTAMP) {
    return TimestampValue::Get(value);
  }
  std::string error_message;
  auto timestamp_value =
    value.DefaultTryCastAs(LogicalType::TIMESTAMP, &error_message);
  if (!timestamp_value || timestamp_value->IsNull()) {
    throw InvalidInputException(
      "Invalid value for file option \"%s\" - expected a TIMESTAMP, but \"%s\" "
      "was provided",
      name, value.ToString());
  }
  return TimestampValue::Get(*timestamp_value);
}

template<>
bool ExtendedOpenFileInfo::TryGetOption(const std::string& name,
                                        bool& result) const {
  auto entry = options.find(name);
  if (entry == options.end()) {
    return false;
  }
  result = OptionAsBoolean(name, entry->second);
  return true;
}

template<>
bool ExtendedOpenFileInfo::TryGetOption(const std::string& name,
                                        std::string& result) const {
  auto entry = options.find(name);
  if (entry == options.end()) {
    return false;
  }
  result = OptionAsVarchar(name, entry->second);
  return true;
}

template<>
bool ExtendedOpenFileInfo::TryGetOption(const std::string& name,
                                        idx_t& result) const {
  auto entry = options.find(name);
  if (entry == options.end()) {
    return false;
  }
  result = OptionAsUBigint(name, entry->second);
  return true;
}

template<>
bool ExtendedOpenFileInfo::TryGetOption(const std::string& name,
                                        timestamp_t& result) const {
  auto entry = options.find(name);
  if (entry == options.end()) {
    return false;
  }
  result = OptionAsTimestamp(name, entry->second);
  return true;
}

void ExtendedOpenFileInfo::SetOption(const std::string& name,
                                     const Value& value) {
  if (name == "file_size") {
    file_size = OptionAsUBigint(name, value);
  } else if (name == "last_modified") {
    last_modified = OptionAsTimestamp(name, value);
  } else if (name == "etag") {
    etag = OptionAsVarchar(name, value);
  } else if (name == "type") {
    directory = OptionAsVarchar(name, value) == "directory";
  } else {
    options[name] = value;
  }
}

}  // namespace duckdb
