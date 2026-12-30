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

#include <absl/base/attributes.h>

#include <optional>
#include <string>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/value.hpp"
#include "server/remote/iceberg/statistics/metrics_mode.hpp"
#include "server/remote/iceberg/statistics/statistics.hpp"

namespace duckdb {

enum class SerializeBound : uint8_t {
  LOWER_BOUND = 0,
  UPPER_BOUND = 1,
};

struct DeserializeResult {
 public:
  DeserializeResult(Value&& val) : value(std::move(val)) {}
  DeserializeResult(const std::string& error) : error(error) {}

 public:
  bool HasError() const { return !error.empty(); }
  const std::string GetError() const {
    D_ASSERT(HasError());
    return error;
  }
  const Value& GetValue() const {
    D_ASSERT(!HasError());
    return value;
  }

 public:
  Value value;
  std::string error;
};

struct SerializeResult {
 public:
  SerializeResult(const LogicalType& column_type, Value serialized_value)
    : original_type(column_type), value(std::move(serialized_value)) {}

  SerializeResult() : original_type(LogicalType::INVALID), value(Value()) {}

  explicit SerializeResult(const std::string& error) : error(error) {}

 public:
  bool HasError() const { return !error.empty(); }
  std::string GetError() const {
    D_ASSERT(HasError());
    return error;
  }
  const Value& GetValue() const {
    D_ASSERT(!HasError());
    D_ASSERT(value.type() == LogicalType::BLOB);
    return value;
  }
  // some returned stats are known to be incorrect. For that we do not serialize
  // them
  bool HasValue() const { return !value.IsNull(); }

 public:
  std::string error;
  LogicalType original_type;
  Value value;
};

struct IcebergValue {
 public:
  static constexpr idx_t MAX_STRING_UPPERBOUND_LENGTH =
    DEFAULT_METRICS_TRUNCATE_LENGTH;
  IcebergValue() = delete;

 public:
  static bool IsNaN(const Value& value) {
    switch (value.type().id()) {
      case LogicalTypeId::FLOAT:
        return Value::IsNan(value.GetValueUnsafe<float>());
      case LogicalTypeId::DOUBLE:
        return Value::IsNan(value.GetValueUnsafe<double>());
      default:
        return false;
    }
  }

  //! Convert a decoded manifest partition value to its source column type.
  static Value TransformPartitionValue(const Value& value,
                                       const LogicalType& type);
  //! Pass 'bound' when deserializing a lower/upper bound: invalid UTF-8 string
  //! bounds are then repaired where possible.
  static DeserializeResult DeserializeValue(
    const string_t& blob, const LogicalType& target,
    std::optional<SerializeBound> bound = std::nullopt);
  static SerializeResult SerializeValue(IcebergColumnStats& stats,
                                        const LogicalType& column_type,
                                        SerializeBound bound_type);
  static SerializeResult SerializeValue(
    const Value& input_value, const LogicalType& column_type,
    SerializeBound bound_type,
    const IcebergMetricsConfig& metrics_config = IcebergMetricsConfig());
  static std::string_view TruncateString(
    std::string_view input ABSL_ATTRIBUTE_LIFETIME_BOUND,
    idx_t max_length = MAX_STRING_UPPERBOUND_LENGTH);
  // Computes a truncated, incremented upper bound for a string. Returns false
  // (and leaves `result` untouched) when no valid bound can be produced, so the
  // caller can omit the optional upper bound instead of failing.
  static bool TruncateAndIncrementString(
    std::string_view input, std::string& result,
    idx_t max_length = MAX_STRING_UPPERBOUND_LENGTH);
};

}  // namespace duckdb
