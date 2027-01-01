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

#include <utility>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"

namespace duckdb {

struct BoundParameterData {
 public:
  BoundParameterData() {}
  explicit BoundParameterData(Value val)
    : value(std::move(val)), return_type(GetDefaultType(value.type())) {}
  BoundParameterData(Value val, LogicalType type_p)
    : value(std::move(val)), return_type(std::move(type_p)) {}

 private:
  Value value;

 public:
  LogicalType return_type;

 public:
  void SetValue(Value val) { value = std::move(val); }

  const Value& GetValue() const { return value; }
  Value TakeValue() { return std::move(value); }

  void Serialize(Serializer& serializer) const;

 private:
  LogicalType GetDefaultType(const LogicalType& type) {
    if (value.type().id() == LogicalTypeId::VARCHAR &&
        StringType::GetCollation(type).empty()) {
      return LogicalTypeId::STRING_LITERAL;
    }
    return value.type();
  }
};

}  // namespace duckdb
