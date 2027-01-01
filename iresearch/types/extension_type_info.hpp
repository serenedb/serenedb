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

#include <string>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

class Serializer;
class Deserializer;

struct LogicalTypeModifier {
 public:
  explicit LogicalTypeModifier(Value value_p) : value(std::move(value_p)) {}
  std::string ToString() const {
    return label.empty() ? value.ToString() : label;
  }

 public:
  Value value;
  std::string label;

  void Serialize(Serializer& serializer) const;
  static LogicalTypeModifier Deserialize(Deserializer& source);
};

struct ExtensionTypeInfo {
  std::vector<LogicalTypeModifier> modifiers;
  irs::containers::FlatHashMap<std::string, Value> properties;

 public:
  void Serialize(Serializer& serializer) const;
  static std::unique_ptr<ExtensionTypeInfo> Deserialize(Deserializer& source);
  static bool Equals(optional_ptr<ExtensionTypeInfo> rhs,
                     optional_ptr<ExtensionTypeInfo> lhs);
};

}  // namespace duckdb
