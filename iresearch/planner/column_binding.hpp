////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <string>
#include <utility>

#include "iresearch/common/common.hpp"
#include "iresearch/common/projection_index.hpp"
#include "iresearch/common/table_index.hpp"

namespace duckdb {

class Serializer;
class Deserializer;

struct ColumnBinding {
  ColumnBinding();
  ColumnBinding(TableIndex table, ProjectionIndex column);

  TableIndex table_index;
  ProjectionIndex column_index;

 public:
  std::string ToString() const;

  bool operator==(const ColumnBinding& rhs) const = default;
  template<typename H>
  friend H AbslHashValue(H state, const ColumnBinding& binding) {
    return H::combine(std::move(state), binding.table_index,
                      binding.column_index);
  }
  static ProjectionIndex PushExpression(
    std::vector<std::unique_ptr<Expression>>& expressions,
    std::unique_ptr<Expression> new_expr);

  void Serialize(Serializer& serializer) const;
  static ColumnBinding Deserialize(Deserializer& deserializer);
};

}  // namespace duckdb
