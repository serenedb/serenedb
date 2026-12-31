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

#include <compare>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/projection_index.hpp"
#include "iresearch/types/table_index.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "server/parser/tree_delete.hpp"

namespace duckdb {

class Serializer;
class Deserializer;

struct ColumnBinding {
  ColumnBinding() = default;
  ColumnBinding(TableIndex table, ProjectionIndex column)
    : table_index(table), column_index(column) {}

  TableIndex table_index;
  ProjectionIndex column_index;

 public:
  std::string ToString() const;

  auto operator<=>(const ColumnBinding& rhs) const = default;
  template<typename H>
  friend H AbslHashValue(H state, const ColumnBinding& binding) {
    return H::combine(std::move(state), binding.table_index,
                      binding.column_index);
  }
  //! The position of a binding among others, invalid if it isn't one of them
  static optional_idx IndexOf(std::span<const ColumnBinding> bindings,
                              const ColumnBinding& binding);
  static ProjectionIndex PushExpression(
    std::vector<std::unique_ptr<Expression>>& expressions,
    std::unique_ptr<Expression> new_expr);

  void Serialize(Serializer& serializer) const;
  static ColumnBinding Deserialize(Deserializer& deserializer);
};

}  // namespace duckdb
