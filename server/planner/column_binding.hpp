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

#include <functional>
#include <string>
#include <vector>

#include "iresearch/types/projection_index.hpp"
#include "iresearch/types/table_index.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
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

  bool operator==(const ColumnBinding& rhs) const = default;
  static ProjectionIndex PushExpression(
    std::vector<std::unique_ptr<Expression>>& expressions,
    std::unique_ptr<Expression> new_expr);

  void Serialize(Serializer& serializer) const;
  static ColumnBinding Deserialize(Deserializer& deserializer);
};

}  // namespace duckdb
