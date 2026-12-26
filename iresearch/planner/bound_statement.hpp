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

#include <cstdint>
#include <memory>
#include <vector>

#include "catalog/oid.hpp"
#include "iresearch/common/enums/set_operation_type.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/types.hpp"

namespace duckdb {

class Binder;
class LogicalOperator;
class ParsedExpression;
struct BoundStatement;

struct ExtraBoundInfo {
  SetOperationType setop_type = SetOperationType::NONE;
  std::vector<std::shared_ptr<Binder>> child_binders;
  std::vector<BoundStatement> bound_children;
  std::vector<std::unique_ptr<ParsedExpression>> original_expressions;
};

struct ColumnSource {
  Identifier name;
  Identifier key;
  sdb::catalog::Oid column = 0;
  uint32_t node = 0;
  uint32_t position = 0;
};

struct BoundStatement {
  std::unique_ptr<LogicalOperator> plan;
  std::vector<LogicalType> types;
  std::vector<Identifier> names;
  ExtraBoundInfo extra_info;
  std::vector<ColumnSource> sources;
};

}  // namespace duckdb
