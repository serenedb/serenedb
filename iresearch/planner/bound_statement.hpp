////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <cstdint>
#include <memory>
#include <vector>

#include "catalog/oid.h"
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
