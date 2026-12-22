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

#include "iresearch/vector/data_chunk.hpp"
#include "server/database/engine.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include <span>
#include <string_view>

#include "server/catalog/entry/search_table.hpp"
#include "server/catalog/column_id.hpp"
#include "server/planner/index/expression.hpp"

namespace sdb::connector {

struct ColumnDescriptor {
  ColumnId id;
  duckdb::LogicalType type;
};

struct ExpressionDescriptor {
  duckdb::LogicalType type;
  irs::field_id field_id = irs::field_limits::invalid();
};

// Index sink used by CREATE INDEX and store-index maintenance sessions:
// one virtual dispatch per column batch.
class DuckDBSinkIndexWriter {
 public:
  DuckDBSinkIndexWriter() = default;
  virtual ~DuckDBSinkIndexWriter() = default;

  virtual void Init(duckdb::idx_t batch_size, const duckdb::Vector* pk) = 0;

  virtual void Finish() = 0;
  virtual void Abort() = 0;

  virtual bool SwitchColumn(const ColumnDescriptor& col,
                            const duckdb::Vector& vec, duckdb::idx_t count) {
    THROW_SQL_ERROR(ERR_MSG("SwitchColumn call not implemented"));
  }

  virtual bool SwitchExpression(const ExpressionDescriptor& expr_desc,
                                const duckdb::Vector& /*vec*/,
                                duckdb::idx_t /*count*/) {
    return false;
  }
};

}  // namespace sdb::connector
