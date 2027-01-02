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

#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/catalog/column_id.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/storage/index_form.hpp"

namespace sdb::connector {

std::string WithCurrentLabels(std::string_view bytes,
                              duckdb::ClientContext& context);

std::unique_ptr<duckdb::Expression> DeserializeBoundExpression(
  std::string_view bytes, duckdb::ClientContext& context);

std::unique_ptr<duckdb::Expression> ResolveOverChunk(
  const duckdb::Expression& normalized, const duckdb::DataChunk& chunk,
  std::span<const ColumnId> slot_to_col_id);

class IndexedExpression final {
 public:
  IndexedExpression(duckdb::ClientContext& context, std::string_view normalized,
                    irs::field_id field);

  irs::field_id Field() const noexcept { return _field; }
  const duckdb::Expression& Normalized() const noexcept { return *_normalized; }

  duckdb::Vector& Evaluate(duckdb::DataChunk& chunk,
                           std::span<const ColumnId> slot_to_col_id);

  void ForgetSlots() noexcept { _prepared.reset(); }

 private:
  struct Prepared {
    Prepared(duckdb::ClientContext& context,
             std::unique_ptr<duckdb::Expression> over_chunk);

    std::unique_ptr<duckdb::Expression> expression;
    duckdb::ExpressionExecutor executor;
    duckdb::DataChunk result;
  };

  duckdb::ClientContext* _context;
  std::unique_ptr<duckdb::Expression> _normalized;
  std::unique_ptr<Prepared> _prepared;
  irs::field_id _field;
};

// Rewrites binder-state noise so bytes match across binding contexts:
// alias/query_location cleared, is_operator=false, column refs keyed by the
// storage number of the column instead of binder-allocated indices.
std::string NormalizedExpression(
  const duckdb::Expression& expr, std::span<const ColumnId> col_index_to_id,
  duckdb::ClientContext& context,
  const search::IndexConfig* stored_expressions = nullptr);

search::BoundKey BindKey(const duckdb::Expression& expr,
                         std::span<const ColumnId> col_index_to_id,
                         duckdb::ClientContext& context);

std::vector<std::unique_ptr<duckdb::Expression>> Conjuncts(
  std::unique_ptr<duckdb::Expression> condition,
  duckdb::ClientContext& context);

std::unique_ptr<duckdb::Expression> OverColumns(
  std::unique_ptr<duckdb::Expression> over_row);

bool IsParallelUnsafe(duckdb::ClientContext& context,
                      const search::IndexConfig& config);

bool ComputedFromRowAlone(const duckdb::Expression& expr);

}  // namespace sdb::connector
