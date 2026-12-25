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

#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/parsed_expression.hpp>
#include <iresearch/planner/expression.hpp>
#include <iresearch/types.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <span>
#include <string>
#include <string_view>

#include "catalog/entry/inverted_index.h"
#include "connector/column_id.h"

namespace sdb::connector {

struct IndexedExpression {
  std::shared_ptr<const duckdb::Expression> normalized_expr;
  irs::field_id field_id = irs::field_limits::invalid();
  catalog::BoundKey* bound = nullptr;
};

std::unique_ptr<duckdb::Expression> DeserializeBoundExpression(
  std::string_view bytes, duckdb::ClientContext& context);

// The expression of a key of the index.
std::shared_ptr<const duckdb::Expression> KeyExpression(
  const catalog::InvertedIndexConfig& config, size_t key,
  duckdb::ClientContext& context);

std::unique_ptr<duckdb::Expression> ResolveOverChunk(
  const duckdb::Expression& bound_expr, const duckdb::DataChunk& chunk,
  duckdb::idx_t table_id, std::span<const ColumnId> slot_to_col_id);

// `key` over the columns of `chunk`. Nothing if they lack one of its columns:
// rows logged before a column was added come without it.
std::shared_ptr<const duckdb::Expression> ResolveKey(
  const IndexedExpression& key, const duckdb::DataChunk& chunk,
  duckdb::idx_t table_id, std::span<const ColumnId> column_ids);

class EvaluatedExpression {
 public:
  EvaluatedExpression(std::shared_ptr<const duckdb::Expression> resolved,
                      duckdb::DataChunk& chunk, duckdb::ClientContext& context);

  duckdb::Vector& Result() noexcept { return _result; }

 private:
  std::shared_ptr<const duckdb::Expression> _expression;
  duckdb::ExpressionExecutor _executor;
  duckdb::Vector _result;
};

// Rewrites binder-state noise so bytes match across binding contexts:
// alias/query_location cleared, is_operator=false, column refs keyed by
// stable catalog (table_id, col_id) instead of binder-allocated indices.
std::string NormalizedExpression(
  const duckdb::Expression& expr, duckdb::idx_t table_id,
  std::span<const ColumnId> col_index_to_id, duckdb::ClientContext& context,
  const catalog::InvertedIndexConfig* stored_expressions = nullptr);

bool ComputedFromRowAlone(const duckdb::Expression& expr);

}  // namespace sdb::connector
