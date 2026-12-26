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
#include <iresearch/planner/expression.hpp>
#include <iresearch/types.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "connector/column_id.hpp"
#include "search/index_form.hpp"

namespace sdb::connector {

std::unique_ptr<duckdb::Expression> DeserializeBoundExpression(
  std::string_view bytes, duckdb::ClientContext& context);

// The expression of a key of the index.
std::shared_ptr<const duckdb::Expression> KeyExpression(
  const search::IndexConfig& config, size_t key,
  duckdb::ClientContext& context);

std::unique_ptr<duckdb::Expression> ResolveOverChunk(
  const duckdb::Expression& normalized, const duckdb::DataChunk& chunk,
  std::span<const ColumnId> slot_to_col_id);

class IndexedExpression final {
 public:
  // `bound` keeps what the expression resolves to between writes.
  IndexedExpression(duckdb::ClientContext& context,
                    std::shared_ptr<const duckdb::Expression> normalized,
                    irs::field_id field, search::BoundKey* bound = nullptr);

  irs::field_id Field() const noexcept { return _field; }
  const duckdb::Expression& Normalized() const noexcept { return *_normalized; }

  duckdb::Vector& Evaluate(duckdb::DataChunk& chunk,
                           std::span<const ColumnId> slot_to_col_id);

 private:
  struct Prepared {
    Prepared(duckdb::ClientContext& context,
             std::shared_ptr<const duckdb::Expression> over_chunk);

    std::shared_ptr<const duckdb::Expression> expression;
    duckdb::ExpressionExecutor executor;
    duckdb::DataChunk result;
  };

  std::shared_ptr<const duckdb::Expression> Resolve(
    const duckdb::DataChunk& chunk,
    std::span<const ColumnId> slot_to_col_id) const;

  duckdb::ClientContext* _context;
  std::shared_ptr<const duckdb::Expression> _normalized;
  search::BoundKey* _bound;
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

std::vector<std::string> NormalizedConjuncts(
  std::unique_ptr<duckdb::Expression> condition,
  std::span<const ColumnId> col_index_to_id, duckdb::ClientContext& context);

std::unique_ptr<duckdb::Expression> OverColumns(
  std::unique_ptr<duckdb::Expression> over_row);

bool ComputedFromRowAlone(const duckdb::Expression& expr);

}  // namespace sdb::connector
