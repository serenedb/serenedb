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
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/unified_vector_format.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/function/create_sort_key.hpp>
#include <iresearch/index/field_meta.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/planner/expression.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "catalog/object.hpp"
#include "catalog/role_graph.hpp"
#include "connector/column_id.hpp"
#include "search/index_form.hpp"
#include "search/key_spec.hpp"

namespace sdb::connector {

// The dictionary a constraint key's term is written under.
inline constexpr irs::DictRef kConstraintKeyDict{
  .layout = irs::DictLayout::String, .member = irs::DictMember::Strings};

struct KeyRead {
  ColumnId column = 0;
  duckdb::LogicalType type;
};

void CollectReads(const duckdb::Expression& expr, std::vector<KeyRead>& reads);

class KeyEncoder {
 public:
  KeyEncoder(duckdb::Allocator& allocator,
             const std::vector<duckdb::LogicalType>& types);

  void Encode(duckdb::DataChunk& input, duckdb::Vector& keys);

 private:
  std::vector<size_t> _intervals;
  duckdb::DataChunk _normalized;
  std::vector<duckdb::OrderModifiers> _modifiers;
  duckdb::UnifiedVectorFormat _format;
};

class ConstraintKeyEncoder {
 public:
  ConstraintKeyEncoder(duckdb::ClientContext& context,
                       const search::ConstraintKey& key);

  const search::ConstraintKey& Key() const noexcept { return _key; }

  std::vector<KeyRead> ExpressionReads() const;

  const duckdb::Vector& Encode(duckdb::DataChunk& chunk,
                               std::span<const ColumnId> column_ids);

  void ForgetSlots() noexcept { _prepared.reset(); }

  std::vector<duckdb::Value> ValuesOf(duckdb::DataChunk& chunk,
                                      std::span<const ColumnId> column_ids,
                                      duckdb::idx_t row) const;

 private:
  struct KeptRows {
    KeptRows(duckdb::ClientContext& context,
             std::unique_ptr<duckdb::Expression> over_chunk,
             const std::vector<duckdb::LogicalType>& types);

    std::unique_ptr<duckdb::Expression> predicate;
    duckdb::ExpressionExecutor executor;
    duckdb::SelectionVector rows{STANDARD_VECTOR_SIZE};
    duckdb::DataChunk chunk;
    duckdb::DataChunk keys;
  };

  struct Prepared {
    explicit Prepared(duckdb::ClientContext& context) : executor{context} {}

    std::vector<std::unique_ptr<duckdb::Expression>> parts;
    duckdb::ExpressionExecutor executor;
    duckdb::DataChunk input;
    std::optional<KeyEncoder> encoder;
    duckdb::DataChunk keys;
    std::optional<KeptRows> kept;
  };

  std::unique_ptr<duckdb::Expression> PartOf(
    size_t part, const duckdb::DataChunk& chunk,
    std::span<const ColumnId> column_ids) const;
  void Prepare(const duckdb::DataChunk& chunk,
               std::span<const ColumnId> column_ids);
  void EncodeAll(duckdb::DataChunk& chunk, duckdb::Vector& keys);
  void EncodeKept(duckdb::DataChunk& chunk, duckdb::Vector& keys);

  duckdb::ClientContext* _context;
  search::ConstraintKey _key;
  std::vector<std::unique_ptr<duckdb::Expression>> _expressions;
  std::vector<std::unique_ptr<duckdb::Expression>> _predicate;
  std::unique_ptr<Prepared> _prepared;
};

// The key's values as PostgreSQL shows them in a DETAIL: `(a, b)=(1, x)`.
std::optional<std::string> ConstraintKeyText(
  duckdb::ClientContext& context, const catalog::RoleAccess& role,
  const catalog::Object& table, const search::KeySpec& spec,
  std::span<const duckdb::Value> values,
  std::span<const catalog::Oid> order = {});

std::string EncodeKeyValue(const duckdb::Value& value);

std::string KeyValueText(std::string_view key, const duckdb::LogicalType& type);

}  // namespace sdb::connector
