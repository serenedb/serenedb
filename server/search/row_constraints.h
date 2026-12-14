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
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/catalog/catalog_transaction.hpp>
#include <iresearch/common/identifier.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/index/column_extract.hpp>
#include <iresearch/index/document_mask.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/index/table_filter_iterator.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/constraint.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/planner/bound_constraint.hpp>
#include <iresearch/planner/expression.hpp>
#include <iresearch/types.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/entry/inverted_index.h"
#include "catalog/entry/search_table.h"
#include "search/key_spec.h"
#include "search/store_version.h"

namespace sdb::search {

bool IsRowConstraint(const duckdb::Constraint& constraint) noexcept;

std::vector<duckdb::idx_t> RowConstraintOids(
  const duckdb::TableCatalogEntry& table);

std::vector<duckdb::unique_ptr<duckdb::Constraint>> RowConstraintsAddedBy(
  const duckdb::TableCatalogEntry& table, const duckdb::AlterTableInfo& info);

enum class CheckedRows : uint8_t {
  Existing,
  New,
};

class RowConstraint {
 public:
  // Checks chunks of rows against the constraint, keeping what the chunks of
  // one pass share.
  class Checker {
   public:
    Checker(duckdb::ClientContext& context, const RowConstraint& constraint,
            CheckedRows checked);

    void Check(duckdb::DataChunk& rows);

   private:
    duckdb::ClientContext& _context;
    const RowConstraint& _constraint;
    CheckedRows _checked;
    std::optional<duckdb::ExpressionExecutor> _executor;
    duckdb::DataChunk _results;
  };

  RowConstraint(const duckdb::TableCatalogEntry& table,
                duckdb::unique_ptr<duckdb::BoundConstraint> bound,
                duckdb::idx_t oid = 0);

  duckdb::ConstraintType Type() const noexcept { return _type; }
  duckdb::idx_t Oid() const noexcept { return _oid; }
  const std::string& Name() const noexcept { return _name; }
  std::span<const irs::ColumnstoreProjection> Projections() const noexcept {
    return _projections;
  }
  const duckdb::vector<duckdb::LogicalType>& Types() const noexcept {
    return _types;
  }
  bool ReadsColumn(irs::field_id column) const noexcept;
  [[noreturn]] void ThrowViolation() const;

 private:
  const duckdb::TableCatalogEntry& _table;
  duckdb::unique_ptr<duckdb::BoundConstraint> _bound;
  duckdb::ConstraintType _type;
  duckdb::idx_t _oid;
  duckdb::idx_t _not_null_column = 0;
  std::vector<irs::ColumnstoreProjection> _projections;
  duckdb::vector<duckdb::LogicalType> _types;
  std::string _name;
};

// Reads the rows of a segment and checks them against one row constraint.
class RowConstraintScan {
 public:
  RowConstraintScan(duckdb::ClientContext& context,
                    const RowConstraint& constraint, CheckedRows checked);

  // The rows of `segment` in `selected` (all of them when null) and not in
  // `skipped`; returns how many were checked.
  uint64_t Check(const irs::SegmentView& segment,
                 const irs::DocumentMask* selected,
                 const irs::DocumentMask* skipped);

 private:
  duckdb::ClientContext& _context;
  const RowConstraint& _constraint;
  RowConstraint::Checker _checker;
  duckdb::DataChunk _chunk;
  irs::ColFilterStateCache _filter_states;
  duckdb::SelectionVector _live;
  duckdb::SelectionVector _kept;
};

std::vector<RowConstraint> BindRowConstraints(
  duckdb::ClientContext& context, const catalog::SearchTableEntry& table);

void CheckStoredRows(duckdb::ClientContext& context,
                     const StoreVersion& version,
                     const RowConstraint& constraint);

}  // namespace sdb::search
