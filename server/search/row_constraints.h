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

#include <absl/functional/function_ref.h>

#include <cstdint>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/catalog/catalog_transaction.hpp>
#include <iresearch/common/identifier.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/index/column_extract.hpp>
#include <iresearch/index/document_mask.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/constraint.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/planner/bound_constraint.hpp>
#include <iresearch/planner/expression.hpp>
#include <iresearch/types.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/entry/inverted_index.h"
#include "catalog/entry/search_table.h"
#include "search/key_spec.h"

namespace sdb::search {

bool IsRowConstraint(const duckdb::Constraint& constraint) noexcept;

std::vector<duckdb::idx_t> RowConstraintOids(
  const duckdb::TableCatalogEntry& table);

std::vector<std::unique_ptr<duckdb::Constraint>> RowConstraintsAddedBy(
  const duckdb::TableCatalogEntry& table, const duckdb::AlterTableInfo& info);

class RowConstraint {
 public:
  RowConstraint(const duckdb::TableCatalogEntry& table,
                std::unique_ptr<duckdb::BoundConstraint> bound,
                duckdb::idx_t oid = 0);

  const duckdb::TableCatalogEntry& Table() const noexcept { return _table; }
  const duckdb::BoundConstraint& Bound() const noexcept { return *_bound; }
  duckdb::ConstraintType Type() const noexcept { return _type; }
  duckdb::idx_t Oid() const noexcept { return _oid; }
  const std::string& Name() const noexcept { return _name; }
  std::span<const irs::ColumnstoreProjection> Projections() const noexcept {
    return _projections;
  }
  const std::vector<duckdb::LogicalType>& Types() const noexcept {
    return _types;
  }
  [[noreturn]] void ThrowViolation() const;

 private:
  const duckdb::TableCatalogEntry& _table;
  std::unique_ptr<duckdb::BoundConstraint> _bound;
  duckdb::ConstraintType _type;
  duckdb::idx_t _oid;
  std::vector<irs::ColumnstoreProjection> _projections;
  std::vector<duckdb::LogicalType> _types;
  std::string _name;
};

// Reads the live rows of `segment` in the columns the constraint reads, only
// those in `selected` when given, and hands them to `check` chunk by chunk.
void ScanConstrainedRows(duckdb::ClientContext& context,
                         const RowConstraint& constraint,
                         const irs::SegmentView& segment,
                         const irs::DocumentMask* selected,
                         absl::FunctionRef<void(duckdb::DataChunk&)> check);

std::vector<RowConstraint> BindRowConstraints(
  duckdb::ClientContext& context, const catalog::SearchTableEntry& table);

}  // namespace sdb::search
