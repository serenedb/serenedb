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

#include "search/row_constraints.h"

#include <absl/algorithm/container.h>

#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/index/table_filter_iterator.hpp>
#include <iresearch/parser/constraints/check_constraint.hpp>
#include <iresearch/parser/constraints/not_null_constraint.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/constraints/bound_check_constraint.hpp>
#include <iresearch/planner/constraints/bound_not_null_constraint.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/type_limits.hpp>

#include "catalog/entry/search_table.h"
#include "connector/column_id.h"
#include "connector/full_scanner.h"

namespace sdb::search {
namespace {

std::vector<irs::ColumnstoreProjection> ConstrainedColumns(
  const duckdb::ColumnList& columns,
  const duckdb::BoundConstraint& constraint) {
  std::vector<irs::ColumnstoreProjection> projections;
  const auto read = [&](duckdb::PhysicalIndex index) {
    projections.push_back(irs::ColumnstoreProjection{
      .output_slot = index.index,
      .column_id = connector::TableColumnId(columns.GetColumn(index))});
  };
  if (constraint.type == duckdb::ConstraintType::NOT_NULL) {
    read(constraint.Cast<duckdb::BoundNotNullConstraint>().index);
  } else {
    absl::c_for_each(
      constraint.Cast<duckdb::BoundCheckConstraint>().bound_columns, read);
  }
  return projections;
}

}  // namespace

bool IsRowConstraint(const duckdb::Constraint& constraint) noexcept {
  return constraint.type == duckdb::ConstraintType::CHECK ||
         constraint.type == duckdb::ConstraintType::NOT_NULL;
}

std::unique_ptr<duckdb::Constraint> RowConstraintAddedBy(
  const duckdb::TableCatalogEntry& table, const duckdb::AlterTableInfo& info) {
  if (info.alter_table_type == duckdb::AlterTableType::SET_NOT_NULL) {
    const auto& path = info.Cast<duckdb::SetNotNullInfo>().column_path;
    if (path.size() != 1 || !table.ColumnExists(path[0]) ||
        table.GetColumn(path[0]).Generated()) {
      return nullptr;
    }
    const auto column = table.GetColumn(path[0]).Logical();
    if (absl::c_any_of(
          table.GetConstraints(),
          [&](const std::unique_ptr<duckdb::Constraint>& constraint) {
            return constraint->type == duckdb::ConstraintType::NOT_NULL &&
                   constraint->Cast<duckdb::NotNullConstraint>().index ==
                     column;
          })) {
      return nullptr;
    }
    return std::make_unique<duckdb::NotNullConstraint>(column);
  }
  SDB_ASSERT(info.alter_table_type == duckdb::AlterTableType::ADD_CONSTRAINT);
  const auto& constraint = *info.Cast<duckdb::AddConstraintInfo>().constraint;
  SDB_ASSERT(constraint.type == duckdb::ConstraintType::CHECK);
  return constraint.Copy();
}

void ThrowRowConstraintViolation(const duckdb::TableCatalogEntry& table,
                                 const duckdb::Constraint& constraint) {
  const auto& table_name = table.name.GetIdentifierName();
  if (constraint.type == duckdb::ConstraintType::NOT_NULL) {
    const auto& column = table.GetColumns().GetColumn(
      constraint.Cast<duckdb::NotNullConstraint>().index);
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NOT_NULL_VIOLATION),
      ERR_MSG("column \"", column.Name().GetIdentifierName(),
              "\" of relation \"", table_name, "\" contains null values"));
  }
  SDB_ASSERT(constraint.type == duckdb::ConstraintType::CHECK);
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_CHECK_VIOLATION),
    ERR_MSG("check constraint \"", constraint.constraint_name,
            "\" of relation \"", table_name, "\" is violated by some row"));
}

void ScanConstrainedRows(duckdb::ClientContext& context,
                         const duckdb::TableCatalogEntry& table,
                         const duckdb::BoundConstraint& constraint,
                         const irs::SegmentView& segment,
                         absl::FunctionRef<void(duckdb::DataChunk&)> check) {
  const auto types = table.GetTypes();
  const auto projections = ConstrainedColumns(table.GetColumns(), constraint);
  std::vector<bool> read_columns(types.size());
  for (const auto& column : projections) {
    read_columns[column.output_slot] = true;
  }
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::Get(context), types, read_columns);
  irs::ColFilterStateCache filter_states;
  duckdb::SelectionVector live{STANDARD_VECTOR_SIZE +
                               irs::doc_limits::kDocsSlack};
  connector::ScanLiveRows(
    context, segment, 0, segment.Docs(), projections, filter_states, live,
    chunk,
    [&](duckdb::DataChunk& rows, uint64_t, std::span<const duckdb::sel_t>) {
      context.InterruptCheck();
      check(rows);
      return true;
    });
}

}  // namespace sdb::search
