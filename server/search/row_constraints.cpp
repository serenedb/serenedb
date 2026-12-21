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

#include <array>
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

bool IsRowConstraint(const duckdb::Constraint& constraint) noexcept {
  return constraint.type == duckdb::ConstraintType::CHECK ||
         constraint.type == duckdb::ConstraintType::NOT_NULL;
}

std::vector<duckdb::idx_t> RowConstraintOids(
  const duckdb::TableCatalogEntry& table) {
  std::vector<duckdb::idx_t> oids;
  for (const auto& constraint : table.GetConstraints()) {
    if (IsRowConstraint(*constraint)) {
      oids.push_back(constraint->oid);
    }
  }
  return oids;
}

std::vector<std::unique_ptr<duckdb::Constraint>> RowConstraintsAddedBy(
  const duckdb::TableCatalogEntry& table, const duckdb::AlterTableInfo& info) {
  std::vector<std::unique_ptr<duckdb::Constraint>> added;
  const auto apply_not_null = [&](duckdb::LogicalIndex column) {
    if (absl::c_none_of(
          table.GetConstraints(),
          [&](const std::unique_ptr<duckdb::Constraint>& constraint) {
            return constraint->type == duckdb::ConstraintType::NOT_NULL &&
                   constraint->Cast<duckdb::NotNullConstraint>().index ==
                     column;
          })) {
      added.push_back(std::make_unique<duckdb::NotNullConstraint>(column));
    }
  };
  if (info.alter_table_type == duckdb::AlterTableType::SET_NOT_NULL) {
    const auto& path = info.Cast<duckdb::SetNotNullInfo>().column_path;
    if (path.size() == 1 && table.ColumnExists(path[0]) &&
        !table.GetColumn(path[0]).Generated()) {
      apply_not_null(table.GetColumn(path[0]).Logical());
    }
    return added;
  }
  if (info.alter_table_type != duckdb::AlterTableType::ADD_CONSTRAINT) {
    return added;
  }
  const auto& constraint = *info.Cast<duckdb::AddConstraintInfo>().constraint;
  if (constraint.type == duckdb::ConstraintType::CHECK) {
    added.push_back(constraint.Copy());
  }
  return added;
}

RowConstraint::RowConstraint(const duckdb::TableCatalogEntry& table,
                             std::unique_ptr<duckdb::BoundConstraint> bound,
                             duckdb::idx_t oid)
  : _table{table},
    _bound{std::move(bound)},
    _type{_bound->type},
    _oid{oid},
    _types{table.GetTypes()} {
  const auto& columns = table.GetColumns();
  const auto read = [&](duckdb::PhysicalIndex index) {
    _projections.push_back(irs::ColumnstoreProjection{
      .output_slot = index.index,
      .column_id = connector::TableColumnId(columns.GetColumn(index))});
  };
  if (_type == duckdb::ConstraintType::NOT_NULL) {
    const auto index = _bound->Cast<duckdb::BoundNotNullConstraint>().index;
    _name = columns.GetColumn(index).Name().GetIdentifierName();
    read(index);
    return;
  }
  const auto& check = _bound->Cast<duckdb::BoundCheckConstraint>();
  _name = check.source.constraint_name;
  absl::c_for_each(check.bound_columns, read);
}

void RowConstraint::ThrowViolation() const {
  const auto& table = _table.name.GetIdentifierName();
  if (_type == duckdb::ConstraintType::NOT_NULL) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NOT_NULL_VIOLATION),
                    ERR_MSG("column \"", _name, "\" of relation \"", table,
                            "\" contains null values"));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHECK_VIOLATION),
                  ERR_MSG("check constraint \"", _name, "\" of relation \"",
                          table, "\" is violated by some row"));
}

void ScanConstrainedRows(duckdb::ClientContext& context,
                         const RowConstraint& constraint,
                         const irs::SegmentView& segment,
                         const irs::DocumentMask* selected,
                         absl::FunctionRef<void(duckdb::DataChunk&)> check) {
  std::vector<bool> read_columns(constraint.Types().size());
  for (const auto& column : constraint.Projections()) {
    read_columns[column.output_slot] = true;
  }
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::Get(context), constraint.Types(),
                   read_columns);
  irs::ColFilterStateCache filter_states;
  duckdb::SelectionVector live{STANDARD_VECTOR_SIZE +
                               irs::doc_limits::kDocsSlack};
  const auto scan = [&](uint64_t begin, uint64_t end) {
    connector::ScanLiveRows(
      context, segment, begin, end, constraint.Projections(), filter_states,
      live, chunk,
      [&](duckdb::DataChunk& rows, uint64_t, std::span<const duckdb::sel_t>) {
        context.InterruptCheck();
        check(rows);
        return true;
      });
  };
  if (!selected) {
    scan(0, segment.Docs());
    return;
  }
  irs::DocumentMask::Cursor cursor{*selected};
  std::array<irs::MaskRun, 64> runs;
  while (const auto count = cursor.ReadRuns(runs)) {
    for (const auto& run : std::span{runs}.first(count)) {
      scan(run.min - irs::doc_limits::min(),
           run.max + 1 - irs::doc_limits::min());
    }
  }
}

std::vector<RowConstraint> BindRowConstraints(
  duckdb::ClientContext& context, const catalog::SearchTableEntry& table) {
  auto binder =
    duckdb::Binder::CreateTableBinder(context, table.ParentSchema(context));
  std::vector<RowConstraint> bound;
  for (const auto& constraint : table.GetConstraints()) {
    if (IsRowConstraint(*constraint)) {
      bound.emplace_back(
        table,
        binder->BindConstraint(*constraint, table.name, table.GetColumns()),
        constraint->oid);
    }
  }
  return bound;
}

}  // namespace sdb::search
