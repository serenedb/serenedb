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
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/index/table_filter_iterator.hpp>
#include <iresearch/parser/constraints/check_constraint.hpp>
#include <iresearch/parser/constraints/not_null_constraint.hpp>
#include <iresearch/parser/constraints/unique_constraint.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/constraints/bound_check_constraint.hpp>
#include <iresearch/planner/constraints/bound_not_null_constraint.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/type_limits.hpp>

#include "catalog/entry/search_table.h"
#include "connector/column_id.h"
#include "connector/full_scanner.h"
#include "search/store_version.h"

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

std::vector<duckdb::unique_ptr<duckdb::Constraint>> RowConstraintsAddedBy(
  const duckdb::TableCatalogEntry& table, const duckdb::AlterTableInfo& info) {
  std::vector<duckdb::unique_ptr<duckdb::Constraint>> added;
  const auto apply_not_null = [&](duckdb::LogicalIndex column) {
    if (absl::c_none_of(
          table.GetConstraints(),
          [&](const duckdb::unique_ptr<duckdb::Constraint>& constraint) {
            return constraint->type == duckdb::ConstraintType::NOT_NULL &&
                   constraint->Cast<duckdb::NotNullConstraint>().index ==
                     column;
          })) {
      added.push_back(duckdb::make_uniq<duckdb::NotNullConstraint>(column));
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
  switch (constraint.type) {
    case duckdb::ConstraintType::CHECK:
      added.push_back(constraint.Copy());
      break;
    case duckdb::ConstraintType::UNIQUE: {
      const auto& unique = constraint.Cast<duckdb::UniqueConstraint>();
      if (unique.IsPrimaryKey() && !table.GetPrimaryKey()) {
        for (const auto column : unique.GetLogicalIndexes(table.GetColumns())) {
          apply_not_null(column);
        }
      }
      break;
    }
    default:
      break;
  }
  return added;
}

RowConstraint::RowConstraint(const duckdb::TableCatalogEntry& table,
                             duckdb::unique_ptr<duckdb::BoundConstraint> bound,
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
    _not_null_column = index.index;
    _name = columns.GetColumn(index).Name().GetIdentifierName();
    read(index);
    return;
  }
  const auto& check = _bound->Cast<duckdb::BoundCheckConstraint>();
  _name = check.source.constraint_name;
  absl::c_for_each(check.bound_columns, read);
}

bool RowConstraint::ReadsColumn(irs::field_id column) const noexcept {
  return absl::c_any_of(_projections,
                        [&](const irs::ColumnstoreProjection& read) {
                          return read.column_id == column;
                        });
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

RowConstraint::Checker::Checker(duckdb::ClientContext& context,
                                const RowConstraint& constraint,
                                CheckedRows checked)
  : _context{context}, _constraint{constraint}, _checked{checked} {
  if (checked == CheckedRows::Existing &&
      constraint._type == duckdb::ConstraintType::CHECK) {
    _executor.emplace(
      context,
      *constraint._bound->Cast<duckdb::BoundCheckConstraint>().expression);
    _results.Initialize(duckdb::Allocator::Get(context),
                        {duckdb::LogicalType::INTEGER});
  }
}

void RowConstraint::Checker::Check(duckdb::DataChunk& rows) {
  if (_checked == CheckedRows::New) {
    duckdb::TableCatalogEntry::VerifyRowConstraint(_context, _constraint._table,
                                                   *_constraint._bound, rows);
    return;
  }
  if (!_executor) {
    if (duckdb::VectorOperations::HasNull(
          rows.data[_constraint._not_null_column])) {
      _constraint.ThrowViolation();
    }
    return;
  }
  _results.Reset();
  _executor->ExecuteExpression(rows, _results.data[0]);
  for (const auto entry : _results.data[0].Values<int32_t>()) {
    if (entry.IsValid() && entry.GetValue() == 0) {
      _constraint.ThrowViolation();
    }
  }
}

RowConstraintScan::RowConstraintScan(duckdb::ClientContext& context,
                                     const RowConstraint& constraint,
                                     CheckedRows checked)
  : _context{context},
    _constraint{constraint},
    _checker{context, constraint, checked},
    _live{STANDARD_VECTOR_SIZE + irs::doc_limits::kDocsSlack},
    _kept{STANDARD_VECTOR_SIZE} {
  duckdb::vector<bool> read_columns(constraint.Types().size());
  for (const auto& column : constraint.Projections()) {
    read_columns[column.output_slot] = true;
  }
  _chunk.Initialize(duckdb::Allocator::Get(context), constraint.Types(),
                    read_columns);
}

uint64_t RowConstraintScan::Check(const irs::SegmentView& segment,
                                  const irs::DocumentMask* selected,
                                  const irs::DocumentMask* skipped) {
  uint64_t read = 0;
  const auto check = [&](duckdb::DataChunk& rows, uint64_t row,
                         std::span<const duckdb::sel_t> live_rows) {
    _context.InterruptCheck();
    if (skipped) {
      duckdb::idx_t count = 0;
      for (duckdb::idx_t i = 0; i != rows.size(); ++i) {
        const auto at = live_rows.empty() ? i : live_rows[i];
        if (!skipped->Contains(
              static_cast<irs::doc_id_t>(irs::doc_limits::min() + row + at))) {
          _kept.set_index(count++, i);
        }
      }
      if (count == 0) {
        return true;
      }
      if (count != rows.size()) {
        rows.Slice(_kept, count);
      }
    }
    read += rows.size();
    _checker.Check(rows);
    return true;
  };
  if (!selected) {
    connector::ScanLiveRows(_context, segment, 0, segment.Docs(),
                            _constraint.Projections(), _filter_states, _live,
                            _chunk, check);
    return read;
  }
  irs::DocumentMask::Cursor cursor{*selected};
  std::array<irs::MaskRun, 64> runs;
  while (const auto count = cursor.ReadRuns(runs)) {
    for (const auto& run : std::span{runs}.first(count)) {
      connector::ScanLiveRows(
        _context, segment, run.min - irs::doc_limits::min(),
        run.max + 1 - irs::doc_limits::min(), _constraint.Projections(),
        _filter_states, _live, _chunk, check);
    }
  }
  return read;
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

void CheckStoredRows(duckdb::ClientContext& context,
                     const StoreVersion& version,
                     const RowConstraint& constraint) {
  version.Open();
  const auto segments = version.Segments();
  irs::On(context)(segments.size(), [&](size_t i) {
    RowConstraintScan{context, constraint, CheckedRows::Existing}.Check(
      segments[i], nullptr, nullptr);
  });
}

}  // namespace sdb::search
