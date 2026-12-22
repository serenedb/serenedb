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

#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/constraint.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/planner/bound_constraint.hpp>
#include <memory>

namespace sdb::search {

bool IsRowConstraint(const duckdb::Constraint& constraint) noexcept;

std::unique_ptr<duckdb::Constraint> RowConstraintAddedBy(
  const duckdb::TableCatalogEntry& table, const duckdb::AlterTableInfo& info);

// Fails with the error of a stored row of `table` that violates `constraint`.
[[noreturn]] void ThrowRowConstraintViolation(
  const duckdb::TableCatalogEntry& table, const duckdb::Constraint& constraint);

// Reads the live rows of `segment` in the columns the constraint reads and
// hands them to `check` chunk by chunk.
void ScanConstrainedRows(duckdb::ClientContext& context,
                         const duckdb::TableCatalogEntry& table,
                         const duckdb::BoundConstraint& constraint,
                         const irs::SegmentView& segment,
                         absl::FunctionRef<void(duckdb::DataChunk&)> check);

}  // namespace sdb::search
