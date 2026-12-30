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

#include <optional>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/output.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/types/column_index.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/function/table_function.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/filter/table_filter.hpp"

namespace sdb::connector {

struct ScanGlobalState;
struct ScanBindData;
enum class ScanShape : uint8_t;

const irs::Filter& MatchAllFilter();

bool AnswersFilter(const irs::ScanColumn& output,
                   const duckdb::TableFilter& filter);

float StaticScoreFloor(const duckdb::Expression& expr, bool& exact);

void DecodeExtractPath(const duckdb::ColumnIndex& column_index,
                       const duckdb::LogicalType& root_type,
                       std::vector<std::string_view>& out);

void InitScanState(ScanGlobalState& state, duckdb::ClientContext* context,
                   const ScanBindData& bind_data,
                   duckdb::TableFunctionInitInput& input);

void AcquireScanSnapshot(ScanGlobalState& state, duckdb::ClientContext& context,
                         const ScanBindData& bind_data);

bool FindLastingFilters(ScanGlobalState& state);

void ClassifyColumnstoreProjections(ScanGlobalState& state,
                                    const ScanBindData& bind_data);

void EnsureLookupable(const ScanGlobalState& state, const ScanBindData& ss);

bool IsLookupServed(const ScanBindData& bind,
                    const duckdb::ColumnIndex& column_index);

bool IsStoreServed(const ScanBindData& bind,
                   const duckdb::ColumnIndex& column_index);

ScanShape DecideShape(const ScanGlobalState& g, const ScanBindData& ss);

inline void EnsurePlanned(bool planned) {
  if (planned) [[likely]] {
    return;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("this search predicate has no index plan for this scan"));
}

}  // namespace sdb::connector
