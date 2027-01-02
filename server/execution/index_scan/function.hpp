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

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>

#include <algorithm>
#include <span>
#include <vector>

#include "iresearch/index/segment/view.hpp"
#include "server/execution/explain/value.hpp"
#include "server/execution/index_scan/plan.hpp"
#include "server/execution/scan/row_group_reorderer.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/table_function.hpp"
#include "server/optimizer/search/filter_printer.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/result/query_result_stream.hpp"

namespace sdb::connector {

struct ScanBindData;

duckdb::TableFunction CreateIResearchScanFunction();

void RegisterIResearchScanFunction(duckdb::BuiltinFunctions& loader);

duckdb::virtual_column_map_t ScanVirtualColumns(const ScanBindData& bind);

std::unique_ptr<duckdb::GlobalTableFunctionState> IResearchScanInitGlobal(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input);

std::unique_ptr<duckdb::LocalTableFunctionState> IResearchScanInitLocal(
  duckdb::ExecutionContext& context, duckdb::TableFunctionInitInput& input,
  duckdb::GlobalTableFunctionState* global_state);

void IResearchScanFunction(duckdb::ClientContext& context,
                           duckdb::TableFunctionInput& data,
                           duckdb::DataChunk& output);

void IResearchScanGetMetrics(duckdb::TableFunctionGetMetricsInput& input);

double IResearchScanProgress(duckdb::ClientContext& context,
                             const duckdb::FunctionData* bind_data,
                             const duckdb::GlobalTableFunctionState* gstate);

void IResearchSetScanOrder(
  duckdb::ClientContext& context,
  std::unique_ptr<duckdb::RowGroupOrderOptions> options,
  duckdb::optional_ptr<duckdb::FunctionData> bind_data);

bool IResearchConsumeTopN(duckdb::ClientContext& context,
                          duckdb::FunctionData& bind_data,
                          const duckdb::BoundLimitNode& limit,
                          const duckdb::BoundLimitNode& offset);

duckdb::InsertionOrderPreservingMap<duckdb::ExplainValue> ScanToStringValue(
  duckdb::TableFunctionToStringInput& input);

duckdb::InsertionOrderPreservingMap<duckdb::ExplainValue>
IndexLookupToStringValue(duckdb::TableFunctionToStringInput& input);

irs::FilterTree IndexFilterTree(const ScanBindData& bind,
                                const irs::Filter& filter);

duckdb::FieldReads IResearchFieldReads(const duckdb::FunctionData& bind_data,
                                       const duckdb::LogicalIndex& col_idx);

duckdb::TableFilterPushdown IResearchSupportsPushdownFilter(
  duckdb::FunctionData& bind_data, duckdb::idx_t col_idx,
  duckdb::TableFilter& filter);

bool IResearchPushdownExpression(duckdb::ClientContext& context,
                                 const duckdb::LogicalGet& get,
                                 duckdb::Expression& expr);

bool IResearchPushdownProjectionExpression(
  duckdb::ClientContext& context,
  const duckdb::TableFunctionProjectionExpressionInput& input);

std::unique_ptr<duckdb::BaseStatistics> IResearchScanStatistics(
  duckdb::ClientContext& context,
  duckdb::TableFunctionGetStatisticsInput& input);

std::vector<duckdb::PartitionStatistics> IResearchScanPartitionStats(
  duckdb::ClientContext& context, duckdb::GetPartitionStatsInput& input);

struct ScanRowGroup {
  uint32_t seg = 0;
  uint32_t rg = 0;

  auto operator<=>(const ScanRowGroup&) const = default;
};

struct SegmentRowGroups {
  SegmentRowGroups() = default;
  SegmentRowGroups(const irs::SegmentView& segment, uint64_t row_group_size);

  void Divide(uint64_t rows);

  uint32_t Count() const noexcept {
    const auto begins = Begins();
    return begins.empty() ? static_cast<uint32_t>(std::max<uint64_t>(
                              1, (docs + row_group_size - 1) / row_group_size))
                          : static_cast<uint32_t>(begins.size());
  }
  uint64_t Begin(uint32_t rg) const noexcept {
    const auto begins = Begins();
    return std::min(
      docs, begins.empty() ? uint64_t{rg} * row_group_size : begins[rg]);
  }
  uint64_t End(uint32_t rg) const noexcept {
    return rg + 1 < Count() ? Begin(rg + 1) : docs;
  }
  uint32_t Of(uint64_t row) const noexcept {
    const auto begins = Begins();
    return static_cast<uint32_t>(
      begins.empty() ? row / row_group_size
                     : absl::c_upper_bound(begins, row) - begins.begin() - 1);
  }
  bool IsDivided() const noexcept { return !parts.empty(); }
  bool OpensRowGroup(uint32_t rg) const noexcept {
    return !IsDivided() ||
           (starts.empty() ? parts[rg] % row_group_size == 0
                           : absl::c_binary_search(starts, parts[rg]));
  }

  std::span<const uint64_t> Begins() const noexcept {
    return IsDivided() ? std::span<const uint64_t>{parts} : starts;
  }

  std::span<const uint64_t> starts;
  std::vector<uint64_t> parts;
  uint64_t row_group_size = 0;
  uint64_t docs = 0;
};

uint64_t DeletedRows(const irs::SegmentView& segment, uint64_t begin,
                     uint64_t end);

void SelectScannedRowGroups(const ScanBindData& bind,
                            std::span<const irs::SegmentView> reader,
                            bool order_prunes, bool limit_prunes,
                            absl::FunctionRef<void(ScanRowGroup)> scan);

std::vector<duckdb::column_t> IResearchGetRowIdColumns(
  duckdb::ClientContext& context,
  duckdb::optional_ptr<duckdb::FunctionData> bind_data);

bool IResearchSupportsLookup(duckdb::ClientContext& context,
                             const duckdb::LogicalGet& get,
                             duckdb::TableFunctionLookupInfo& info);

duckdb::TableFunction IResearchGetLookupFunction(
  duckdb::ClientContext& context, const duckdb::LogicalGet& source);

std::unique_ptr<duckdb::LogicalGet> IResearchGetLookupSource(
  duckdb::ClientContext& context, const duckdb::LogicalGet& get,
  std::span<const duckdb::ProjectionIndex> columns,
  duckdb::TableIndex table_index);

}  // namespace sdb::connector
