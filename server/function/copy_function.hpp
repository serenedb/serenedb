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
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "server/catalog/relation.hpp"
#include "server/formats/copy/option_mode.hpp"
#include "server/function/function.hpp"
#include "server/function/table_function.hpp"
#include "server/parser/info/copy.hpp"
#include "server/parser/statement/copy.hpp"
#include "server/planner/result_modifier.hpp"

namespace duckdb {

class BaseStatistics;
class Binder;
class ColumnDataCollection;
class CopyFunction;
class ExecutionContext;
class PhysicalOperator;
struct BoundStatement;

struct LocalFunctionData : Castable {
  virtual ~LocalFunctionData() = default;
};

struct GlobalFunctionData : Castable {
  virtual ~GlobalFunctionData() = default;
};

struct PreparedBatchData : Castable {
  virtual ~PreparedBatchData() = default;
};

struct CopyFunctionBindInput {
  const CopyInfo& info;
  std::string file_extension;
  std::vector<Identifier> query_names;
};

struct CopyFromFunctionBindInput {
  const CopyInfo& info;
  TableFunction& tf;
  const sdb::catalog::Relation& relation;
  Binder& binder;
};

struct CopyToSelectInput {
  ClientContext& context;
  identifier_map_t<std::vector<Value>>& options;
  std::vector<std::unique_ptr<Expression>> select_list;
  CopyToType copy_to_type;
};

struct CopyOption {
  LogicalType type = LogicalType::ANY;
  CopyOptionMode mode = CopyOptionMode::READ_WRITE;
};

struct CopyOptionsInput {
  irs::containers::FlatHashMap<std::string, CopyOption>& options;
};

struct CopyToPropagateStatsInput {
  ClientContext& context;
  FunctionData& bind_data;
  std::span<const optional_ptr<BaseStatistics>> column_stats;
};

struct CopyFunctionFileStatistics {
  idx_t row_count = 0;
  idx_t file_size_bytes = 0;
  Value footer_size_bytes;
  InsertionOrderPreservingMap<Value> extra_info;
  irs::containers::FlatHashMap<std::string,
                               irs::containers::FlatHashMap<std::string, Value>>
    column_statistics;
};

enum class CopyFunctionExecutionMode : uint8_t {
  REGULAR_COPY_TO_FILE,
  PARALLEL_COPY_TO_FILE,
  BATCH_COPY_TO_FILE,
};

enum class CopyBatchContent : uint8_t {
  FILE_SECTION,
  ROWS,
};

enum class CopyFunctionReturnType : uint8_t {
  CHANGED_ROWS,
  CHANGED_ROWS_AND_FILE_LIST,
  WRITTEN_FILE_STATISTICS,
};

std::vector<Identifier> GetCopyFunctionReturnNames(
  CopyFunctionReturnType return_type);
std::vector<LogicalType> GetCopyFunctionReturnLogicalTypes(
  CopyFunctionReturnType return_type);

using copy_to_plan_t = BoundStatement (*)(Binder& binder, CopyStatement& stmt);
using copy_options_t = void (*)(ClientContext& context,
                                CopyOptionsInput& input);
using copy_to_bind_t = std::unique_ptr<FunctionData> (*)(
  ClientContext& context, CopyFunctionBindInput& input,
  const std::vector<Identifier>& names,
  const std::vector<LogicalType>& sql_types);
using copy_to_initialize_local_t = std::unique_ptr<LocalFunctionData> (*)(
  ExecutionContext& context, FunctionData& bind_data);
using copy_to_initialize_global_t = std::unique_ptr<GlobalFunctionData> (*)(
  ClientContext& context, FunctionData& bind_data,
  const std::string& file_path);
using copy_to_sink_t = void (*)(ExecutionContext& context,
                                FunctionData& bind_data,
                                GlobalFunctionData& gstate,
                                LocalFunctionData& lstate, DataChunk& input);
using copy_to_combine_t = void (*)(ExecutionContext& context,
                                   FunctionData& bind_data,
                                   GlobalFunctionData& gstate,
                                   LocalFunctionData& lstate);
using copy_to_finalize_t = void (*)(ClientContext& context,
                                    FunctionData& bind_data,
                                    GlobalFunctionData& gstate);
using copy_from_bind_t = std::unique_ptr<FunctionData> (*)(
  ClientContext& context, CopyFromFunctionBindInput& info,
  std::vector<Identifier>& expected_names,
  std::vector<LogicalType>& expected_types);
using copy_to_execution_mode_t = CopyFunctionExecutionMode (*)(
  bool preserve_insertion_order, bool supports_batch_index,
  const FunctionData& bind_data);
using copy_prepare_batch_t = std::unique_ptr<PreparedBatchData> (*)(
  ClientContext& context, FunctionData& bind_data, GlobalFunctionData& gstate,
  std::unique_ptr<ColumnDataCollection> collection);
using copy_flush_batch_t = void (*)(ClientContext& context,
                                    FunctionData& bind_data,
                                    GlobalFunctionData& gstate,
                                    PreparedBatchData& batch);
using copy_file_size_bytes_t = idx_t (*)(GlobalFunctionData& gstate);
using copy_desired_batch_size_t = optional_idx (*)(ClientContext& context,
                                                   FunctionData& bind_data);
using copy_to_get_written_statistics_t =
  void (*)(ClientContext& context, FunctionData& bind_data,
           GlobalFunctionData& gstate, CopyFunctionFileStatistics& statistics);
using copy_to_select_t =
  std::vector<std::unique_ptr<Expression>> (*)(CopyToSelectInput& input);
using copy_to_order_t = std::vector<BoundOrderByNode> (*)(
  ClientContext& context, const FunctionData& bind_data,
  std::vector<std::unique_ptr<Expression>> columns);
using copy_written_type_t = std::optional<LogicalType> (*)(
  ClientContext& context, const LogicalType& type, CopyToType copy_to_type);
using copy_to_initialize_operator_t = void (*)(GlobalFunctionData& gstate,
                                               const PhysicalOperator& op);
using copy_to_propagate_statistics_t =
  void (*)(CopyToPropagateStatsInput& input);

enum class CopyFunctionFlushBatchReason : uint8_t {
  BATCH_SIZE,
  BATCH_SIZE_BYTES,
  FORCED_FLUSH,
};

struct CopyFunctionBatchAnalyzer {
  CopyFunctionBatchAnalyzer(idx_t current_batch_size,
                            idx_t current_batch_size_bytes,
                            optional_idx batch_size,
                            optional_idx batch_size_bytes) noexcept
    : current_batch_size{current_batch_size},
      current_batch_size_bytes{current_batch_size_bytes},
      batch_size{batch_size},
      batch_size_bytes{batch_size_bytes} {}
  CopyFunctionBatchAnalyzer(const ColumnDataCollection& batch,
                            optional_idx batch_size,
                            optional_idx batch_size_bytes);

  bool MeetsFlushCriteria() const {
    return ToReason() != CopyFunctionFlushBatchReason::FORCED_FLUSH;
  }
  CopyFunctionFlushBatchReason ToReason() const;
  bool IsAcceptable() const;

  const idx_t current_batch_size;
  const idx_t current_batch_size_bytes;
  const optional_idx batch_size;
  const optional_idx batch_size_bytes;
};

template<LogicalTypeId... Lost>
std::optional<LogicalType> LostInExport(ClientContext&, const LogicalType& type,
                                        CopyToType copy_to_type) {
  if (copy_to_type == CopyToType::EXPORT_DATABASE &&
      ((type.id() == Lost) || ...)) {
    return LogicalType{LogicalTypeId::INVALID};
  }
  return std::nullopt;
}

class CopyFunction : public Function {
 public:
  using Function::Function;

  static CopyFunctionExecutionMode ParallelUnlessOrdered(
    bool preserve_insertion_order, bool supports_batch_index,
    const FunctionData& bind_data);

  copy_to_plan_t plan = nullptr;
  copy_written_type_t written_type = nullptr;
  copy_to_select_t copy_to_select = nullptr;
  copy_to_bind_t copy_to_bind = nullptr;
  copy_to_order_t copy_to_order = nullptr;
  copy_options_t copy_options = nullptr;
  copy_to_initialize_local_t copy_to_initialize_local = nullptr;
  copy_to_initialize_global_t copy_to_initialize_global = nullptr;
  copy_to_get_written_statistics_t copy_to_get_written_statistics = nullptr;
  copy_to_sink_t copy_to_sink = nullptr;
  copy_to_combine_t copy_to_combine = nullptr;
  copy_to_finalize_t copy_to_finalize = nullptr;
  copy_to_execution_mode_t execution_mode = nullptr;
  copy_to_initialize_operator_t initialize_operator = nullptr;
  copy_to_propagate_statistics_t copy_to_propagate_statistics = nullptr;
  copy_prepare_batch_t prepare_batch = nullptr;
  copy_flush_batch_t flush_batch = nullptr;
  copy_file_size_bytes_t file_size_bytes = nullptr;
  copy_desired_batch_size_t desired_batch_size = nullptr;
  copy_from_bind_t copy_from_bind = nullptr;
  TableFunction copy_from_function;
  std::string extension;
  CopyBatchContent batch_content = CopyBatchContent::FILE_SECTION;
  bool parallel_sink = false;
};

}  // namespace duckdb
