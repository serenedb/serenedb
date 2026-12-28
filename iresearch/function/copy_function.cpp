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

#include "iresearch/function/copy_function.hpp"

#include "iresearch/common/types/column/column_data_collection.hpp"

namespace duckdb {
namespace {

struct ReturnColumn {
  Identifier name;
  LogicalType type;
};

std::vector<ReturnColumn> ReturnColumns(CopyFunctionReturnType return_type) {
  switch (return_type) {
    case CopyFunctionReturnType::CHANGED_ROWS:
      return {{"Count", LogicalType::BIGINT}};
    case CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST:
      return {{"Count", LogicalType::BIGINT},
              {"Files", LogicalType::LIST(LogicalType::VARCHAR)}};
    case CopyFunctionReturnType::WRITTEN_FILE_STATISTICS: {
      const auto text_map =
        LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);
      return {
        {"filename", LogicalType::VARCHAR},
        {"count", LogicalType::UBIGINT},
        {"file_size_bytes", LogicalType::UBIGINT},
        {"footer_size_bytes", LogicalType::UBIGINT},
        {"column_statistics", LogicalType::MAP(LogicalType::VARCHAR, text_map)},
        {"partition_keys", text_map},
        {"extra_info",
         LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARIANT())},
      };
    }
  }
}

bool Reaches(idx_t current, optional_idx wanted) {
  return wanted.IsValid() && current >= wanted.GetIndex();
}

int64_t VectorsOver(int64_t rows) {
  return (rows + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;
}

}  // namespace

std::vector<Identifier> GetCopyFunctionReturnNames(
  CopyFunctionReturnType return_type) {
  std::vector<Identifier> names;
  for (auto& column : ReturnColumns(return_type)) {
    names.push_back(std::move(column.name));
  }
  return names;
}

std::vector<LogicalType> GetCopyFunctionReturnLogicalTypes(
  CopyFunctionReturnType return_type) {
  std::vector<LogicalType> types;
  for (auto& column : ReturnColumns(return_type)) {
    types.push_back(std::move(column.type));
  }
  return types;
}

CopyFunctionExecutionMode CopyFunction::ParallelUnlessOrdered(
  bool preserve_insertion_order, bool supports_batch_index,
  const FunctionData&) {
  if (!preserve_insertion_order) {
    return CopyFunctionExecutionMode::PARALLEL_COPY_TO_FILE;
  }
  return supports_batch_index ? CopyFunctionExecutionMode::BATCH_COPY_TO_FILE
                              : CopyFunctionExecutionMode::REGULAR_COPY_TO_FILE;
}

CopyFunctionBatchAnalyzer::CopyFunctionBatchAnalyzer(
  const ColumnDataCollection& batch, optional_idx batch_size,
  optional_idx batch_size_bytes)
  : CopyFunctionBatchAnalyzer{batch.Count(), batch.SizeInBytes(), batch_size,
                              batch_size_bytes} {}

bool CopyFunctionBatchAnalyzer::MeetsFlushCriteria() const {
  return ToReason() != CopyFunctionFlushBatchReason::FORCED_FLUSH;
}

CopyFunctionFlushBatchReason CopyFunctionBatchAnalyzer::ToReason() const {
  if ((!batch_size.IsValid() && !batch_size_bytes.IsValid()) ||
      Reaches(current_batch_size, batch_size)) {
    return CopyFunctionFlushBatchReason::BATCH_SIZE;
  }
  return Reaches(current_batch_size_bytes, batch_size_bytes)
           ? CopyFunctionFlushBatchReason::BATCH_SIZE_BYTES
           : CopyFunctionFlushBatchReason::FORCED_FLUSH;
}

bool CopyFunctionBatchAnalyzer::IsAcceptable() const {
  static constexpr int64_t kNoLimit = -1000000;
  if (!batch_size.IsValid() && !batch_size_bytes.IsValid()) {
    return true;
  }
  const auto over_rows =
    batch_size.IsValid()
      ? VectorsOver(static_cast<int64_t>(current_batch_size) -
                    static_cast<int64_t>(batch_size.GetIndex()))
      : kNoLimit;
  const auto over_bytes = [&] {
    if (!batch_size_bytes.IsValid()) {
      return kNoLimit;
    }
    const auto bytes_per_row =
      static_cast<int64_t>(current_batch_size_bytes / current_batch_size) + 1;
    return VectorsOver((static_cast<int64_t>(current_batch_size_bytes) -
                        static_cast<int64_t>(batch_size_bytes.GetIndex())) /
                       bytes_per_row);
  }();
  return (over_rows == 0 && over_bytes <= 0) ||
         (over_bytes == 0 && over_rows <= 0);
}

}  // namespace duckdb
