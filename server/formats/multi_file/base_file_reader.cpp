////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/formats/multi_file/base_file_reader.hpp"

#include "iresearch/types/statistics/base.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/async_result.hpp"

namespace duckdb {

std::unique_ptr<BaseStatistics> BaseFileReader::GetStatistics(
  ClientContext& context, const Identifier& name) {
  return nullptr;
}

std::unique_ptr<BaseStatistics> BaseFileReader::GetVirtualColumnStatistics(
  ClientContext& context, column_t virtual_column_id) {
  return nullptr;
}

std::shared_ptr<BaseUnionData> BaseFileReader::GetUnionData(idx_t file_idx) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Union by name not supported for reader of type ",
                          GetReaderType()));
}

void BaseFileReader::PrepareScan(ClientContext&, GlobalTableFunctionState&,
                                 LocalTableFunctionState&) {}

AsyncResult BaseFileReader::ScheduleIO(ClientContext&,
                                       GlobalTableFunctionState&,
                                       LocalTableFunctionState&) {
  return SourceResultType::HAVE_MORE_OUTPUT;
}

void BaseFileReader::PrepareReader(ClientContext& context,
                                   GlobalTableFunctionState&) {}

void BaseFileReader::PrepareReadAhead(ClientContext& context,
                                      GlobalTableFunctionState&) {}

void BaseFileReader::Lookup(ClientContext&, GlobalTableFunctionState&,
                            LocalTableFunctionState&, std::span<const int64_t>,
                            std::span<idx_t>, DataChunk&) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG("Reader ", GetReaderType(), " does not support Lookup"));
}

void BaseFileReader::FinishFile(ClientContext& context,
                                GlobalTableFunctionState& gstate) {}

double BaseFileReader::GetProgressInFile(ClientContext& context) { return 0; }

InsertionOrderPreservingMap<Value> BaseFileReader::GetMetadata() const {
  return {};
}

bool BaseFileReader::ListPartitions(ClientContext& context,
                                    std::vector<PartitionStatistics>& result) {
  return false;
}

void BaseFileReader::SetPartitionsToScan(
  std::vector<idx_t> partitions, std::optional<ScanSamplingInfo> sampling) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Reader ", GetReaderType(),
                          " does not support SetPartitionsToScan"));
}

std::unique_ptr<BaseStatistics> BaseUnionData::GetStatistics(
  ClientContext& context, const Identifier& name) {
  return nullptr;
}

}  // namespace duckdb
