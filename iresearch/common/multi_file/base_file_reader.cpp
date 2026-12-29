////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/multi_file/base_file_reader.hpp"

#include "iresearch/parallel/async_result.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"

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
  throw NotImplementedException(
    "Union by name not supported for reader of type %s", GetReaderType());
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
  throw InternalException("Reader %s does not support Lookup", GetReaderType());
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
  irs::TrackedVector<idx_t> partitions,
  std::optional<ScanSamplingInfo> sampling) {
  throw InternalException("Reader %s does not support SetPartitionsToScan",
                          GetReaderType());
}

std::unique_ptr<BaseStatistics> BaseUnionData::GetStatistics(
  ClientContext& context, const Identifier& name) {
  return nullptr;
}

}  // namespace duckdb
