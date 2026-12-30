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
#include "server/execution/async_result.hpp"

namespace duckdb {

std::shared_ptr<BaseUnionData> BaseFileReader::GetUnionData(idx_t file_idx) {
  throw NotImplementedException(
    "Union by name not supported for reader of type %s", GetReaderType());
}

AsyncResult BaseFileReader::ScheduleIO(ClientContext&,
                                       GlobalTableFunctionState&,
                                       LocalTableFunctionState&) {
  return SourceResultType::HAVE_MORE_OUTPUT;
}

void BaseFileReader::Lookup(ClientContext&, GlobalTableFunctionState&,
                            LocalTableFunctionState&, std::span<const int64_t>,
                            std::span<idx_t>, DataChunk&) {
  throw InternalException("Reader %s does not support Lookup", GetReaderType());
}

InsertionOrderPreservingMap<Value> BaseFileReader::GetMetadata() const {
  return {};
}

void BaseFileReader::SetPartitionsToScan(
  irs::TrackedVector<idx_t> partitions,
  std::optional<ScanSamplingInfo> sampling) {
  throw InternalException("Reader %s does not support SetPartitionsToScan",
                          GetReaderType());
}

}  // namespace duckdb
