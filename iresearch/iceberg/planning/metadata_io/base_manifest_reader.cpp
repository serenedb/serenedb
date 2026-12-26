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

#include "iresearch/iceberg/planning/metadata_io/base_manifest_reader.hpp"

#include "iresearch/common/multi_file/multi_file_states.hpp"
#include "iresearch/iceberg/planning/metadata_io/avro/avro_scan.hpp"

namespace duckdb {

BaseManifestReader::BaseManifestReader(const AvroScan& scan_p)
  : scan(scan_p), iceberg_version(scan.IcebergVersion()) {}

BaseManifestReader::~BaseManifestReader() = default;

void BaseManifestReader::InitializeInternal() {
  ThreadContext thread_context(scan.context);
  ExecutionContext execution_context(scan.context, thread_context, nullptr);
  TableFunctionInitInput input(scan.files.bind_data.get(), scan.GetColumnIds(),
                               std::vector<idx_t>(), nullptr);
  local_state = scan.files.function.init_local(execution_context, input,
                                               scan.global_state.get());

  scan.InitializeChunk(chunk);
  initialized = true;
}

void BaseManifestReader::ScanInternal() {
  if (!initialized) {
    InitializeInternal();
  }
  if (finished) {
    return;
  }
  TableFunctionInput function_input(scan.files.bind_data.get(),
                                    local_state.get(), scan.global_state.get());
  chunk.Reset();
  scan.files.function.function(scan.context, function_input, chunk);
  if (chunk.size() == 0) {
    finished = true;
  }
}

bool BaseManifestReader::Finished() const { return initialized && finished; }

}  // namespace duckdb
