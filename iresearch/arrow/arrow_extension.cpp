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

#include "iresearch/arrow/table_function/arrow_kv_metadata.hpp"
#include "iresearch/arrow/table_function/read_arrow.hpp"
#include "iresearch/arrow/table_function/scan_arrow_ipc.hpp"
#include "iresearch/arrow/write_arrow_stream.hpp"
#include "iresearch/arrow/writer/to_arrow_ipc.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/main/builtins.hpp"

namespace duckdb {

void RegisterArrow(BuiltinFunctions& loader) {
  ext_arrow::RegisterReadArrowStream(loader);
  ext_arrow::RegisterArrowKvMetadata(loader);
  ext_arrow::RegisterArrowStreamCopyFunction(loader);
  ext_arrow::ScanArrowIPC::RegisterReadArrowStream(loader);
  ext_arrow::ToArrowIPCFunction::RegisterToIPCFunction(loader);
}

}  // namespace duckdb
