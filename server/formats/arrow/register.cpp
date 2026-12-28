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

#include "server/formats/arrow/scanner/kv_metadata.hpp"
#include "server/formats/arrow/scanner/read_arrow.hpp"
#include "server/formats/arrow/scanner/scan_arrow_ipc.hpp"
#include "server/formats/arrow/writer/to_arrow_ipc.hpp"
#include "server/formats/arrow/writer/write_arrow_stream.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/builtin/modules.hpp"

namespace duckdb {

void RegisterArrow(BuiltinFunctions& loader) {
  ext_arrow::RegisterReadArrowStream(loader);
  ext_arrow::RegisterArrowKvMetadata(loader);
  ext_arrow::RegisterArrowStreamCopyFunction(loader);
  ext_arrow::ScanArrowIPC::RegisterReadArrowStream(loader);
  ext_arrow::ToArrowIPCFunction::RegisterToIPCFunction(loader);
}

}  // namespace duckdb
