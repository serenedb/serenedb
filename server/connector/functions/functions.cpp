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

#include "connector/functions/functions.hpp"

#include "connector/duckdb_pg_binary_copy.hpp"
#include "connector/duckdb_pg_text_copy.hpp"
#include "connector/functions/ai/ai.hpp"
#include "connector/functions/array.hpp"
#include "connector/functions/backup.hpp"
#include "connector/functions/encode_key.hpp"
#include "connector/functions/es.hpp"
#include "connector/functions/formatting.hpp"
#include "connector/functions/hash.hpp"
#include "connector/functions/index_paths.hpp"
#include "connector/functions/jobs.hpp"
#include "connector/functions/json.hpp"
#include "connector/functions/markdown_render.hpp"
#include "connector/functions/math.hpp"
#include "connector/functions/metrics.hpp"
#include "connector/functions/otel.hpp"
#include "connector/functions/search.hpp"
#include "connector/functions/stack_trace.hpp"
#include "connector/functions/string.hpp"
#include "connector/reindex.hpp"
#include "connector/scan/scan_function.hpp"

namespace sdb::connector {

void RegisterFunctions(duckdb::BuiltinFunctions& loader) {
  RegisterPgMathFunctions(loader);
  RegisterPgFormattingFunctions(loader);
  RegisterPgStringFunctions(loader);
  RegisterPgArrayFunctions(loader);
  RegisterPgJsonFunctions(loader);
  RegisterHashFunctions(loader);
  RegisterKeyEncodingFunctions(loader);
  RegisterMarkdownRenderFunctions(loader);
  RegisterMetricsFunctions(loader);
  RegisterAIFunctions(loader);
  RegisterSearchFunctions(loader);
  RegisterEsFunctions(loader);
  RegisterOtelFunctions(loader);
  RegisterBackupFunctions(loader);
  RegisterJobFunctions(loader);
  RegisterIndexPathsFunction(loader);
  RegisterStackTraceFunction(loader);
  RegisterPgBinaryCopyFunction(loader);
  RegisterPgTextCopyFunctions(loader);
  RegisterIResearchScanFunction(loader);
  RegisterReindexFunction(loader);
}

}  // namespace sdb::connector
