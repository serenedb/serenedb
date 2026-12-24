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

#include "connector/functions/functions.h"

#include "connector/duckdb_pg_binary_copy.h"
#include "connector/duckdb_pg_text_copy.h"
#include "connector/duckdb_reindex_function.h"
#include "connector/functions/ai/ai.h"
#include "connector/functions/array.h"
#include "connector/functions/backup.h"
#include "connector/functions/encode_key.h"
#include "connector/functions/es.h"
#include "connector/functions/formatting.h"
#include "connector/functions/hash.h"
#include "connector/functions/jobs.h"
#include "connector/functions/json.h"
#include "connector/functions/markdown_render.h"
#include "connector/functions/math.h"
#include "connector/functions/metrics.h"
#include "connector/functions/otel.h"
#include "connector/functions/search.h"
#include "connector/functions/stack_trace.h"
#include "connector/functions/string.h"
#include "connector/scan/scan_function.h"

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
  RegisterStackTraceFunction(loader);
  RegisterPgBinaryCopyFunction(loader);
  RegisterPgTextCopyFunctions(loader);
  RegisterIResearchScanFunction(loader);
  RegisterReindexFunction(loader);
}

}  // namespace sdb::connector
