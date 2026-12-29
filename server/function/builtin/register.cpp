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

#include "server/function/builtin/register.hpp"

#include "server/catalog/pg_catalog/functions/backup.hpp"
#include "server/catalog/sdb/functions/jobs.hpp"
#include "server/catalog/sdb/functions/stack_trace.hpp"
#include "server/catalog/sdb/functions/subscriptions.hpp"
#include "server/execution/index/reindex.hpp"
#include "server/execution/index_scan/function.hpp"
#include "server/formats/binary/copy.hpp"
#include "server/formats/csv/copy.hpp"
#include "server/function/aggregate/otel.hpp"
#include "server/function/ai/ai.hpp"
#include "server/function/scalar/generic/encode_key.hpp"
#include "server/function/scalar/generic/hash_city64.hpp"
#include "server/function/scalar/json/pg_json.hpp"
#include "server/function/scalar/list/pg_array.hpp"
#include "server/function/scalar/markdown/render.hpp"
#include "server/function/scalar/math/pg_math.hpp"
#include "server/function/scalar/string/pg_formatting.hpp"
#include "server/function/scalar/string/pg_string.hpp"
#include "server/function/search/search.hpp"
#include "server/function/table/es.hpp"
#include "server/function/table/otel.hpp"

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
  RegisterSubscriptionErrorFunctions(loader);
  RegisterStackTraceFunction(loader);
  RegisterPgBinaryCopyFunction(loader);
  RegisterPgTextCopyFunctions(loader);
  RegisterIResearchScanFunction(loader);
  RegisterReindexFunction(loader);
}

}  // namespace sdb::connector
