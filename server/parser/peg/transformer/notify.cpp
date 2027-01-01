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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/peg/transformer/transformer.hpp"

namespace duckdb {

// notify.gram -- LISTEN / NOTIFY / UNLISTEN are PostgreSQL pub/sub commands.
// SereneDB has no notification engine yet, so they parse cleanly (to give a
// clear error instead of a confusing "syntax error at or near") and the
// transform throws.
std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformListenStatement(
  PEGTransformer& transformer, ParseResult& parse_result) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("LISTEN is not supported by SereneDB yet"));
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformNotifyStatement(
  PEGTransformer& transformer, ParseResult& parse_result) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("NOTIFY is not supported by SereneDB yet"));
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformUnlistenStatement(
  PEGTransformer& transformer, ParseResult& parse_result) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("UNLISTEN is not supported by SereneDB yet"));
}

}  // namespace duckdb
