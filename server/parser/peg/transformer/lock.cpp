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

#include "server/parser/statement/lock.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_join.h>

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/peg/transformer/transformer.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformLockStatement(
  PEGTransformer& transformer, const bool& table_keyword,
  std::vector<std::unique_ptr<BaseTableRef>> tables,
  const std::optional<std::string>& mode, const bool& nowait_keyword) {
  if (mode != "ACCESS SHARE") {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("LOCK TABLE IN ", mode.value_or("ACCESS EXCLUSIVE"),
              " MODE is not supported"),
      ERR_HINT("Only ACCESS SHARE is: a REPEATABLE READ transaction keeps "
               "reading the tables as they were when it began."));
  }
  auto statement = std::make_unique<LockStatement>();
  statement->relations.reserve(tables.size());
  for (const auto& table : tables) {
    statement->relations.push_back(table->GetQualifiedName());
  }
  return statement;
}

std::string PEGTransformerFactory::TransformLockMode(
  PEGTransformer& transformer, const std::vector<std::string>& words) {
  return absl::AsciiStrToUpper(absl::StrJoin(words, " "));
}

}  // namespace duckdb
