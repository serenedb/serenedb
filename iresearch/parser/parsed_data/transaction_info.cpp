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

#include "iresearch/parser/parsed_data/transaction_info.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

std::string TransactionInfo::ToString() const {
  if (type != TransactionType::BEGIN_TRANSACTION) {
    return absl::StrCat(type == TransactionType::COMMIT ? "COMMIT" : "ROLLBACK",
                        chain ? " AND CHAIN;" : ";");
  }
  return absl::StrCat(start ? "START TRANSACTION" : "BEGIN", ModesToString(),
                      ";");
}

std::string TransactionInfo::ModesToString() const {
  std::string sql;
  if (isolation_level !=
      TransactionIsolationLevel::TRANSACTION_DEFAULT_ISOLATION) {
    absl::StrAppend(
      &sql, " ISOLATION LEVEL ",
      absl::AsciiStrToUpper(magic_enum::enum_name(isolation_level)));
  }
  if (modifier != TransactionModifierType::TRANSACTION_DEFAULT_MODIFIER) {
    absl::StrAppend(&sql,
                    modifier == TransactionModifierType::TRANSACTION_READ_ONLY
                      ? " READ ONLY"
                      : " READ WRITE");
  }
  if (deferrable) {
    absl::StrAppend(&sql, *deferrable ? " DEFERRABLE" : " NOT DEFERRABLE");
  }
  return sql;
}

}  // namespace duckdb
