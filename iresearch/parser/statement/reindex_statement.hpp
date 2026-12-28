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

#pragma once

#include <absl/strings/str_cat.h>

#include <string>
#include <utility>

#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/parser/reference.hpp"
#include "iresearch/parser/statement/statement_of.hpp"

namespace duckdb {

class ReindexStatement final
  : public StatementOf<ReindexStatement, StatementType::REINDEX_STATEMENT> {
 public:
  ReindexStatement(QualifiedName name, bool concurrently, bool of_table = false)
    : name{std::move(name)}, concurrently{concurrently}, of_table{of_table} {}

  std::string ToString() const final {
    return absl::StrCat("REINDEX ", of_table ? "TABLE " : "INDEX ",
                        concurrently ? "CONCURRENTLY " : "", name.ToString(),
                        ";");
  }

  QualifiedName name;
  Reference reference;
  bool concurrently;
  bool of_table;
};

}  // namespace duckdb
