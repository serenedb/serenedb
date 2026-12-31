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

#include <cstdint>
#include <magic_enum/magic_enum.hpp>
#include <string>
#include <utility>

#include "server/parser/qualified_name.hpp"
#include "server/parser/reference.hpp"
#include "server/parser/statement/statement_of.hpp"

namespace duckdb {

enum class ReindexScope : uint8_t {
  INDEX,
  TABLE,
  SCHEMA,
  DATABASE,
  SYSTEM,
};

class ReindexStatement final
  : public StatementOf<ReindexStatement, StatementType::REINDEX_STATEMENT> {
 public:
  ReindexStatement(ReindexScope scope, QualifiedName name,
                   bool concurrently = false)
    : scope{scope}, concurrently{concurrently}, name{std::move(name)} {}

  std::string ToString() const final {
    const auto written = name.ToString();
    return absl::StrCat("REINDEX ", magic_enum::enum_name(scope),
                        concurrently ? " CONCURRENTLY" : "",
                        written.empty() ? "" : " ", written, ";");
  }

  ReindexScope scope;
  bool concurrently;
  QualifiedName name;
  Reference reference;
};

}  // namespace duckdb
