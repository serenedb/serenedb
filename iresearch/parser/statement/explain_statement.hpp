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

#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include "iresearch/main/profiler/profiler_print_format.hpp"
#include "iresearch/parser/statement/statement_of.hpp"

namespace duckdb {

enum class ExplainType : uint8_t {
  EXPLAIN_STANDARD,
  EXPLAIN_ANALYZE,
  EXPLAIN_SQL,
};

class ExplainStatement final
  : public StatementOf<ExplainStatement, StatementType::EXPLAIN_STATEMENT> {
 public:
  explicit ExplainStatement(
    std::unique_ptr<SQLStatement> stmt,
    ExplainType explain_type = ExplainType::EXPLAIN_STANDARD,
    ProfilerPrintFormat format = ProfilerPrintFormat::Default())
    : stmt{std::move(stmt)},
      explain_type{explain_type},
      format{std::move(format)} {}
  ExplainStatement(const ExplainStatement& other)
    : StatementOf{other},
      stmt{other.stmt->Copy()},
      explain_type{other.explain_type},
      allow_unsupported_sql{other.allow_unsupported_sql},
      format{other.format} {}

  std::string OptionsToString() const;
  std::string ToString() const final;

  std::unique_ptr<SQLStatement> stmt;
  ExplainType explain_type;
  bool allow_unsupported_sql = false;
  ProfilerPrintFormat format;
};

}  // namespace duckdb
