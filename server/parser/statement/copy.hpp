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

#include "server/parser/info/copy.hpp"
#include "server/parser/statement/statement_of.hpp"

namespace sdb::catalog {

struct CopyFormatDefinition;
}

namespace duckdb {

enum class CopyToType : uint8_t {
  COPY_TO_FILE,
  EXPORT_DATABASE,
};

class CopyStatement final
  : public StatementOf<CopyStatement, StatementType::COPY_STATEMENT> {
 public:
  CopyStatement() : info{std::make_unique<CopyInfo>()} {}
  CopyStatement(const CopyStatement& other)
    : StatementOf{other},
      info{other.info->Copy()},
      stdin_format{other.stdin_format} {}

  std::string ToString() const final { return info->ToString(); }

  std::unique_ptr<CopyInfo> info;
  std::shared_ptr<const sdb::catalog::CopyFormatDefinition> stdin_format;
};

}  // namespace duckdb
