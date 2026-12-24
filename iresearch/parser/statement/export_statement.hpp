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

#include <memory>
#include <string>
#include <utility>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/parsed_data/copy_info.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/parser/statement/statement_of.hpp"

namespace duckdb {

class ExportStatement final
  : public StatementOf<ExportStatement, StatementType::EXPORT_STATEMENT> {
 public:
  explicit ExportStatement(std::unique_ptr<CopyInfo> copy)
    : copy{std::move(copy)} {}
  ExportStatement(const ExportStatement& other)
    : StatementOf{other},
      copy{other.copy->Copy()},
      database{other.database} {}

  std::string ToString() const final {
    return absl::StrCat("EXPORT DATABASE ", database.ToString(),
                        database.empty() ? "" : " TO ",
                        SQLString::ToString(copy->file_path),
                        copy->OptionsToString(), ";");
  }

  std::unique_ptr<CopyInfo> copy;
  QualifiedName database;
};

class ImportStatement final
  : public StatementOf<ImportStatement, StatementType::IMPORT_STATEMENT> {
 public:
  explicit ImportStatement(std::string directory)
    : directory{std::move(directory)} {}

  std::string ToString() const final {
    return absl::StrCat("IMPORT DATABASE ", SQLString::ToString(directory),
                        ";");
  }

  std::string directory;
};

}  // namespace duckdb
