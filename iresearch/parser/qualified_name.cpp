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

#include "iresearch/parser/qualified_name.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "catalog/search_path.h"
#include "iresearch/common/string_util.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

[[noreturn]] void ThrowTooManyParts(const std::vector<Identifier>& parts) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_SYNTAX_ERROR),
    ERR_MSG("improper qualified name (too many dotted names): ",
            absl::StrJoin(parts, ".", SQLIdentifierFormatter{})));
}

size_t PrefixParts(const std::vector<Identifier>& parts) {
  size_t prefix = 0;
  while (prefix + 1 < parts.size() &&
         parts[prefix] == sdb::catalog::kTemporarySchema) {
    ++prefix;
  }
  return prefix;
}

}  // namespace

QualifiedName QualifiedName::FromParts(std::vector<Identifier> parts) {
  SDB_ASSERT(!parts.empty());
  const auto prefix = PrefixParts(parts);
  const auto count = parts.size() - prefix;
  if (count > 3) {
    ThrowTooManyParts(parts);
  }
  QualifiedName result;
  result.temporary = prefix != 0;
  result.name = std::move(parts.back());
  if (count > 1) {
    result.schema = std::move(parts[parts.size() - 2]);
  }
  if (count > 2) {
    result.place = std::move(parts[prefix]);
  }
  return result;
}

QualifiedName QualifiedName::SchemaFromParts(std::vector<Identifier> parts) {
  SDB_ASSERT(!parts.empty());
  const auto prefix = PrefixParts(parts);
  const auto count = parts.size() - prefix;
  if (count > 2) {
    ThrowTooManyParts(parts);
  }
  QualifiedName result;
  result.temporary = prefix != 0;
  result.name = std::move(parts.back());
  if (count > 1) {
    result.place = std::move(parts[prefix]);
  }
  return result;
}

std::optional<std::vector<Identifier>> QualifiedName::SplitParts(
  std::string_view text) {
  std::vector<Identifier> parts;
  idx_t pos = 0;
  const auto skip_spaces = [&] {
    while (pos < text.size() && absl::ascii_isspace(text[pos])) {
      ++pos;
    }
  };
  while (true) {
    skip_spaces();
    std::string part;
    if (pos < text.size() && text[pos] == '"') {
      if (!StringUtil::TryParseQuotedString(text, pos, part) || part.empty()) {
        return std::nullopt;
      }
    } else {
      const auto start = pos;
      while (pos < text.size() && text[pos] != '.' && text[pos] != '"' &&
             !absl::ascii_isspace(text[pos])) {
        ++pos;
      }
      if (start == pos) {
        return std::nullopt;
      }
      part = absl::AsciiStrToLower(text.substr(start, pos - start));
    }
    parts.emplace_back(std::move(part));
    skip_spaces();
    if (pos == text.size()) {
      return parts;
    }
    if (text[pos] != '.') {
      return std::nullopt;
    }
    ++pos;
  }
}

std::optional<QualifiedName> QualifiedName::TryParse(std::string_view text) {
  auto parts = SplitParts(text);
  if (!parts) {
    return std::nullopt;
  }
  return FromParts(std::move(*parts));
}

QualifiedName QualifiedName::Parse(std::string_view text) {
  auto result = TryParse(text);
  if (!result) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_NAME),
                    ERR_MSG("invalid name syntax"));
  }
  return std::move(*result);
}

bool QualifiedName::EndsWith(const QualifiedName& written) const noexcept {
  return name == written.name &&
         (written.schema.empty() || schema == written.schema) &&
         (written.place.empty() || place == written.place) &&
         (!written.temporary || temporary);
}

std::vector<Identifier> QualifiedName::Parts() const {
  std::vector<Identifier> parts;
  parts.reserve(4);
  if (temporary) {
    parts.emplace_back(sdb::catalog::kTemporarySchema);
  }
  if (!place.empty()) {
    parts.push_back(place);
  }
  if (!schema.empty()) {
    parts.push_back(schema);
  }
  if (!name.empty()) {
    parts.push_back(name);
  }
  return parts;
}

std::string QualifiedName::ToString() const {
  std::string result;
  const auto append = [&](std::string_view part) {
    if (!part.empty()) {
      absl::StrAppend(&result, result.empty() ? "" : ".",
                      SQLIdentifier::ToString(part));
    }
  };
  if (temporary) {
    append(sdb::catalog::kTemporarySchema);
  }
  append(place.GetIdentifierName());
  append(schema.GetIdentifierName());
  append(name.GetIdentifierName());
  return result;
}

QualifiedColumnName QualifiedColumnName::FromParts(
  std::vector<Identifier> parts) {
  SDB_ASSERT(!parts.empty());
  QualifiedColumnName result{std::move(parts.back())};
  parts.pop_back();
  if (!parts.empty()) {
    result.table = QualifiedName::FromParts(std::move(parts));
  }
  return result;
}

std::string QualifiedColumnName::ToString() const {
  return absl::StrCat(table.ToString(), table.empty() ? "" : ".",
                      SQLIdentifier::ToString(column));
}

}  // namespace duckdb
