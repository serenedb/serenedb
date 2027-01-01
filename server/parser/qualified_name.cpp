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

#include "server/parser/qualified_name.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/catalog/search_path.hpp"
#include "server/catalog/static_strings.hpp"

namespace duckdb {
namespace {

size_t PrefixOf(std::span<const Identifier> parts, size_t most) {
  SDB_ASSERT(!parts.empty());
  size_t prefix = 0;
  while (prefix + 1 < parts.size() &&
         parts[prefix] == sdb::catalog::kTemporarySchema) {
    ++prefix;
  }
  if (parts.size() - prefix > most) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("improper qualified name (too many dotted names): ",
              absl::StrJoin(parts, ".", SQLIdentifierFormatter{})));
  }
  return prefix;
}

}  // namespace

QualifiedNameView::QualifiedNameView(std::span<const Identifier> parts) {
  const auto prefix = PrefixOf(parts, 3);
  const auto count = parts.size() - prefix;
  temporary = prefix != 0;
  name = parts.back();
  if (count > 1) {
    schema = parts[parts.size() - 2];
  }
  if (count > 2) {
    place = parts[prefix];
  }
}

std::string QualifiedNameView::ToString() const {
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
  append(place);
  append(schema);
  append(name);
  return result;
}

QualifiedName QualifiedName::FromParts(std::vector<Identifier> parts) {
  const auto prefix = PrefixOf(parts, 3);
  const auto count = parts.size() - prefix;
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
  const auto prefix = PrefixOf(parts, 2);
  const auto count = parts.size() - prefix;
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
  idx_t pos = 0;
  return SplitParts(text, pos, '\0');
}

std::optional<std::vector<Identifier>> QualifiedName::SplitParts(
  std::string_view text, idx_t& pos, char end) {
  std::vector<Identifier> parts;
  const auto skip_spaces = [&] {
    while (pos < text.size() && absl::ascii_isspace(text[pos])) {
      ++pos;
    }
  };
  while (true) {
    skip_spaces();
    std::string part;
    if (pos < text.size() && text[pos] == '"') {
      if (!StringUtil::TryParseQuotedString(text, pos, part)) {
        return std::nullopt;
      }
    } else {
      const auto start = pos;
      while (pos < text.size() && text[pos] != '.' && text[pos] != end &&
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
    if (pos == text.size() || text[pos] == end) {
      return parts;
    }
    if (text[pos] != '.' || parts.back().empty()) {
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

bool QualifiedName::EndsWith(const QualifiedNameView& written) const noexcept {
  return name == written.name &&
         (written.schema.empty() || schema == written.schema) &&
         (written.place.empty() || place == written.place) &&
         (!written.temporary || temporary);
}

std::string QualifiedName::ToBuiltinString() const {
  return schema.empty() || schema == irs::StaticStrings::kPgCatalogSchema
           ? SQLIdentifier::ToString(name)
           : QualifiedName{schema, name}.ToString();
}

size_t EndOfName(std::string_view text) noexcept {
  size_t pos = 0;
  while (pos < text.size()) {
    if (text[pos] == '"') {
      const auto end = text.find('"', pos + 1);
      if (end == std::string_view::npos) {
        return text.size();
      }
      pos = end + 1;
    } else if (absl::ascii_isalnum(text[pos]) || text[pos] == '_' ||
               text[pos] == '$' || text[pos] == '.' ||
               !absl::ascii_isascii(text[pos])) {
      ++pos;
    } else {
      break;
    }
  }
  return pos;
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

bool EndsWithIgnoringCase(const QualifiedName& name,
                          const QualifiedNameView& written) {
  const auto is = [](std::string_view known, std::string_view part) {
    return part.empty() || absl::EqualsIgnoreCase(known, part);
  };
  return is(name.name, written.name) && is(name.schema, written.schema) &&
         is(name.place, written.place) &&
         (!written.temporary || name.temporary);
}

}  // namespace duckdb
