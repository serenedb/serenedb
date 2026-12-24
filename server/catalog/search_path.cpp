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

#include "catalog/search_path.h"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <iresearch/common/sql_identifier.hpp>
#include <iresearch/parser/qualified_name.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <utility>

namespace sdb::catalog {
namespace {

PathEntry EntryOf(std::string_view written, std::string_view text) {
  auto parts = duckdb::QualifiedName::SplitParts(written);
  if (!parts || parts->size() > 2) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("invalid value for parameter \"search_path\": \"",
                            text, "\""),
                    ERR_DETAIL("List syntax is invalid."));
  }
  PathEntry entry{.schema = std::string{parts->back()}};
  if (parts->size() == 2) {
    entry.place = std::string{parts->front()};
  } else if (entry.schema == kUserSchema) {
    entry.type = PathEntry::Type::User;
  } else if (entry.schema == kTemporarySchema) {
    entry.type = PathEntry::Type::Temporary;
  }
  return entry;
}

bool NeedsQuotes(std::string_view name) noexcept {
  if (!name.empty() && absl::c_all_of(name, absl::ascii_isdigit)) {
    return false;
  }
  const auto starts = [](char c) { return absl::ascii_islower(c) || c == '_'; };
  return name.empty() || !starts(name.front()) ||
         !absl::c_all_of(
           name, [&](char c) { return starts(c) || absl::ascii_isdigit(c); });
}

void AppendName(std::string& out, std::string_view name) {
  absl::StrAppend(
    &out,
    NeedsQuotes(name) ? duckdb::SQLQuotedIdentifier::ToString(name) : name);
}

}  // namespace

SearchPath ParseSearchPath(std::string_view text) {
  SearchPath path;
  if (absl::StripAsciiWhitespace(text).empty()) {
    return path;
  }
  size_t start = 0;
  bool quoted = false;
  for (size_t pos = 0; pos != text.size(); ++pos) {
    if (text[pos] == '"') {
      quoted = !quoted;
    } else if (text[pos] == ',' && !quoted) {
      path.entries.push_back(EntryOf(text.substr(start, pos - start), text));
      start = pos + 1;
    }
  }
  path.entries.push_back(EntryOf(text.substr(start), text));
  return path;
}

std::string ToString(const SearchPath& path) {
  return absl::StrJoin(path.entries, ", ",
                       [](std::string* out, const PathEntry& entry) {
                         if (!entry.place.empty()) {
                           AppendName(*out, entry.place);
                           out->push_back('.');
                         }
                         AppendName(*out, entry.schema);
                       });
}

bool SessionObjectsFirst(const SearchPath& path) noexcept {
  const auto& entries = path.entries;
  const auto temporary = absl::c_find_if(entries, [](const PathEntry& entry) {
    return entry.type == PathEntry::Type::Temporary;
  });
  return temporary == entries.end() || temporary == entries.begin();
}

}  // namespace sdb::catalog
