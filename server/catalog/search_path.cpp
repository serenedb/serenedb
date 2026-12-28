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

#include "server/catalog/search_path.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <span>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/parser/sql_utils.hpp"

namespace sdb::catalog {
namespace {

PathEntry EntryOf(std::span<const duckdb::Identifier> parts) {
  PathEntry entry{.schema = std::string{parts.back()}};
  if (parts.size() == 2) {
    entry.place = std::string{parts.front()};
  } else if (entry.schema == kUserSchema) {
    entry.type = PathEntry::Type::User;
  } else if (entry.schema == kTemporarySchema) {
    entry.type = PathEntry::Type::Temporary;
  }
  return entry;
}

std::string FirstPart(std::string_view name) {
  return !name.empty() && absl::c_all_of(name, absl::ascii_isdigit)
           ? std::string{name}
           : pg::QuoteIdentifier(name);
}

}  // namespace

SearchPath ParseSearchPath(std::string_view text) {
  SearchPath path;
  if (absl::StripAsciiWhitespace(text).empty()) {
    return path;
  }
  duckdb::idx_t pos = 0;
  while (true) {
    const auto parts = duckdb::QualifiedName::SplitParts(text, pos, ',');
    if (!parts || parts->size() > 2) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("invalid value for parameter \"search_path\": \"", text, "\""),
        ERR_DETAIL("List syntax is invalid."));
    }
    path.entries.push_back(EntryOf(*parts));
    if (pos == text.size()) {
      return path;
    }
    ++pos;
  }
}

std::string ToString(const SearchPath& path) {
  return absl::StrJoin(
    path.entries, ", ", [](std::string* out, const PathEntry& entry) {
      if (entry.place.empty()) {
        absl::StrAppend(out, FirstPart(entry.schema));
      } else {
        absl::StrAppend(out, FirstPart(entry.place), ".",
                        duckdb::SQLIdentifier::ToString(entry.schema));
      }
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
