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

#include "iresearch/parser/tableref/showref.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::string ShowRef::ToString() const {
  const std::string_view statement = [&] -> std::string_view {
    switch (show_type) {
      case ShowType::SUMMARY:
        return "SUMMARIZE ";
      case ShowType::DESCRIBE:
        return "DESCRIBE ";
      case ShowType::SHOW:
        return "SHOW ";
      case ShowType::SHOW_FROM:
        return "SHOW TABLES FROM ";
      case ShowType::SHOW_DATABASES:
        return "SHOW DATABASES";
      case ShowType::SHOW_SCHEMAS:
        return "SHOW SCHEMAS";
      case ShowType::SHOW_TABLES:
        return "SHOW TABLES";
      case ShowType::SHOW_VARIABLES:
        return "SHOW VARIABLES";
      case ShowType::SHOW_ALL_TABLES:
        return "SHOW ALL TABLES";
    }
  }();
  if (query) {
    return absl::StrCat(statement, "(", query->ToString(), ")");
  }
  return absl::StrCat(statement, name.ToString());
}

void ShowRef::VerifyQuery(const Deserializer& deserializer) const {
  deserializer.RequirePart("query", query || (show_type != ShowType::SUMMARY &&
                                              show_type != ShowType::DESCRIBE));
}

bool ShowRef::Equals(const TableRef& other_ref) const {
  if (!TableRef::Equals(other_ref)) {
    return false;
  }
  const auto& other = downCast<ShowRef>(other_ref);
  if (static_cast<bool>(query) != static_cast<bool>(other.query) ||
      (query && !query->Equals(other.query.get()))) {
    return false;
  }
  return name == other.name && show_type == other.show_type;
}

std::unique_ptr<TableRef> ShowRef::Copy() {
  auto copy = std::make_unique<ShowRef>();
  copy->show_type = show_type;
  copy->name = name;
  copy->query = query ? query->Copy() : nullptr;
  CopyProperties(*copy);
  return copy;
}

}  // namespace duckdb
