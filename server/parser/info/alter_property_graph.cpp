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

#include "server/parser/info/alter_property_graph.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <magic_enum/magic_enum.hpp>
#include <string_view>

#include "iresearch/types/name/quoting.hpp"

namespace duckdb {

std::string AlterPropertyGraphInfo::ToString() const {
  auto result = absl::StrCat("ALTER ", target.ToString());
  const std::string_view behavior = cascade ? " CASCADE" : "";
  const auto element_head = [&] {
    return absl::StrCat(" ALTER ", magic_enum::enum_name(element_kind),
                        " TABLE ", SQLIdentifier::ToString(element));
  };
  switch (action) {
    case AlterPropertyGraphAction::ADD_ELEMENTS:
      for (const auto kind :
           magic_enum::enum_values<PropertyGraphElementKind>()) {
        if (const auto added = ElementsOfKind(elements, kind); !added.empty()) {
          absl::StrAppend(
            &result, " ADD ", magic_enum::enum_name(kind), " TABLES (",
            absl::StrJoin(added, ", ", AppendPropertyGraphElement), ")");
        }
      }
      break;
    case AlterPropertyGraphAction::DROP_ELEMENTS:
      absl::StrAppend(
        &result, " DROP ", magic_enum::enum_name(element_kind), " TABLES (",
        absl::StrJoin(names, ", ", SQLIdentifierFormatter{}), ")", behavior);
      break;
    case AlterPropertyGraphAction::ADD_LABELS:
      absl::StrAppend(&result, element_head());
      for (const auto& added : labels) {
        absl::StrAppend(&result, " ADD LABEL ",
                        SQLIdentifier::ToString(added.name));
        AppendPropertyGraphProperties(result, added);
      }
      break;
    case AlterPropertyGraphAction::DROP_LABEL:
      absl::StrAppend(&result, element_head(), " DROP LABEL ",
                      SQLIdentifier::ToString(label), behavior);
      break;
    case AlterPropertyGraphAction::ADD_PROPERTIES:
      absl::StrAppend(&result, element_head(), " ALTER LABEL ",
                      SQLIdentifier::ToString(label), " ADD");
      AppendPropertyGraphProperties(
        result, {.all_columns = false, .properties = properties});
      break;
    case AlterPropertyGraphAction::DROP_PROPERTIES:
      absl::StrAppend(&result, element_head(), " ALTER LABEL ",
                      SQLIdentifier::ToString(label), " DROP PROPERTIES (",
                      absl::StrJoin(names, ", ", SQLIdentifierFormatter{}), ")",
                      behavior);
      break;
  }
  absl::StrAppend(&result, ";");
  return result;
}

}  // namespace duckdb
