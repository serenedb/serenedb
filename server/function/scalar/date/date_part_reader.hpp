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

#include "iresearch/types/date_part_specifier.hpp"
#include "iresearch/types/string_type.hpp"
#include "server/planner/expression/constant.hpp"

namespace duckdb {

//! The part that a constant names
inline bool TryGetConstantPart(const Expression& expr,
                               DatePartSpecifier& part) {
  const auto* name = BoundConstantExpression::TryGetText(expr);
  return name && TryGetDatePartSpecifier(*name, part);
}

class DatePartReader {
 public:
  DatePartSpecifier Read(string_t name) {
    if (part == DatePartSpecifier::INVALID || name != last_name) {
      part = GetDatePartSpecifier(name.AsView());
      last_name = name;
    }
    return part;
  }

 private:
  string_t last_name;
  DatePartSpecifier part = DatePartSpecifier::INVALID;
};

}  // namespace duckdb
