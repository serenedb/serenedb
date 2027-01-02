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

#include <string_view>
#include <utility>

#include "iresearch/utils/error/query_location.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/catalog/object.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

struct BodyName {
  BodyName(std::string_view noun, std::string_view name) noexcept
    : noun{noun}, name{name} {}
  BodyName(const sdb::catalog::Object& body) noexcept;

  std::string_view noun;
  std::string_view name;
};

[[noreturn]] void ThrowInBody(const irs::SqlError& error, BodyName body);
[[noreturn]] void ThrowAt(const irs::SqlError& error, QueryLocation location);

QueryLocation OutputLocation(const LogicalOperator& plan, size_t column);

template<typename Bind>
decltype(auto) InBody(BodyName body, Bind&& bind) {
  try {
    return std::forward<Bind>(bind)();
  } catch (const irs::SqlError& error) {
    ThrowInBody(error, body);
  }
}

template<typename Bind>
decltype(auto) WithLocation(QueryLocation location, Bind&& bind) {
  try {
    return std::forward<Bind>(bind)();
  } catch (const irs::SqlError& error) {
    ThrowAt(error, location);
  }
}

}  // namespace duckdb
