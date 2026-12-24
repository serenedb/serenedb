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

#include <utility>

#include "catalog/object.h"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/query_location.hpp"
#include "iresearch/utils/pg/sql_exception.hpp"

namespace duckdb {

[[noreturn]] void ThrowInBody(const irs::SqlException& error,
                              const sdb::catalog::Object& body);
[[noreturn]] void ThrowInBody(const Exception& error,
                              const sdb::catalog::Object& body);
[[noreturn]] void ThrowAt(const irs::SqlException& error,
                          QueryLocation location);
[[noreturn]] void ThrowAt(const Exception& error, QueryLocation location);

template<typename Bind>
decltype(auto) InBody(const sdb::catalog::Object& body, Bind&& bind) {
  try {
    return std::forward<Bind>(bind)();
  } catch (const irs::SqlException& error) {
    ThrowInBody(error, body);
  } catch (const Exception& error) {
    ThrowInBody(error, body);
  }
}

template<typename Bind>
decltype(auto) WithLocation(QueryLocation location, Bind&& bind) {
  try {
    return std::forward<Bind>(bind)();
  } catch (const irs::SqlException& error) {
    ThrowAt(error, location);
  } catch (const Exception& error) {
    ThrowAt(error, location);
  }
}

}  // namespace duckdb
