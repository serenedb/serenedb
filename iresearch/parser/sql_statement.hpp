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

#include <cstdint>
#include <memory>
#include <string>

#include "iresearch/common/enums/statement_type.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/query_location.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

class SQLStatement {
 public:
  explicit SQLStatement(StatementType type) noexcept : type{type} {}
  virtual ~SQLStatement() = default;

  virtual std::string ToString() const = 0;
  virtual std::unique_ptr<SQLStatement> Copy() const = 0;

  template<typename Statement>
  auto& Cast(this auto& self) {
    SDB_ASSERT(self.type == Statement::TYPE);
    return irs::utils::downCast<Statement>(self);
  }

  StatementType type;
  bool has_anonymous_parameters = false;
  QueryLocation stmt_location{0, 0};
  identifier_map_t<uint64_t> named_param_map;
  std::string query;

 protected:
  SQLStatement(const SQLStatement&) = default;
};

}  // namespace duckdb
