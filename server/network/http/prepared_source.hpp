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

#include <exception>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/network/http/handler.hpp"
#include "server/session/connection.hpp"
#include "server/session/prepared_statement.hpp"

namespace sdb::network {

struct CachedStatement {
  duckdb::Connection* connection = nullptr;
  duckdb::PreparedStatement* statement = nullptr;
  irs::pg::SqlErrorData error;
};

inline CachedStatement PrepareCached(RequestContext& ctx, PreparedSlotId slot,
                                     std::string_view sql) {
  CachedStatement result;
  try {
    result.connection = &ctx.Connection();
    auto& cache = ctx.PreparedSlot(slot);
    result.statement = cache.Find(sql);
    if (result.statement) {
      return result;
    }
    auto statement = result.connection->Prepare(sql);
    if (statement->HasError()) {
      result.error = statement->GetErrorObject();
    } else {
      result.statement = &cache.Insert(std::string{sql}, std::move(statement),
                                       PreparedSlotCapacity(slot));
    }
  } catch (const std::exception& error) {
    result.error = irs::pg::ToSqlError(error);
  }
  return result;
}

}  // namespace sdb::network
