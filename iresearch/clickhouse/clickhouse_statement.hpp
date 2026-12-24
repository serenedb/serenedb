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

#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/sql_statement.hpp>
#include <memory>
#include <string>

#include "catalog/object.h"
#include "catalog/source.h"

namespace sdb::remote {

std::string ClickHouseStatement(duckdb::ClientContext& context,
                                const catalog::Object& server,
                                const duckdb::SQLStatement& statement,
                                const catalog::RemotePath& target,
                                const catalog::RemoteObject* object);
std::shared_ptr<catalog::RemoteObject> PlannedClickHouseTable(
  const duckdb::SQLStatement& create, const catalog::RemotePath& target);

}  // namespace sdb::remote
