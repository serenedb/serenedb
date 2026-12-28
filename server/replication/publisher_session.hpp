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

#include <absl/functional/function_ref.h>

#include <string>
#include <string_view>

#include "iresearch/utils/error/sql_error.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/version.hpp"
#include "server/network/pg/client.hpp"
#include "server/network/pg/conninfo.hpp"

namespace sdb::replication {

bool ConnectPublisher(irs::pg::Connection& connection,
                      const irs::pg::ConnInfo& conninfo,
                      std::string_view application_name, bool require_password);

struct PublisherResult {
  bool connected = false;
  bool ok = false;
  int server_version = 0;
  irs::pg::SqlErrorData error;
};

PublisherResult CallPublisher(
  const duckdb::ClientContext& context, const irs::pg::ConnInfo& conninfo,
  std::string_view application_name, bool require_password,
  absl::FunctionRef<bool(irs::pg::Connection&)> body);

struct Publisher {
  irs::pg::ConnInfo connection;
  bool require_password = false;
};

Publisher PublisherOf(const catalog::CatalogVersion& stored,
                      const catalog::Object& subscription);

}  // namespace sdb::replication
