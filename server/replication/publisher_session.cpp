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

#include "server/replication/publisher_session.hpp"

#include <utility>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/catalog/definition.hpp"

namespace sdb::replication {

Publisher PublisherOf(const catalog::CatalogVersion& stored,
                      const catalog::Object& subscription) {
  const auto& definition = subscription.As<catalog::SubscriptionDefinition>();
  const auto owner = subscription.header.owner;
  const auto* rights = stored.Roles().Find(owner);
  const bool superuser = rights && rights->superuser;
  Publisher publisher{
    .connection = irs::pg::ParseConnInfo(definition.connection, superuser),
    .require_password = definition.password_required && !superuser,
  };
  if (publisher.connection.user.empty()) {
    if (const auto& role = stored.Find(owner)) {
      publisher.connection.user = role->header.name;
    }
  }
  return publisher;
}

bool ConnectPublisher(irs::pg::Connection& connection,
                      const irs::pg::ConnInfo& conninfo,
                      std::string_view application_name,
                      bool require_password) {
  return connection.Connect(
    conninfo,
    {
      .application_name = std::string{application_name},
      .replication = "database",
      .options =
        "-c datestyle=ISO -c intervalstyle=postgres -c extra_float_digits=3",
      .client_encoding = "UTF8",
      .require_password = require_password,
    });
}

PublisherResult CallPublisher(
  const duckdb::ClientContext& context, const irs::pg::ConnInfo& conninfo,
  std::string_view application_name, bool require_password,
  absl::FunctionRef<bool(irs::pg::Connection&)> body) {
  irs::pg::Connection connection;
  connection.WatchInterrupts(&context);
  const duckdb::TaskScheduler::BlockingScope blocking;
  PublisherResult result;
  result.connected =
    ConnectPublisher(connection, conninfo, application_name, require_password);
  if (result.connected) {
    result.server_version = connection.ServerVersion();
    try {
      result.ok = body(connection);
    } catch (const std::exception& ex) {
      result.error = irs::pg::ToSqlError(ex);
      return result;
    }
  }
  if (!result.ok) {
    context.InterruptCheck();
    result.error = connection.Error();
  }
  return result;
}

}  // namespace sdb::replication
