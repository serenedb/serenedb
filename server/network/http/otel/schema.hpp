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

#include <absl/status/status.h>

#include <string>
#include <string_view>

namespace sdb::catalog {

class Session;

}  // namespace sdb::catalog

namespace sdb::otel {

// Creates `database` when it is missing, then each OpenTelemetry table that is
// missing in it, with its index, and checks that the tables match the built-in
// schema. Called at startup for every listener that serves ?api=otel without
// create_schema=false, so the first export lands in a schema that exists and
// fits.
absl::Status EnsureSchema(std::string_view database, std::string_view schema);

absl::Status CheckSchema(std::string_view database, std::string_view schema);

std::string InsertSql(std::string_view schema, std::string_view table,
                      std::string_view source);

bool IsHidden(const catalog::Session& session, std::string_view schema,
              std::string_view table);

}  // namespace sdb::otel
