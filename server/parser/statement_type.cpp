////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/parser/statement_type.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/strip.h>

#include <magic_enum/magic_enum.hpp>

#include "server/catalog/transaction.hpp"

namespace duckdb {

std::string_view StatementTypeToString(StatementType type) {
  return absl::StripSuffix(magic_enum::enum_name(type), "_STATEMENT");
}

void StatementProperties::Writes(sdb::catalog::Oid server) {
  if (writes && *writes != server) {
    sdb::catalog::ThrowWritesTwoPlaces();
  }
  writes = server;
}

void StatementProperties::AddFiles(const StatementProperties& scan) {
  file_grants.append_range(scan.file_grants);
  for (const auto role : scan.file_roles) {
    if (!absl::c_linear_search(file_roles, role)) {
      file_roles.push_back(role);
    }
  }
  storage_locations.append_range(scan.storage_locations);
}

}  // namespace duckdb
