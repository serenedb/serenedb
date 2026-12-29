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

#include <memory>
#include <string>
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "server/catalog/directory.hpp"
#include "server/catalog/instance_oids.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/version.hpp"

namespace sdb::catalog {

struct CatalogStart {
  ServerDirectory directory;
  bool default_database = true;
  bool require_existing = false;
  bool abandon_missing_files = false;
  std::string_view abandon_wal;
  LockedOwner* wal_owner = nullptr;
  LockedOwner* temp_owner = nullptr;
};

void StartCatalog(const CatalogStart& start);
void LogStop();
void HandOver();
void FinishRemovals() noexcept;

ObjectPtr MakePublicSchema(Oid oid, const Header& database);

VersionPtr ReadInstance(duckdb::ClientContext& context,
                        const ServerDirectory& directory,
                        const std::string& snapshot, const std::string& log,
                        std::string_view database,
                        const std::shared_ptr<InstanceOids>& oids);

}  // namespace sdb::catalog
