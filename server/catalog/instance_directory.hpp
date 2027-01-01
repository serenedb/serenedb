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

#include <memory>
#include <string>
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "server/app/lockfile.hpp"
#include "server/catalog/instance_oids.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/version.hpp"

namespace sdb::catalog {

using NewOids = irs::containers::FlatHashMap<Oid, Oid>;

void AddNewOids(const Object& object, NewOids& numbers,
                absl::FunctionRef<Oid()> next);

class InstanceDirectory final {
 public:
  InstanceDirectory(duckdb::ClientContext& context, const std::string& path,
                    std::string_view database, const Header& server);

  const VersionPtr& Version() const noexcept { return _version; }

 private:
  FileLock _lock;
  std::shared_ptr<InstanceOids> _oids = std::make_shared<InstanceOids>();
  VersionPtr _version;
};

}  // namespace sdb::catalog
