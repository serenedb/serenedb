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

#include <iresearch/main/client_context.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/version.h"
#include "server/utils/lockfile.h"

namespace sdb::catalog {

using NewOids = irs::containers::FlatHashMap<Oid, Oid>;

std::vector<ObjectPtr> WithNewOids(std::span<const ObjectPtr> objects,
                                   NewOids& numbers,
                                   absl::FunctionRef<Oid()> next);

class InstanceDirectory final {
 public:
  InstanceDirectory(duckdb::ClientContext& context, const std::string& path,
                    std::string_view database, Oid place);
  ~InstanceDirectory();

  InstanceDirectory(const InstanceDirectory&) = delete;
  InstanceDirectory& operator=(const InstanceDirectory&) = delete;

  const VersionPtr& Version() const noexcept { return _version; }

 private:
  Oid NextOid();

  FileLock _lock;
  std::vector<Oid> _oid_blocks;
  Oid _next_oid = 0;
  VersionPtr _version;
};

}  // namespace sdb::catalog
