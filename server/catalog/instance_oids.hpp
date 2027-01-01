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

#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "server/catalog/oid.hpp"

namespace sdb::catalog {

class InstanceOids final {
 public:
  InstanceOids() = default;
  ~InstanceOids();
  InstanceOids(const InstanceOids&) = delete;
  InstanceOids& operator=(const InstanceOids&) = delete;

  Oid Next();
  void Set(Oid theirs, Oid ours) { _ours.insert_or_assign(theirs, ours); }
  Oid Give(Oid theirs);
  Oid Find(Oid theirs) const noexcept;

 private:
  irs::containers::FlatHashMap<Oid, Oid> _ours;
  std::vector<Oid> _blocks;
  Oid _next = 0;
};

}  // namespace sdb::catalog
