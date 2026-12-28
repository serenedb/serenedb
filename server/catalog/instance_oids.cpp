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

#include "server/catalog/instance_oids.hpp"

#include "server/catalog/transactions.hpp"

namespace sdb::catalog {

InstanceOids::~InstanceOids() {
  Transactions::Get().ReturnSessionOids(_blocks);
}

Oid InstanceOids::Next() {
  if (_next % kSessionOidBlock == 0) {
    _next = _blocks.emplace_back(Transactions::Get().TakeSessionOids());
  }
  return _next++;
}

Oid InstanceOids::Give(Oid theirs) {
  if (IsBuiltin(theirs) || IsSession(theirs)) {
    return theirs;
  }
  const auto [it, added] = _ours.try_emplace(theirs);
  if (added) {
    it->second = Next();
  }
  return it->second;
}

Oid InstanceOids::Find(Oid theirs) const noexcept {
  if (IsBuiltin(theirs)) {
    return theirs;
  }
  const auto it = _ours.find(theirs);
  return it == _ours.end() ? 0 : it->second;
}

}  // namespace sdb::catalog
