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

#include <span>
#include <vector>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/rights/role_graph.hpp"

namespace sdb::catalog {

inline RoleEdge EdgeOf(const MembershipDefinition& membership) noexcept {
  return {
    .member = membership.member,
    .role = membership.role,
    .grantor = membership.grantor,
    .admin = membership.admin_option,
    .inherit = membership.inherit_option,
    .set = membership.set_option,
  };
}

class RoleWalk final {
 public:
  template<typename Next>
  std::span<const Oid> From(Oid role, Next&& next) {
    _reached.assign(1, role);
    _seen.clear();
    for (size_t i = 0; i != _reached.size(); ++i) {
      next(_reached[i], [&](Oid other) {
        if (other != role && _seen.insert(other).second) {
          _reached.push_back(other);
        }
      });
    }
    return _reached;
  }

 private:
  std::vector<Oid> _reached;
  irs::containers::FlatHashSet<Oid> _seen;
};

}  // namespace sdb::catalog
