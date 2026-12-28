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

#include <absl/algorithm/container.h>

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/privileges.hpp"

namespace sdb::catalog {

struct Grant {
  Oid role = kPublic;
  Oid grantor = 0;
  AclMode rights = AclMode::NoRights;
  AclMode options = AclMode::NoRights;

  bool operator==(const Grant&) const = default;
};

struct Part {
  Oid oid = 0;
  std::string comment;
  std::vector<Grant> grants;

  bool operator==(const Part&) const = default;
};

struct Header {
  Oid oid = 0;
  Oid parent = 0;
  Oid owner = 0;
  Kind kind = Kind::None;
  bool grants_given = false;
  std::string name;
  std::string comment;
  std::vector<Grant> grants;
  std::vector<Part> parts;

  bool operator==(const Header&) const = default;
};

inline bool IsOfInstance(const Header& header) noexcept {
  return header.parent == 0 && !IsSession(header.oid);
}

struct PartLess {
  bool operator()(const Part& a, const Part& b) const noexcept {
    return a.oid < b.oid;
  }
  bool operator()(const Part& part, Oid oid) const noexcept {
    return part.oid < oid;
  }
};

inline const Part* FindPart(const Header& header, Oid oid) noexcept {
  const auto it = absl::c_lower_bound(header.parts, oid, PartLess{});
  return it != header.parts.end() && it->oid == oid ? &*it : nullptr;
}

inline Part& PartOf(Header& header, Oid oid) {
  const auto it = absl::c_lower_bound(header.parts, oid, PartLess{});
  return it != header.parts.end() && it->oid == oid
           ? *it
           : *header.parts.emplace(it, oid);
}

struct Definition {};

class Running {
 public:
  virtual ~Running() = default;

  virtual void Start() {}
  virtual void Changed() {}
  virtual void Dropped() noexcept {}
};

struct Object {
  Header header;
  std::shared_ptr<const Definition> definition;
  std::shared_ptr<Running> running;

  template<typename D>
  const D& As() const {
    SDB_ASSERT(header.kind == D::kKind);
    return static_cast<const D&>(*definition);
  }

  template<typename D>
  const D* If() const {
    return header.kind == D::kKind ? &static_cast<const D&>(*definition)
                                   : nullptr;
  }

  template<typename R>
  R& RunningAs() const {
    SDB_ASSERT(running);
    return static_cast<R&>(*running);
  }
};

using ObjectPtr = std::shared_ptr<const Object>;

}  // namespace sdb::catalog
