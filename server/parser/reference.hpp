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

#include <string>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/oid.hpp"

namespace duckdb {

class Deserializer;
class Serializer;

struct ObjectMark {
  sdb::catalog::Oid oid = 0;
  sdb::catalog::Kind builtin = sdb::catalog::Kind::None;

  explicit operator bool() const noexcept {
    return oid != 0 || builtin != sdb::catalog::Kind::None;
  }
  bool operator==(const ObjectMark&) const = default;

  void Serialize(Serializer& serializer) const;
  static ObjectMark Deserialize(Deserializer& deserializer);
};

struct Reference {
  sdb::catalog::Oid oid = 0;
  sdb::catalog::Kind builtin = sdb::catalog::Kind::None;
  std::vector<std::string> remote;

  explicit operator bool() const noexcept {
    return oid != 0 || builtin != sdb::catalog::Kind::None;
  }
  bool operator==(const Reference&) const = default;
  template<typename H>
  friend H AbslHashValue(H state, const Reference& value) {
    return H::combine(std::move(state), value.oid, value.builtin, value.remote);
  }

  void Serialize(Serializer& serializer) const;
  static Reference Deserialize(Deserializer& deserializer);
};

struct SeenColumn {
  std::string name;
  sdb::catalog::Oid column = 0;
  bool is_virtual = false;
  LogicalType type;

  bool operator==(const SeenColumn&) const = default;

  void Serialize(Serializer& serializer) const;
  static SeenColumn Deserialize(Deserializer& deserializer);
};

struct SeenRelation {
  std::string place;
  std::string schema;
  std::string name;
  std::vector<SeenColumn> columns;
  bool complete = false;
  sdb::catalog::Oid grouped_key = 0;

  bool operator==(const SeenRelation&) const = default;

  void Serialize(Serializer& serializer) const;
  static SeenRelation Deserialize(Deserializer& deserializer);
};

}  // namespace duckdb
