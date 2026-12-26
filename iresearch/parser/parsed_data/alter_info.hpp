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

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/parsed_data/object_name.hpp"
#include "iresearch/parser/role_spec.hpp"
#include "iresearch/utils/assert.hpp"

namespace duckdb {

enum class AlterType : uint8_t {
  Rename,
  SetSchema,
  SetOwner,
  Comment,
  Grant,
  DefaultPrivileges,
  Membership,
  Role,
  Settings,
  Owned,
  Table,
  Index,
  Sequence,
  Function,
  Domain,
  Job,
  Schema,
  Database,
  Server,
  Subscription,
};

struct AlterInfo {
  explicit AlterInfo(AlterType type) noexcept : type{type} {}
  virtual ~AlterInfo() = default;

  virtual std::unique_ptr<AlterInfo> Copy() const = 0;
  virtual std::string ToString() const = 0;

  template<typename Info>
  Info& Cast() {
    SDB_ASSERT(type == Info::kType);
    return static_cast<Info&>(*this);
  }
  template<typename Info>
  const Info& Cast() const {
    SDB_ASSERT(type == Info::kType);
    return static_cast<const Info&>(*this);
  }

  AlterType type;
};

template<typename Info, AlterType T>
struct AlterInfoOf : AlterInfo {
  static constexpr auto kType = T;

  AlterInfoOf() noexcept : AlterInfo{T} {}

  std::unique_ptr<AlterInfo> Copy() const final {
    return std::make_unique<Info>(static_cast<const Info&>(*this));
  }
};

struct AlterTarget {
  std::string ToString() const;

  ObjectType type = ObjectType::Table;
  bool if_exists = false;
  ObjectName object;
};

struct RenameInfo final : AlterInfoOf<RenameInfo, AlterType::Rename> {
  std::string ToString() const final;

  AlterTarget target;
  Identifier new_name;
};

struct SetSchemaInfo final : AlterInfoOf<SetSchemaInfo, AlterType::SetSchema> {
  std::string ToString() const final;

  AlterTarget target;
  Identifier schema;
};

struct SetOwnerInfo final : AlterInfoOf<SetOwnerInfo, AlterType::SetOwner> {
  std::string ToString() const final;

  AlterTarget target;
  RoleSpec owner;
};

struct CommentInfo final : AlterInfoOf<CommentInfo, AlterType::Comment> {
  std::string ToString() const final;

  AlterTarget target;
  QualifiedName table;
  Identifier column;
  Identifier constraint;
  std::string comment;
};

}  // namespace duckdb
