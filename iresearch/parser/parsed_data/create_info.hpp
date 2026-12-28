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

#include <absl/container/btree_map.h>

#include <functional>
#include <memory>
#include <string>
#include <string_view>

#include "catalog/definition.hpp"
#include "catalog/kind.hpp"
#include "iresearch/common/enums/on_create_conflict.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/utils/assert.hpp"

namespace duckdb {

using ParsedOptions =
  absl::btree_map<std::string, std::shared_ptr<const ParsedExpression>,
                  std::less<>>;

std::string ToString(const ParsedOptions& options);
std::string ToString(const sdb::catalog::Options& options);

struct CreateInfo {
  explicit CreateInfo(sdb::catalog::Kind kind) noexcept : kind{kind} {}
  virtual ~CreateInfo() = default;

  virtual std::unique_ptr<CreateInfo> Copy() const = 0;
  virtual std::string ToString() const = 0;

  std::string Head(std::string_view noun) const;

  template<typename Info>
  Info& Cast() {
    SDB_ASSERT(kind == Info::kKind);
    return static_cast<Info&>(*this);
  }
  template<typename Info>
  const Info& Cast() const {
    SDB_ASSERT(kind == Info::kKind);
    return static_cast<const Info&>(*this);
  }

  sdb::catalog::Kind kind;
  OnCreateConflict on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
  bool temporary = false;
  QualifiedName name;
};

template<typename Info, sdb::catalog::Kind K>
struct CreateInfoOf : CreateInfo {
  static constexpr auto kKind = K;

  CreateInfoOf() noexcept : CreateInfo{K} {}

  std::unique_ptr<CreateInfo> Copy() const final {
    return std::make_unique<Info>(static_cast<const Info&>(*this));
  }
};

}  // namespace duckdb
