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
#include <span>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"

namespace duckdb {

struct FieldID;

struct ChildFieldIDs {
  ChildFieldIDs();
  ChildFieldIDs Copy() const;
  optional_ptr<const FieldID> Find(const Identifier& name) const;
  std::unique_ptr<identifier_map_t<FieldID>> ids;
};

struct FieldID {
 public:
  static constexpr const auto DUCKDB_FIELD_ID = "__duckdb_field_id";
  static constexpr const auto DUCKDB_NULLABLE = "__duckdb_nullable";

  FieldID() : set(false) {}
  explicit FieldID(int32_t field_id_p, bool nullable_p = true)
    : set(true), nullable(nullable_p), field_id(field_id_p) {}
  FieldID Copy() const;
  bool set;
  bool nullable = true;
  int32_t field_id = 0;
  ChildFieldIDs child_field_ids;

 public:
  static ChildFieldIDs Parse(const Value& input,
                             std::span<const Identifier> names,
                             std::span<const LogicalType> types,
                             const char* element = "element");
};

}  // namespace duckdb
