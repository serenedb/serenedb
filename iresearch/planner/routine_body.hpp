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

#include <atomic>
#include <memory>

#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/query_node.hpp"

namespace sdb::catalog {

struct FunctionDefinition;
struct Object;

}  // namespace sdb::catalog
namespace duckdb {

class Deserializer;
class Serializer;

struct RoutineBody {
  explicit RoutineBody(const sdb::catalog::FunctionDefinition& definition);

  static const RoutineBody& Of(const sdb::catalog::Object& function);

  std::unique_ptr<ParsedExpression> expression;
  std::unique_ptr<QueryNode> query;
  bool from_query = false;
};

class RoutineSlot final {
 public:
  RoutineSlot() = default;
  RoutineSlot(const RoutineSlot&) noexcept {}
  RoutineSlot& operator=(const RoutineSlot& other);
  ~RoutineSlot();

  const RoutineBody& Of(
    const sdb::catalog::FunctionDefinition& definition) const;

  bool operator==(const RoutineSlot&) const noexcept { return true; }
  void Serialize(Serializer&) const {}
  static RoutineSlot Deserialize(Deserializer&) { return {}; }

 private:
  mutable std::atomic<const RoutineBody*> _body{nullptr};
};

}  // namespace duckdb
