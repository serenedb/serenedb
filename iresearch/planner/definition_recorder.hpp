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
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/relation.h"
#include "iresearch/common/enums/order_type.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/reference.hpp"
#include "iresearch/parser/tableref.hpp"

namespace duckdb {

class DefinitionRecorder final {
 public:
  enum class Stars : uint8_t {
    Now,
    OfToday,
  };

  explicit DefinitionRecorder(Stars stars) noexcept : _stars{stars} {}

  void Number(ParsedExpression& tree);
  void Number(QueryNode& tree);
  void Write(ParsedExpression& tree);
  void Write(QueryNode& tree);
  std::unique_ptr<ParsedExpression> TakeReplacement(uint32_t node);

  void Found(uint32_t node, const sdb::catalog::Object& object);
  void Found(uint32_t node, Reference reference, SeenRelation seen,
             std::vector<SeenColumn> columns);
  void FoundInTree(uint32_t node);
  void Mark(uint32_t node, const sdb::catalog::Object& object);
  void Uses(const sdb::catalog::Object& object);

  void Read(uint32_t node, uint32_t column);
  void ReadVirtual(uint32_t node, std::string_view name,
                   const LogicalType& type);
  void ReadAll(uint32_t node);
  void Star(uint32_t node);
  void Column(uint32_t node, sdb::catalog::Oid column, uint32_t part);

  void DotCall(uint32_t node);
  void Replace(uint32_t node, std::unique_ptr<ParsedExpression> expression);
  void Replace(uint32_t node, std::unique_ptr<TableRef> relation);
  void Order(uint32_t node, OrderType order, OrderByNullType nulls);
  void SameAs(const ParsedExpression& item, const ParsedExpression& used);

  Stars StarsMean() const noexcept { return _stars; }
  bool HasStar() const noexcept { return _has_star; }
  SeenRelation SeenOf(uint32_t node) const;
  const std::vector<sdb::catalog::Oid>& Used() const noexcept { return _used; }
  sdb::catalog::Oid SessionObject() const noexcept { return _session_object; }

  uint32_t NextNode();

 private:
  struct SortOrder {
    OrderType order;
    OrderByNullType nulls;
  };
  struct Answer {
    Reference reference;
    SeenRelation seen;
    std::vector<SeenColumn> columns;
    std::vector<bool> read;
    std::vector<SeenColumn> virtual_columns;
    std::unique_ptr<ParsedExpression> expression;
    std::unique_ptr<TableRef> relation;
    std::optional<SortOrder> order;
    sdb::catalog::Oid column = 0;
    uint32_t part = 0;
    bool in_tree = false;
    bool dot_call = false;
  };

  Answer& Of(uint32_t node);
  void WriteOrders(QueryNode& node);
  void Write(ParsedExpression& node, Answer& answer);

  std::vector<Answer> _answers;
  std::vector<sdb::catalog::Oid> _used;
  sdb::catalog::Oid _session_object = 0;
  Stars _stars;
  bool _has_star = false;
};

}  // namespace duckdb
