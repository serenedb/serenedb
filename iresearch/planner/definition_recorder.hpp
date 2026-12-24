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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/object.h"
#include "catalog/oid.h"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/reference.hpp"
#include "iresearch/parser/result_modifier.hpp"
#include "iresearch/parser/tableref.hpp"
#include "iresearch/parser/tableref/pivotref.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {

Reference ReferenceTo(const sdb::catalog::Object& object);

class DefinitionRecorder final {
 public:
  enum class Stars : uint8_t {
    Now,
    OfToday,
  };

  explicit DefinitionRecorder(Stars stars) : _answers(1), _stars{stars} {}

  void Number(ParsedExpression& tree);
  void Number(QueryNode& tree);
  uint32_t NextNode();

  void Found(uint32_t node, const sdb::catalog::Object& object,
             bool any_overload = false);
  void Found(uint32_t node, Reference reference, SeenRelation seen);
  void FoundInTree(uint32_t node, uint32_t rows_of = 0);
  void Mark(uint32_t node, const sdb::catalog::Object& object,
            sdb::catalog::Oid oid);
  void Uses(const sdb::catalog::Object& object);

  void Read(uint32_t node, uint32_t column);
  void ReadVirtual(uint32_t node, std::string_view name,
                   const LogicalType& type);
  void ReadAll(uint32_t node);
  void ReadNames(uint32_t node,
                 const irs::containers::FlatHashSet<std::string_view>& names);
  void Star(uint32_t node);
  void ReadsRowsOf(sdb::catalog::Oid relation) noexcept { _rows_of = relation; }
  void Row(uint32_t node, uint32_t relation);
  void Column(uint32_t node, sdb::catalog::Oid column, uint32_t fields);
  void Name(uint32_t node, uint32_t parts_after, Identifier name);
  void NameInList(uint32_t node, const QualifiedColumnName& written,
                  const Identifier& name);
  void JoinColumns(uint32_t node, std::vector<Identifier> columns);
  void InsertColumns(uint32_t node, std::vector<Identifier> columns);
  void MergeColumns(uint32_t node, std::vector<Identifier> columns,
                    std::vector<std::unique_ptr<ParsedExpression>> values);

  uint32_t DotCall(uint32_t node);
  void Arguments(uint32_t node,
                 std::vector<std::unique_ptr<ParsedExpression>> arguments);
  void Replace(uint32_t node, std::unique_ptr<ParsedExpression> columns);
  void Replace(uint32_t node, std::unique_ptr<TableRef> relation);
  void EnumValues(uint32_t node, size_t pivot,
                  std::vector<PivotColumnEntry> entries);
  void Order(uint32_t node, SortOrder order);
  void SameAs(const ParsedExpression& item, const ParsedExpression& used);

  void TakeColumnsOfRow(std::unique_ptr<ParsedExpression>& tree) const;
  void Write(ParsedExpression& tree);
  void Write(QueryNode& tree);

  bool IsAnswered(uint32_t node) const {
    return _answers[node].reference || _answers[node].in_tree;
  }
  bool HasStar() const noexcept { return _has_star; }
  SeenRelation SeenOf(uint32_t node) const;
  const std::vector<sdb::catalog::Oid>& Used() const noexcept { return _used; }
  sdb::catalog::Oid SessionObject() const noexcept { return _session_object; }

 private:
  struct PivotValues {
    size_t pivot;
    std::vector<PivotColumnEntry> entries;
  };
  struct SameNodes {
    uint32_t item;
    uint32_t used;
  };
  struct PartName {
    uint32_t parts_after;
    Identifier name;
  };
  struct Answer {
    Reference reference;
    std::string_view builtin_schema;
    SeenRelation seen;
    std::vector<bool> read;
    std::vector<SeenColumn> virtual_columns;
    std::vector<std::unique_ptr<ParsedExpression>> arguments;
    std::unique_ptr<ParsedExpression> columns;
    std::unique_ptr<TableRef> relation;
    std::vector<PivotValues> enum_values;
    std::vector<PartName> names;
    std::vector<SpelledColumn> listed;
    std::optional<std::vector<Identifier>> join_columns;
    std::optional<std::vector<Identifier>> insert_columns;
    std::optional<SortOrder> order;
    sdb::catalog::Oid column = 0;
    uint32_t fields = 0;
    uint32_t dot_call = 0;
    uint32_t rows_of = 0;
    bool in_tree = false;
  };

  void Meets(sdb::catalog::Oid oid);
  void Refer(uint32_t node, Reference reference,
             const sdb::catalog::Object& object);
  void Share();
  template<typename Tree>
  void WriteInto(Tree& tree);
  template<typename Node>
  static void TakeReference(Node& node, Answer& answer);
  void WriteNode(ParsedExpression& node);
  void WriteNode(std::unique_ptr<TableRef>& node);
  void WriteNode(QueryNode& node);
  void WriteNames(uint32_t node, std::vector<Identifier>& columns) const;
  void WriteOrders(std::vector<OrderByNode>& orders);

  std::vector<Answer> _answers;
  std::vector<SameNodes> _same;
  std::vector<sdb::catalog::Oid> _used;
  sdb::catalog::Oid _session_object = 0;
  sdb::catalog::Oid _rows_of = 0;
  Stars _stars;
  bool _has_star = false;
};

void ForgetText(ParsedExpression& tree);
void ForgetText(QueryNode& tree);

}  // namespace duckdb
