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

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_node.hpp"
#include "server/parser/reference.hpp"
#include "server/parser/result_modifier.hpp"
#include "server/parser/tableref.hpp"
#include "server/parser/tableref/pivot.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

Reference ReferenceTo(const sdb::catalog::Object& object);
Reference ReferenceTo(const sdb::catalog::NamedType& type);

struct CastText {
  uint32_t start;
  std::string text;
  LogicalType type;
};

class DefinitionRecorder final {
 public:
  DefinitionRecorder() : _answers(1) {}

  void Number(ParsedExpression& tree);
  void Number(QueryNode& tree);
  uint32_t NextNode();

  void Found(uint32_t node, const sdb::catalog::Object& object) {
    Found(node, object, ReferenceTo(object));
  }
  void Found(uint32_t node, const sdb::catalog::Object& object,
             Reference reference);
  void Found(uint32_t node, Reference reference, SeenRelation seen);
  void FoundInTree(uint32_t node, uint32_t rows_of = 0);
  void Mark(uint32_t node, const sdb::catalog::Object& object,
            sdb::catalog::Oid oid);
  void Label(uint32_t node, const sdb::catalog::Object& type);
  void Text(uint32_t node, std::string text);
  void NoteCastTexts(const Expression& bound);
  std::vector<CastText> TakeCastTexts() { return std::move(_cast_texts); }
  void Uses(const sdb::catalog::Object& object);

  void Read(uint32_t node, uint32_t column);
  void GroupedBy(uint32_t node, sdb::catalog::Oid key);
  void ReadVirtual(uint32_t node, std::string_view name,
                   const LogicalType& type);
  void Star(uint32_t node);
  void ReadsRowsOf(sdb::catalog::Oid relation) noexcept { _rows_of = relation; }
  void Row(uint32_t node, uint32_t relation, sdb::catalog::Oid type);
  void Column(uint32_t node, sdb::catalog::Oid column, uint32_t fields);
  void Field(uint32_t node, uint32_t parts_after, sdb::catalog::Oid column);
  void StarOfValue(uint32_t node, const LogicalType& row,
                   std::vector<sdb::catalog::Oid> columns);
  void Name(uint32_t node, uint32_t parts_after, Identifier name);
  void NameInList(uint32_t node, const QualifiedColumnName& written,
                  const QualifiedColumnName& found);
  void JoinColumns(uint32_t node, std::vector<Identifier> columns) {
    _answers[node].join_columns = std::move(columns);
  }
  void InsertColumns(uint32_t node, std::vector<Identifier> columns) {
    _answers[node].insert_columns = std::move(columns);
  }
  void ConflictTarget(uint32_t node,
                      std::vector<std::unique_ptr<ParsedExpression>> columns) {
    _answers[node].arguments = std::move(columns);
  }
  void MergeColumns(uint32_t node, std::vector<Identifier> columns,
                    std::vector<std::unique_ptr<ParsedExpression>> values);

  uint32_t DotCall(uint32_t node);
  void Arguments(uint32_t node,
                 std::vector<std::unique_ptr<ParsedExpression>> arguments) {
    _answers[node].arguments = std::move(arguments);
  }
  void Replace(uint32_t node, std::unique_ptr<ParsedExpression> columns) {
    _answers[node].columns = std::move(columns);
  }
  void Replace(uint32_t node, std::unique_ptr<TableRef> relation) {
    _answers[node].relation = std::move(relation);
  }
  void EnumValues(uint32_t node, size_t pivot,
                  std::vector<PivotColumnEntry> entries) {
    _answers[node].enum_values.emplace_back(pivot, std::move(entries));
  }
  void Order(uint32_t node, SortOrder order) { _answers[node].order = order; }
  void SameAs(const ParsedExpression& item, const ParsedExpression& used);

  void TakeColumnsOfRow(std::unique_ptr<ParsedExpression>& tree) const;
  void Write(ParsedExpression& tree);
  void Write(QueryNode& tree);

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
  struct RowField {
    uint32_t parts_after;
    sdb::catalog::Oid column;
  };
  struct ValueStar {
    LogicalType row;
    std::vector<sdb::catalog::Oid> columns;
  };
  struct Answer {
    Reference reference;
    optional_ptr<const sdb::catalog::Object> builtin;
    SeenRelation seen;
    std::vector<bool> read;
    std::vector<SeenColumn> virtual_columns;
    std::vector<std::unique_ptr<ParsedExpression>> arguments;
    std::unique_ptr<ParsedExpression> columns;
    std::unique_ptr<TableRef> relation;
    std::vector<PivotValues> enum_values;
    std::vector<PartName> names;
    std::vector<SpelledColumn> listed;
    std::vector<RowField> row_fields;
    ValueStar star;
    std::optional<std::vector<Identifier>> join_columns;
    std::optional<std::vector<Identifier>> insert_columns;
    std::optional<SortOrder> order;
    sdb::catalog::Oid column = 0;
    uint32_t fields = 0;
    uint32_t dot_call = 0;
    uint32_t rows_of = 0;
    std::string text;
    bool in_tree = false;
    bool is_label = false;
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
  void WriteFields(std::unique_ptr<ParsedExpression>& node) const;
  void WriteStar(const ParsedExpression& output,
                 std::vector<std::unique_ptr<ParsedExpression>>& written) const;
  void WriteStars(
    std::vector<std::unique_ptr<ParsedExpression>>& outputs) const;

  std::vector<Answer> _answers;
  std::vector<CastText> _cast_texts;
  std::vector<SameNodes> _same;
  std::vector<sdb::catalog::Oid> _used;
  sdb::catalog::Oid _session_object = 0;
  sdb::catalog::Oid _rows_of = 0;
};

void ForgetText(ParsedExpression& tree);
void ForgetText(QueryNode& tree);

}  // namespace duckdb
