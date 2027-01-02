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

#include "server/catalog/definition/references.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/overload.h>

#include <algorithm>
#include <concepts>
#include <functional>
#include <ranges>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>

#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/definition/tree.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/type.hpp"
#include "server/parser/expression/window.hpp"
#include "server/parser/query_node/insert.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/parser/tableref/expression_list.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/storage/index_form.hpp"

namespace sdb::catalog {
namespace {

template<typename T, typename D>
concept Is = std::same_as<std::remove_const_t<T>, D>;

void VisitNode(auto& expression, auto& visitor) {
  switch (expression.GetExpressionClass()) {
    case duckdb::ExpressionClass::FUNCTION:
      visitor.Refer(irs::utils::downCast<duckdb::FunctionExpression>(expression)
                      .reference.oid);
      break;
    case duckdb::ExpressionClass::WINDOW:
      visitor.Refer(irs::utils::downCast<duckdb::WindowExpression>(expression)
                      .reference.oid);
      break;
    case duckdb::ExpressionClass::CONSTANT: {
      auto& constant =
        irs::utils::downCast<duckdb::ConstantExpression>(expression);
      if constexpr (requires { constant.GetLiteralMutable(); }) {
        visitor.Refer(constant.GetLiteralMutable().named_oid);
      } else {
        visitor.Refer(constant.GetLiteral().named_oid);
      }
      break;
    }
    case duckdb::ExpressionClass::COLUMN_REF:
      visitor.Refer(
        irs::utils::downCast<duckdb::ColumnRefExpression>(expression).column);
      break;
    case duckdb::ExpressionClass::TYPE: {
      auto& type = irs::utils::downCast<duckdb::TypeExpression>(expression);
      visitor.Refer(type.reference.oid);
      visitor.Type(type.BoundType());
      break;
    }
    default:
      break;
  }
}

void VisitSeen(auto& seen, auto& visitor) {
  for (auto& column : seen.columns) {
    visitor.Refer(column.column);
    visitor.TypeOfDay(column.type);
  }
  visitor.Refer(seen.grouped_key);
}

void VisitRelation(auto& relation, auto& visitor) {
  switch (relation.type) {
    using enum duckdb::TableReferenceType;
    case BASE_TABLE: {
      auto& table = irs::utils::downCast<duckdb::BaseTableRef>(relation);
      visitor.Refer(table.reference.oid);
      VisitSeen(table.seen, visitor);
      break;
    }
    case TABLE_FUNCTION:
      VisitSeen(irs::utils::downCast<duckdb::TableFunctionRef>(relation).seen,
                visitor);
      break;
    case EXPRESSION_LIST:
      for (auto& type :
           irs::utils::downCast<duckdb::ExpressionListRef>(relation)
             .expected_types) {
        visitor.TypeOfDay(type);
      }
      break;
    default:
      break;
  }
}

void VisitQuery(auto& query, auto& visitor) {
  if (query.type == duckdb::QueryNodeType::INSERT_QUERY_NODE) {
    auto& insert = irs::utils::downCast<duckdb::InsertQueryNode>(query);
    visitor.Refer(insert.reference.oid);
    VisitSeen(insert.seen, visitor);
  }
}

void VisitGrants(auto& grants, auto& visitor) {
  for (auto& grant : grants) {
    visitor.Refer(grant.role);
    visitor.Refer(grant.grantor);
  }
}

void VisitHeader(auto& header, auto& visitor) {
  visitor.Refer(header.parent);
  visitor.Refer(header.owner);
  VisitGrants(header.grants, visitor);
  for (auto& part : header.parts) {
    visitor.NumberOnly(part.oid);
    visitor.In(part.oid);
    VisitGrants(part.grants, visitor);
  }
  visitor.In(0);
}

void Visit(Is<RoleDefinition> auto&, auto&) {}
void Visit(Is<TablespaceDefinition> auto&, auto&) {}
void Visit(Is<SecretDefinition> auto&, auto&) {}
void Visit(Is<OriginDefinition> auto&, auto&) {}
void Visit(Is<SchemaDefinition> auto&, auto&) {}
void Visit(Is<SubscriptionDefinition> auto&, auto&) {}

void Visit(Is<MembershipDefinition> auto& membership, auto& visitor) {
  visitor.Refer(membership.role);
  visitor.Refer(membership.member);
  visitor.Refer(membership.grantor);
}

void Visit(Is<SettingDefinition> auto& setting, auto& visitor) {
  visitor.Refer(setting.database);
  visitor.Refer(setting.role);
}

void Visit(Is<DefaultPrivilegesDefinition> auto& privileges, auto& visitor) {
  visitor.Refer(privileges.role);
  visitor.Refer(privileges.schema);
}

void Visit(Is<DatabaseDefinition> auto& database, auto& visitor) {
  visitor.Refer(database.tablespace);
}

void Visit(Is<ServerDefinition> auto& server, auto& visitor) {
  visitor.Refer(server.wrapper);
  visitor.Refer(server.secret);
}

void Visit(Is<WrapperGrantsDefinition> auto& grants, auto& visitor) {
  visitor.Refer(grants.wrapper);
}

void Visit(Is<TableDefinition> auto& table, auto& visitor) {
  visitor.Refer(table.tablespace);
  visitor.Part(table.row_type);
  visitor.Part(table.array_type);
  for (auto& column : table.columns) {
    visitor.Column(column.oid);
    visitor.In(column.oid);
    visitor.Type(column.type);
    visitor.Tree(column.value);
  }
  for (auto& constraint : table.constraints) {
    visitor.Part(constraint.oid);
    visitor.Part(constraint.index);
    visitor.In(constraint.oid);
    for (auto& column : constraint.columns) {
      visitor.Refer(column);
    }
    visitor.Refer(constraint.referenced_table);
    visitor.Refer(constraint.referenced_key);
    for (auto& column : constraint.referenced_columns) {
      visitor.Refer(column);
    }
    visitor.Tree(constraint.check);
  }
  visitor.In(0);
  for (auto& key : table.sort) {
    visitor.Tree(key.expression);
  }
}

void Visit(Is<ViewDefinition> auto& view, auto& visitor) {
  visitor.Part(view.rule);
  visitor.Part(view.row_type);
  visitor.Part(view.array_type);
  for (auto& column : view.columns) {
    visitor.NumberOnly(column.oid);
    visitor.In(column.oid);
    visitor.Type(column.type);
  }
  visitor.In(0);
  visitor.Tree(view.query);
}

void Visit(Is<IndexDefinition> auto& index, auto& visitor) {
  visitor.Refer(index.tablespace);
  for (auto& key : index.keys) {
    visitor.Refer(key.column);
    visitor.Refer(key.dictionary);
    visitor.Tree(key.expression);
  }
  for (auto& column : index.included) {
    visitor.Refer(column.column);
    visitor.Tree(column.expression);
  }
  visitor.Tree(index.predicate);
  VisitSeen(index.seen, visitor);
  for (auto& used : index.used) {
    visitor.Refer(used);
  }
  visitor.Form(index.form);
}

void Visit(Is<SequenceDefinition> auto& sequence, auto& visitor) {
  visitor.Type(sequence.type);
  visitor.Refer(sequence.table);
  visitor.Refer(sequence.column);
  visitor.NumberOnly(sequence.counter);
}

void Visit(Is<TypeDefinition> auto& type, auto& visitor) {
  visitor.Part(type.array_type);
  visitor.Type(type.type);
  if (!type.domain) {
    return;
  }
  visitor.Part(type.domain->not_null_oid);
  visitor.Tree(type.domain->default_value);
  for (auto& check : type.domain->checks) {
    visitor.Part(check.oid);
    visitor.In(check.oid);
    visitor.Tree(check.expression);
  }
  visitor.In(0);
}

void Visit(Is<FunctionDefinition> auto& function, auto& visitor) {
  for (auto& parameter : function.parameters) {
    if (parameter.type) {
      visitor.Type(*parameter.type);
    }
    visitor.Tree(parameter.default_value);
  }
  for (auto& column : function.result) {
    visitor.Type(column.type);
  }
  std::visit(absl::Overload{
               [](std::string_view) {},
               [&](Is<StoredExpression> auto& body) { visitor.Tree(body); },
               [&](Is<std::vector<StoredQuery>> auto& body) {
                 for (auto& query : body) {
                   visitor.Tree(query);
                 }
               },
             },
             function.body);
}

void Visit(Is<DictionaryDefinition> auto& dictionary, auto& visitor) {
  visitor.Tree(dictionary.stages);
}

void Visit(Is<TriggerDefinition> auto& trigger, auto& visitor) {
  for (auto& column : trigger.columns) {
    visitor.Refer(column);
  }
  VisitSeen(trigger.seen, visitor);
  visitor.Tree(trigger.body);
}

void Visit(Is<JobDefinition> auto& job, auto& visitor) {
  visitor.Refer(job.place);
  if (auto* index = std::get_if<Oid>(&job.work)) {
    visitor.Refer(*index);
  }
}

struct NothingReader {
  void Refer(Oid) {}
  void Column(Oid) {}
  void Part(Oid) {}
  void NumberOnly(Oid) {}
  void In(Oid) {}
  void Type(const duckdb::LogicalType&) {}
  void TypeOfDay(const duckdb::LogicalType&) {}
  void Tree(const auto&) {}
  void Form(const auto&) {}
};

class PartReader : public NothingReader {
 public:
  explicit PartReader(std::vector<Oid>& parts) : _parts{parts} {}

  void Part(Oid part) {
    if (part != 0) {
      _parts.push_back(part);
    }
  }

 private:
  std::vector<Oid>& _parts;
};

class ReferenceReader {
 public:
  void Type(this auto&& self, const duckdb::LogicalType& type) {
    if (type.IsNamed()) {
      self.Refer(type.Oid());
      return;
    }
    duckdb::TypeVisitor::AnyChild(
      type, [&](std::string_view, const duckdb::LogicalType& child) {
        self.Type(child);
        return false;
      });
  }
  void TypeOfDay(const duckdb::LogicalType&) {}

  void Tree(this auto&& self, const auto& tree) {
    if (tree) {
      self.Read(*tree);
    }
  }
  void Read(this auto&& self, const auto& tree) {
    VisitTree(
      tree,
      TreeReader{
        .expression =
          [&](const duckdb::ParsedExpression& node) { VisitNode(node, self); },
        .relation =
          [&](const duckdb::TableRef& node) { VisitRelation(node, self); },
        .query = [&](const duckdb::QueryNode& node) { VisitQuery(node, self); },
      });
  }
};

class OidFinder : public ReferenceReader {
 public:
  explicit OidFinder(Oid sought) : _sought{sought} {}

  void Refer(Oid oid) { found = found || oid == _sought; }

  bool found = false;

 private:
  Oid _sought;
};

class UseReader : public ReferenceReader {
 public:
  explicit UseReader(std::vector<Use>& uses) : _uses{uses} {}

  void Refer(Oid oid) {
    if (!IsBuiltin(oid) && oid != kBootstrapRole) {
      _uses.push_back({oid, _part});
    }
  }
  void Column(Oid oid) { own.push_back(oid); }
  void Part(Oid oid) { own.push_back(oid); }
  void NumberOnly(Oid) {}
  void In(Oid part) { _part = part; }
  void Form(const auto& form) {
    if (!form) {
      return;
    }
    for (const auto& key : form->keys) {
      ++_part;
      Type(key.type);
    }
    _part = 0;
  }

  std::vector<Oid> own;

 private:
  std::vector<Use>& _uses;
  Oid _part = 0;
};

class TreeUseReader : public NothingReader {
 public:
  explicit TreeUseReader(std::vector<Use>& uses) : _reader{uses} {}

  void Tree(const auto& tree) { _reader.Tree(tree); }

 private:
  UseReader _reader;
};

duckdb::LogicalType Rebuilt(const duckdb::LogicalType& type, const auto& number,
                            const auto& instead) {
  if (!type.ContainsNamed()) {
    return type;
  }
  if (const duckdb::LogicalType* other = instead(type)) {
    return *other;
  }
  const auto rebuilt = [&](const duckdb::LogicalType& part) {
    return Rebuilt(part, number, instead);
  };
  const Oid oid = number(type.Oid());
  const Oid array_oid = number(type.ArrayOid());
  if (type.HasBase()) {
    return rebuilt(type.Base())
      .Derive(oid, type.Name(), array_oid, type.IsDomain());
  }
  auto structure = duckdb::TypeVisitor::ReplaceChildren(type, rebuilt);
  return oid == 0 ? structure : structure.WithOid(oid, type.Name(), array_oid);
}

class Renumber {
 public:
  explicit Renumber(absl::FunctionRef<Oid(Oid)> number) : _number{number} {}

  void Refer(Oid& oid) const {
    if (!IsBuiltin(oid)) {
      oid = _number(oid);
    }
  }
  void Column(Oid& oid) const { Refer(oid); }
  void Part(Oid& oid) const { Refer(oid); }
  void NumberOnly(Oid& oid) const { Refer(oid); }
  void In(Oid) const {}

  void Type(duckdb::LogicalType& type) const {
    type = Rebuilt(
      type,
      [&](Oid oid) {
        Refer(oid);
        return oid;
      },
      [](const auto&) { return nullptr; });
  }
  void TypeOfDay(duckdb::LogicalType& type) const { Type(type); }

  template<typename T>
  void Tree(std::shared_ptr<const T>& tree) const {
    if (!tree) {
      return;
    }
    auto copy = tree->Copy();
    VisitTree(
      *copy,
      TreeVisitor{
        .expression =
          [&](duckdb::ParsedExpression& node) { VisitNode(node, *this); },
        .relation =
          [&](std::unique_ptr<duckdb::TableRef>& node) {
            VisitRelation(*node, *this);
          },
        .query = [&](duckdb::QueryNode& node) { VisitQuery(node, *this); },
      });
    tree = std::move(copy);
  }
  void Tree(ViewQuery& query) const {
    auto tree = query.Get();
    Tree(tree);
    query = std::move(tree);
  }

  void Form(std::shared_ptr<const search::IndexForm>& form) const {
    if (!form) {
      return;
    }
    auto copy = std::make_shared<search::IndexForm>(*form);
    for (auto& key : copy->keys) {
      Type(key.type);
    }
    form = std::move(copy);
  }

 private:
  absl::FunctionRef<Oid(Oid)> _number;
};

class TypeFinder : public NothingReader {
 public:
  explicit TypeFinder(Oid type) : _type{type} {}

  void Type(const duckdb::LogicalType& type) {
    found = found || HoldsType(type, _type);
  }

  bool found = false;

 private:
  Oid _type;
};

class Retype : public NothingReader {
 public:
  explicit Retype(const duckdb::LogicalType& row) : _row{row} {}

  void Type(duckdb::LogicalType& type) {
    if (HoldsType(type, _row.Oid())) {
      type = Rebuilt(type, std::identity{}, [&](const auto& part) {
        return part.Oid() == _row.Oid() ? &_row : nullptr;
      });
    }
  }

 private:
  const duckdb::LogicalType& _row;
};

class PartFinder : public NothingReader {
 public:
  explicit PartFinder(OtherPart instead) : _instead{instead} {}

  void Type(const duckdb::LogicalType& type) { found = found || Holds(type); }

  bool found = false;

 private:
  bool Holds(const duckdb::LogicalType& type) const {
    return type.ContainsNamed() &&
           duckdb::TypeVisitor::Contains(
             type, [&](const duckdb::LogicalType& part) {
               return _instead(part) || (part.HasBase() && Holds(part.Base()));
             });
  }

  OtherPart _instead;
};

class RetypeParts : public NothingReader {
 public:
  explicit RetypeParts(OtherPart instead) : _instead{instead} {}

  void Type(duckdb::LogicalType& type) {
    type = Rebuilt(type, std::identity{}, _instead);
  }

 private:
  OtherPart _instead;
};

class Relabel : public NothingReader {
 public:
  explicit Relabel(const RenamedLabel& renamed) : _renamed{renamed} {}

  template<typename T>
  void Tree(std::shared_ptr<const T>& tree) {
    if (!tree) {
      return;
    }
    const auto is_meant = [&](const duckdb::ParsedExpression& node) {
      if (node.GetExpressionClass() != duckdb::ExpressionClass::CONSTANT) {
        return false;
      }
      const auto& literal =
        irs::utils::downCast<duckdb::ConstantExpression>(node).GetLiteral();
      return literal.names_label && literal.named_oid == _renamed.type &&
             literal.text == _renamed.label;
    };
    bool found = false;
    VisitTree(*tree, TreeReader{[&](const duckdb::ParsedExpression& node) {
                                  found |= is_meant(node);
                                },
                                [](const duckdb::TableRef&) {},
                                [](const duckdb::QueryNode&) {}});
    if (!found) {
      return;
    }
    changed = true;
    auto copy = tree->Copy();
    VisitTree(*copy,
              TreeVisitor{
                .expression =
                  [&](duckdb::ParsedExpression& node) {
                    if (is_meant(node)) {
                      irs::utils::downCast<duckdb::ConstantExpression>(node)
                        .GetLiteralMutable()
                        .text = _renamed.new_label;
                    }
                  },
                .relation = [](std::unique_ptr<duckdb::TableRef>&) {},
                .query = [](duckdb::QueryNode&) {},
              });
    tree = std::move(copy);
  }
  void Tree(ViewQuery& query) {
    auto tree = query.Get();
    Tree(tree);
    query = std::move(tree);
  }

  bool changed = false;

 private:
  const RenamedLabel& _renamed;
};

std::vector<Oid> Referenced(const std::vector<Use>& uses) {
  std::vector<Oid> referenced;
  referenced.reserve(uses.size());
  for (const auto& use : uses) {
    referenced.push_back(use.referenced);
  }
  irs::containers::SortUnique(referenced);
  return referenced;
}

}  // namespace

std::vector<Use> UsesOf(const Object& object) {
  std::vector<Use> uses;
  if (IsBuiltin(object.header.oid)) {
    return uses;
  }
  UseReader reader{uses};
  reader.own.push_back(object.header.oid);
  VisitHeader(object.header, reader);
  irs::Resolve<StoredDefinition>(
    object.header.kind, [&]<typename D> { Visit(object.As<D>(), reader); });
  absl::c_sort(reader.own);
  std::erase_if(uses, [&](const Use& use) {
    return absl::c_binary_search(reader.own, use.referenced);
  });
  irs::containers::SortUnique(uses);
  return uses;
}

std::vector<Oid> UsesInTrees(const Object& object) {
  std::vector<Use> uses;
  irs::Resolve<StoredDefinition>(object.header.kind, [&]<typename D> {
    TreeUseReader reader{uses};
    Visit(object.As<D>(), reader);
  });
  return Referenced(uses);
}

bool HoldsType(const duckdb::LogicalType& type, Oid part) {
  return duckdb::TypeVisitor::Contains(
    type, [&](const duckdb::LogicalType& each) {
      return each.Oid() == part ||
             (each.HasBase() && HoldsType(each.Base(), part));
    });
}

duckdb::LogicalType Retyped(const duckdb::LogicalType& type,
                            const duckdb::LogicalType& part) {
  auto retyped = type;
  Retype{part}.Type(retyped);
  return retyped;
}

std::shared_ptr<const Definition> Retyped(const Object& object,
                                          const duckdb::LogicalType& row) {
  std::shared_ptr<const Definition> retyped;
  irs::Resolve<StoredDefinition>(object.header.kind, [&]<typename D> {
    const auto& before = object.As<D>();
    TypeFinder finder{row.Oid()};
    Visit(before, finder);
    if (finder.found) {
      auto after = std::make_shared<D>(before);
      Retype retype{row};
      Visit(*after, retype);
      retyped = std::move(after);
    }
  });
  return retyped;
}

std::shared_ptr<const Definition> Retyped(const Object& object,
                                          OtherPart instead) {
  std::shared_ptr<const Definition> retyped;
  irs::Resolve<StoredDefinition>(object.header.kind, [&]<typename D> {
    const auto& before = object.As<D>();
    PartFinder finder{instead};
    Visit(before, finder);
    if (finder.found) {
      auto after = std::make_shared<D>(before);
      RetypeParts retype{instead};
      Visit(*after, retype);
      retyped = std::move(after);
    }
  });
  return retyped;
}

std::shared_ptr<const Definition> Relabeled(const Object& object,
                                            const RenamedLabel& renamed) {
  std::shared_ptr<const Definition> relabeled;
  irs::Resolve<StoredDefinition>(object.header.kind, [&]<typename D> {
    auto after = std::make_shared<D>(object.As<D>());
    Relabel relabel{renamed};
    Visit(*after, relabel);
    if (relabel.changed) {
      relabeled = std::move(after);
    }
  });
  return relabeled;
}

std::vector<Oid> PartsOf(const Object& object) {
  std::vector<Oid> parts;
  if (!IsLogged(object.header.kind)) {
    return parts;
  }
  irs::Resolve<StoredDefinition>(object.header.kind, [&]<typename D> {
    PartReader reader{parts};
    Visit(object.As<D>(), reader);
  });
  absl::c_sort(parts);
  return parts;
}

std::vector<Oid> UsesOf(const duckdb::ParsedExpression& expression) {
  std::vector<Use> uses;
  UseReader{uses}.Read(expression);
  return Referenced(uses);
}

std::vector<Oid> UsesOf(const duckdb::QueryNode& query) {
  std::vector<Use> uses;
  UseReader{uses}.Read(query);
  return Referenced(uses);
}

std::vector<Oid> UsesOf(const duckdb::LogicalType& type) {
  std::vector<Use> uses;
  UseReader{uses}.Type(type);
  return Referenced(uses);
}

bool Reads(const duckdb::ParsedExpression& expression, Oid column) {
  OidFinder finder{column};
  finder.Read(expression);
  return finder.found;
}

std::vector<Oid> ColumnsIn(const TableDefinition& table,
                           const duckdb::ParsedExpression& expression) {
  std::vector<Use> uses;
  UseReader{uses}.Read(expression);
  std::vector<Oid> columns;
  irs::containers::FlatHashSet<Oid> known;
  for (const auto& use : uses) {
    if (ColumnOf(table, use.referenced) &&
        known.insert(use.referenced).second) {
      columns.push_back(use.referenced);
    }
  }
  return columns;
}

ObjectPtr Renumbered(const Object& object, absl::FunctionRef<Oid(Oid)> number) {
  auto copy = std::make_shared<Object>(object);
  Renumber renumber{number};
  renumber.Refer(copy->header.oid);
  VisitHeader(copy->header, renumber);
  absl::c_sort(copy->header.parts, PartLess{});
  irs::Resolve<StoredDefinition>(object.header.kind, [&]<typename D> {
    auto definition = std::make_shared<D>(object.As<D>());
    Visit(*definition, renumber);
    copy->definition = std::move(definition);
  });
  return copy;
}

}  // namespace sdb::catalog
