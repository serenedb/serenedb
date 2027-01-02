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

#include "server/storage/layout.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <iterator>
#include <string>
#include <utility>

#include "iresearch/formats/column/codecs/type.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition/tree.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/optimizer/search/scorer_options.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/session/settings/settings.hpp"

namespace sdb::search {
namespace {

std::vector<irs::field_id> StoredColumns(
  const catalog::TableDefinition& table) {
  std::vector<irs::field_id> columns;
  columns.reserve(table.columns.size());
  for (const auto& column : connector::RowColumns(table)) {
    columns.push_back(column.storage);
  }
  return columns;
}

LayoutColumn MakeColumn(const catalog::Column& column) {
  SDB_ASSERT(irs::codecs::IsCodec(column.compression));
  return {
    .id = column.storage,
    .type = column.type,
    .codec =
      {
        .type = column.compression,
        .compression_level = column.compression_level,
      },
  };
}

std::vector<irs::field_id> PrimaryColumns(
  const catalog::TableDefinition& table) {
  std::vector<irs::field_id> columns;
  if (const auto* key = connector::PrimaryKeyOf(table)) {
    columns.reserve(key->columns.size());
    for (const auto column : key->columns) {
      columns.push_back(catalog::ColumnOf(table, column)->storage);
    }
  }
  return columns;
}

void AddColumn(KeySpec& spec, const catalog::Column& column,
               const duckdb::LogicalType& type) {
  spec.key.columns.push_back(column.storage);
  spec.names.push_back(column.name);
  spec.types.push_back(type);
}

KeySpec ReferenceOf(const catalog::CatalogVersion& version,
                    const catalog::TableDefinition& table, catalog::Oid oid,
                    const catalog::Constraint& constraint) {
  KeySpec spec{
    .kind = KeyKind::Reference,
    .validated = constraint.validated,
    .check_mode = constraint.check_mode,
    .oid = constraint.oid,
    .referenced_table = constraint.referenced_table,
    .referenced_field = constraint.referenced_key,
    .key = {.field = constraint.oid},
    .constraint = constraint.name,
  };
  const auto& parent = constraint.referenced_table == oid
                         ? table
                         : version.Find(constraint.referenced_table)
                             ->As<catalog::TableDefinition>();
  const auto key =
    absl::c_find_if(parent.constraints, [&](const catalog::Constraint& other) {
      return other.oid == constraint.referenced_key;
    });
  SDB_ASSERT(key != parent.constraints.end());
  bool same = true;
  for (const auto referenced : key->columns) {
    const auto at = absl::c_find(constraint.referenced_columns, referenced) -
                    constraint.referenced_columns.begin();
    const auto& own = *catalog::ColumnOf(table, constraint.columns[at]);
    const auto& type = catalog::ColumnOf(parent, referenced)->type;
    AddColumn(spec, own, type);
    same = same && own.type.EqualsIncludingCollation(type);
  }
  if (!same) {
    spec.key.types = spec.types;
  }
  return spec;
}

std::string TextOf(const duckdb::ParsedExpression& expression,
                   const catalog::TableDefinition* table) {
  if (!table) {
    return expression.ToString();
  }
  const auto copy = expression.Copy();
  const auto rename = [&](duckdb::ParsedExpression& node) {
    if (node.GetExpressionClass() != duckdb::ExpressionClass::COLUMN_REF) {
      return;
    }
    auto& reference = irs::utils::downCast<duckdb::ColumnRefExpression>(node);
    if (const auto* column = catalog::ColumnOf(*table, reference.column)) {
      reference.ColumnNamesMutable()[reference.ColumnPart()] = column->name;
    }
  };
  const auto relation = [](std::unique_ptr<duckdb::TableRef>&) {};
  const auto query = [](duckdb::QueryNode&) {};
  catalog::VisitTree(*copy, catalog::TreeVisitor{rename, relation, query});
  return copy->ToString();
}

std::vector<std::string> ExpressionTexts(
  const catalog::IndexDefinition& index,
  const catalog::TableDefinition* table) {
  const auto& keys = index.form->keys;
  SDB_ASSERT(keys.size() == index.keys.size() + index.included.size());
  std::vector<std::string> texts;
  texts.reserve(keys.size());
  const auto add = [&](catalog::Oid column,
                       const catalog::StoredExpression& expression) {
    if (expression) {
      texts.push_back(TextOf(*expression, table));
    } else if (keys[texts.size()].IsComputed()) {
      texts.push_back(catalog::ColumnOf(*table, column)->name);
    } else {
      texts.emplace_back();
    }
  };
  for (const auto& key : index.keys) {
    add(key.column, key.expression);
  }
  for (const auto& included : index.included) {
    add(included.column, included.expression);
  }
  return texts;
}

ConstraintKey KeyOf(const catalog::IndexDefinition& index,
                    KeyExpressionsPtr expressions) {
  const auto& form = *index.form->unique;
  return {
    .field = form.field,
    .columns = form.columns,
    .expressions = std::move(expressions),
    .predicate_columns = form.predicate_columns,
    .has_predicate = !!index.predicate,
  };
}

KeyExpressionsPtr ExpressionsOf(const catalog::Object& relation,
                                const catalog::Object& index) {
  const auto& definition = index.As<catalog::IndexDefinition>();
  if (absl::c_none_of(definition.form->keys, &FormKey::IsComputed) &&
      !(definition.unique && definition.predicate)) {
    return nullptr;
  }
  return std::make_shared<const KeyExpressions>(relation, index);
}

std::vector<IndexKey> IndexKeysOf(const IndexForm& form,
                                  const KeyExpressionsPtr& expressions) {
  std::vector<IndexKey> keys;
  keys.reserve(form.keys.size());
  for (const auto& key : form.keys) {
    keys.push_back({key, expressions, static_cast<uint32_t>(keys.size())});
  }
  return keys;
}

LayoutIndex MakeIndex(const catalog::CatalogVersion& version,
                      const catalog::Object& relation,
                      const catalog::Object& index,
                      const catalog::TableDefinition* table,
                      const StoreOptions& options, const Layout* before) {
  const auto& definition = index.As<catalog::IndexDefinition>();
  auto texts = ExpressionTexts(definition, table);
  if (before) {
    for (const auto* parts : {&before->Committed(), &before->Added()}) {
      for (const auto& known : parts->indexes) {
        if (known.form == definition.form && known.oid == index.header.oid &&
            known.config->expression_texts == texts) {
          return known;
        }
      }
    }
  }
  const auto& form = *definition.form;
  auto expressions = ExpressionsOf(relation, index);
  auto config =
    std::make_shared<IndexConfig>(IndexKeysOf(form, expressions), form.fields);
  config->pk = form.pk;
  config->top_k_scorer = form.top_k_scorer;
  config->row_group_size = options.row_group_size;
  config->expression_texts = std::move(texts);
  config->uses_types = absl::c_any_of(definition.used, [&](catalog::Oid used) {
    const auto& object = version.Find(used);
    return !object || object->header.kind == catalog::Kind::Type;
  });
  if (form.unique) {
    config->constraint_keys.push_back(
      KeyOf(definition, std::move(expressions)));
  }
  return {
    .oid = index.header.oid,
    .form = definition.form,
    .config = std::move(config),
  };
}

std::shared_ptr<const IndexConfig> TableConfig(
  const StoreOptions& options, std::span<const LayoutParts* const> all) {
  std::vector<IndexKey> keys;
  std::vector<std::string> texts;
  IndexConfig::Fields fields;
  std::vector<ConstraintKey> constraint_keys;
  CompressionByColumn compression;
  irs::containers::FlatHashSet<irs::field_id> columns;
  bool uses_types = false;
  for (const auto* parts : all) {
    for (const auto& index : parts->indexes) {
      uses_types |= index.config->uses_types;
      for (const auto& [id, field] : index.config->fields) {
        fields.emplace(id, field);
      }
      keys.append_range(index.config->keys);
      texts.append_range(index.config->expression_texts);
    }
  }
  for (const auto* parts : all) {
    for (const auto column : parts->primary) {
      fields.emplace(column, FormField{.term_dictionary = true});
      keys.push_back({{.field = column, .column = column}});
    }
    for (const auto& spec : parts->keys) {
      fields.emplace(spec.key.field, FormField{.term_dictionary = true});
      constraint_keys.push_back(spec.key);
    }
    for (const auto& column : parts->columns) {
      columns.insert(column.id);
      if (column.codec.type != duckdb::CompressionType::COMPRESSION_AUTO) {
        compression.emplace(column.id, column.codec);
      }
    }
  }
  texts.resize(keys.size());
  auto config =
    std::make_shared<IndexConfig>(std::move(keys), std::move(fields));
  config->pk = PkColumnKind::None;
  config->uses_types = uses_types;
  if (!options.optimize_top_k.empty()) {
    config->top_k_scorer =
      ParseScorerExpression(nullptr, options.optimize_top_k);
  }
  config->row_group_size = options.row_group_size;
  config->codec_params.segment_target = 2 * options.block_size;
  config->declared_compression = std::move(compression);
  config->table_columns = std::move(columns);
  config->constraint_keys = std::move(constraint_keys);
  config->expression_texts = std::move(texts);
  return config;
}

std::vector<irs::SortKey> SortOf(const catalog::TableDefinition& table) {
  std::vector<irs::SortKey> sort;
  sort.reserve(table.sort.size());
  for (const auto& key : table.sort) {
    const auto column =
      irs::utils::downCast<duckdb::ColumnRefExpression>(*key.expression).column;
    sort.emplace_back(catalog::ColumnOf(table, column)->storage, key.order,
                      key.nulls);
  }
  return sort;
}

void AddHeld(const LayoutIndex& index, std::vector<irs::field_id>& numbers) {
  numbers.push_back(index.oid);
  for (const auto& [id, _] : index.form->fields) {
    numbers.push_back(id);
  }
}

void AddNeeded(const LayoutParts& parts, std::vector<irs::field_id>& numbers) {
  for (const auto& index : parts.indexes) {
    AddHeld(index, numbers);
  }
  for (const auto& spec : parts.keys) {
    numbers.push_back(spec.key.field);
  }
  numbers.append_range(parts.filled);
}

KeySpec SpecOf(const catalog::Object& index, ConstraintKey key,
               const catalog::TableDefinition& table) {
  const auto& form = *index.As<catalog::IndexDefinition>().form;
  KeySpec spec{
    .kind = KeyKind::Unique,
    .oid = index.header.oid,
    .key = std::move(key),
    .constraint = index.header.name,
  };
  const auto texts =
    ExpressionTexts(index.As<catalog::IndexDefinition>(), &table);
  for (size_t i = 0; i != spec.key.columns.size(); ++i) {
    const auto& part = form.keys[i];
    if (part.IsComputed()) {
      spec.names.push_back(texts[i]);
      spec.types.push_back(part.type);
      continue;
    }
    const auto* column = connector::FindColumn(table, part.column);
    SDB_ASSERT(column);
    spec.names.push_back(column->name);
    spec.types.push_back(column->type);
  }
  return spec;
}

}  // namespace

Numbers::Numbers(std::vector<irs::field_id> numbers)
  : _numbers{std::move(numbers)} {
  irs::containers::SortUnique(_numbers);
}

Numbers Numbers::Common(const Numbers& other) const {
  Numbers common;
  absl::c_set_intersection(_numbers, other._numbers,
                           std::back_inserter(common._numbers));
  return common;
}

const LayoutIndex* FindIndex(const LayoutParts& parts,
                             catalog::Oid index) noexcept {
  return irs::FindBy(parts.indexes, &LayoutIndex::oid, index);
}

Layout::Layout(StoreOptions options,
               std::shared_ptr<const catalog::Definition> definition,
               bool is_table, std::vector<catalog::Oid> rules,
               LayoutParts committed)
  : _options{std::move(options)},
    _definition{std::move(definition)},
    _rules{std::move(rules)},
    _committed{std::move(committed)},
    _is_table{is_table} {
  if (_is_table) {
    const LayoutParts* const all[] = {&_committed};
    _committed_config = TableConfig(_options, all);
    _sort = SortOf(static_cast<const catalog::TableDefinition&>(*_definition));
  } else {
    _committed_config = _committed.indexes.front().config;
  }
  if (const auto& scorer = _committed_config->top_k_scorer) {
    _scorer = MakeScorer(*scorer);
  }
  Finish();
}

Layout::Layout(std::shared_ptr<const Layout> committed, LayoutParts added)
  : _without_added{std::move(committed)},
    _options{_without_added->_options},
    _definition{_without_added->_definition},
    _rules{_without_added->_rules},
    _committed{_without_added->_committed},
    _added{std::move(added)},
    _committed_config{_without_added->_committed_config},
    _scorer{_without_added->_scorer},
    _sort{_without_added->_sort},
    _is_table{_without_added->_is_table} {
  SDB_ASSERT(!_without_added->_without_added);
  Finish();
}

void Layout::Finish() {
  SDB_IF_FAILURE("SearchTable::RebuildConfig") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  std::vector<irs::field_id> needs;
  AddNeeded(_committed, needs);
  AddNeeded(_added, needs);
  std::vector<irs::field_id> columns;
  columns.reserve(_committed.columns.size() + _added.columns.size());
  for (const auto* parts : {&_committed, &_added}) {
    for (const auto& column : parts->columns) {
      columns.push_back(column.id);
    }
  }
  auto holds = needs;
  holds.append_range(columns);
  _holds = std::make_shared<const Numbers>(std::move(holds));
  _needs = Numbers{std::move(needs)};
  _columns = Numbers{std::move(columns)};
  const LayoutParts* const all[] = {&_committed, &_added};
  _config =
    _added.columns.empty() && _added.indexes.empty() && _added.keys.empty()
      ? _committed_config
      : TableConfig(_options, all);
}

const IndexConfig* Layout::CommittedConfig(catalog::Oid index) const noexcept {
  if (index == 0) {
    return _committed_config.get();
  }
  const auto* own = FindIndex(_committed, index);
  return own ? own->config.get() : nullptr;
}

bool Layout::HasColumnsOf(const catalog::Definition& definition) const {
  if (!_is_table ||
      (&definition == _definition.get() && _added.columns.empty())) {
    return true;
  }
  return Numbers{
    StoredColumns(static_cast<const catalog::TableDefinition&>(definition))}
    .HasAll(_columns);
}

bool Layout::ReadsColumn(irs::field_id column) const noexcept {
  return _config->ReadsColumn(column) ||
         absl::c_any_of(
           _config->constraint_keys,
           [&](const ConstraintKey& key) { return key.Reads(column); });
}

StoreOptions OptionsOf(const catalog::Options& options) {
  StoreOptions result;
  const auto read = [&]<typename T>(std::string_view name, T& value) {
    if (const auto it = options.find(name);
        it != options.end() && !it->second.IsNull()) {
      value = it->second.GetValue<T>();
    }
  };
  read(duckdb::RowGroupSizeSetting::Name, result.row_group_size);
  read(kBlockSizeOption, result.block_size);
  read(duckdb::CompactionIntervalSetting::Name, result.compaction_interval_ms);
  read(duckdb::CompactionMaxSegmentsSetting::Name,
       result.compaction_max_segments);
  read(duckdb::CompactionMaxSegmentsBytesSetting::Name,
       result.compaction_max_segments_bytes);
  read(duckdb::CompactionFloorSegmentBytesSetting::Name,
       result.compaction_floor_segment_bytes);
  read(duckdb::SegmentMemoryMaxSetting::Name, result.segment_memory_max);
  read(duckdb::SegmentDocsMaxSetting::Name, result.segment_docs_max);
  read(kOptimizeTopKOption, result.optimize_top_k);
  return result;
}

bool IsRule(const catalog::Constraint& constraint) noexcept {
  switch (constraint.type) {
    case catalog::Constraint::Type::NotNull:
    case catalog::Constraint::Type::Check:
    case catalog::Constraint::Type::Primary:
      return true;
    case catalog::Constraint::Type::Unique:
    case catalog::Constraint::Type::Foreign:
      return false;
  }
}

KeySpec UniqueKeyOf(const catalog::Object& table,
                    const catalog::Object& index) {
  return SpecOf(
    index,
    KeyOf(index.As<catalog::IndexDefinition>(), ExpressionsOf(table, index)),
    table.As<catalog::TableDefinition>());
}

std::vector<KeySpec> KeysOf(const catalog::CatalogVersion& version,
                            const catalog::TableDefinition& table,
                            catalog::Oid oid) {
  std::vector<KeySpec> keys;
  for (const auto& constraint : table.constraints) {
    if (constraint.IsKey()) {
      auto& spec = keys.emplace_back(KeySpec{
        .kind = KeyKind::Unique,
        .check_mode = constraint.check_mode,
        .oid = constraint.oid,
        .key = {.field = constraint.oid},
        .constraint = constraint.name,
      });
      for (const auto column : constraint.columns) {
        const auto& own = *catalog::ColumnOf(table, column);
        AddColumn(spec, own, own.type);
      }
    } else if (constraint.type == catalog::Constraint::Type::Foreign) {
      keys.push_back(ReferenceOf(version, table, oid, constraint));
    }
  }
  return keys;
}

LayoutPtr MakeLayout(const catalog::CatalogVersion& version,
                     const catalog::Object& relation, const Layout* before) {
  LayoutParts parts;
  if (const auto* index = relation.If<catalog::IndexDefinition>()) {
    auto options = OptionsOf(index->options);
    parts.indexes.push_back(MakeIndex(version,
                                      *version.Find(relation.header.parent),
                                      relation, nullptr, options, before));
    return std::make_shared<const Layout>(
      std::move(options), relation.definition, false,
      std::vector<catalog::Oid>{}, std::move(parts));
  }
  const auto& table = relation.As<catalog::TableDefinition>();
  auto options = OptionsOf(table.options);
  parts.columns.reserve(table.columns.size());
  for (const auto& column : connector::RowColumns(table)) {
    parts.columns.push_back(MakeColumn(column));
  }
  std::vector<catalog::Oid> rules;
  for (const auto& constraint : table.constraints) {
    if (IsRule(constraint)) {
      rules.push_back(constraint.oid);
    }
  }
  parts.primary = PrimaryColumns(table);
  parts.keys = KeysOf(version, table, relation.header.oid);
  version.ForEachIndex(relation.header.oid, [&](const catalog::Object& index) {
    parts.indexes.push_back(
      MakeIndex(version, relation, index, &table, options, before));
    if (parts.indexes.back().form->unique) {
      parts.keys.push_back(SpecOf(
        index, parts.indexes.back().config->constraint_keys.front(), table));
    }
  });
  return std::make_shared<const Layout>(std::move(options), relation.definition,
                                        true, std::move(rules),
                                        std::move(parts));
}

LayoutPtr WithAdded(const LayoutPtr& layout,
                    const catalog::CatalogVersion& version,
                    const catalog::Object& table, const LayoutChange& change) {
  if (change.AddsNothing() && !layout->WithoutAdded()) {
    return layout;
  }
  const auto& installed =
    layout->WithoutAdded() ? layout->WithoutAdded() : layout;
  const auto& known = installed->Committed();
  const auto& definition =
    change.table ? *change.table : table.As<catalog::TableDefinition>();
  const auto oid = table.header.oid;
  const catalog::Object relation{
    .header = table.header,
    .definition = change.table ? change.table : table.definition,
  };
  LayoutParts added;
  for (const auto& column : connector::RowColumns(definition)) {
    if (!installed->HasColumn(column.storage)) {
      added.columns.push_back(MakeColumn(column));
    }
  }
  for (const auto column : PrimaryColumns(definition)) {
    if (!absl::c_linear_search(known.primary, column)) {
      added.primary.push_back(column);
    }
  }
  const auto add_key = [&](KeySpec&& spec) {
    if (absl::c_none_of(known.keys, [&](const KeySpec& old) {
          return old.key.field == spec.key.field;
        })) {
      added.keys.push_back(std::move(spec));
    }
  };
  for (auto& spec : KeysOf(version, definition, oid)) {
    add_key(std::move(spec));
  }
  const auto add_index = [&](const catalog::Object& index) {
    const auto& form = index.As<catalog::IndexDefinition>().form;
    if (absl::c_none_of(known.indexes, [&](const LayoutIndex& old) {
          return old.form == form;
        })) {
      const auto& made = added.indexes.emplace_back(MakeIndex(
        version, relation, index, &definition, layout->Options(), &*layout));
      if (form->unique) {
        add_key(
          SpecOf(index, made.config->constraint_keys.front(), definition));
      }
    }
  };
  version.ForEachIndex(oid, [&](const catalog::Object& index) {
    if (absl::c_none_of(change.indexes, [&](const catalog::ObjectPtr& changed) {
          return changed->header.oid == index.header.oid;
        })) {
      add_index(index);
    }
  });
  for (const auto& index : change.indexes) {
    add_index(*index);
  }
  absl::c_copy_if(
    layout->Added().filled, std::back_inserter(added.filled),
    [&](irs::field_id id) { return connector::FindColumn(definition, id); });
  added.filled.append_range(change.filled);
  if (added.columns.empty() && added.indexes.empty() && added.keys.empty() &&
      added.filled.empty()) {
    return installed;
  }
  return std::make_shared<const Layout>(installed, std::move(added));
}

LayoutPtr WithAddedOf(LayoutPtr layout, const Layout& running) {
  if (!running.WithoutAdded()) {
    return layout;
  }
  return std::make_shared<const Layout>(std::move(layout), running.Added());
}

LayoutPtr Renumbered(const Layout& layout,
                     absl::FunctionRef<catalog::Oid(catalog::Oid)> number) {
  auto parts = layout.Committed();
  for (auto& index : parts.indexes) {
    index.oid = number(index.oid);
  }
  for (auto& spec : parts.keys) {
    spec.oid = number(spec.oid);
  }
  return std::make_shared<const Layout>(
    layout.Options(), layout.Definition(), layout.IsTable(),
    std::vector<catalog::Oid>{layout.Rules().begin(), layout.Rules().end()},
    std::move(parts));
}

}  // namespace sdb::search
