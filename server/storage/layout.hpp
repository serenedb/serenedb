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

#include <absl/functional/function_ref.h>

#include <memory>
#include <span>
#include <vector>

#include "iresearch/index/merge/sort_spec.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/version.hpp"
#include "server/storage/index_form.hpp"
#include "server/storage/keys/key_spec.hpp"
#include "server/storage/store_options.hpp"

namespace sdb::search {

class Numbers final {
 public:
  Numbers() = default;
  explicit Numbers(std::vector<irs::field_id> numbers);

  bool Has(irs::field_id number) const noexcept {
    return absl::c_binary_search(_numbers, number);
  }
  bool HasAll(const Numbers& other) const noexcept {
    return absl::c_includes(_numbers, other._numbers);
  }
  Numbers Common(const Numbers& other) const;

 private:
  std::vector<irs::field_id> _numbers;
};

using NumbersPtr = std::shared_ptr<const Numbers>;

struct LayoutColumn {
  irs::field_id id = 0;
  duckdb::LogicalType type;
  irs::Compression compression = irs::Compression::Default;
};

struct LayoutIndex {
  catalog::Oid oid = 0;
  std::shared_ptr<const IndexForm> form;
  std::shared_ptr<const IndexConfig> config;
};

struct LayoutParts {
  std::vector<LayoutColumn> columns;
  std::vector<irs::field_id> primary;
  std::vector<LayoutIndex> indexes;
  std::vector<KeySpec> keys;
  std::vector<irs::field_id> filled;
};

struct LayoutChange {
  bool AddsNothing() const noexcept {
    return !table && indexes.empty() && filled.empty();
  }

  std::shared_ptr<const catalog::TableDefinition> table;
  std::vector<catalog::ObjectPtr> indexes;
  std::vector<irs::field_id> filled;
};

const LayoutIndex* FindIndex(const LayoutParts& parts,
                             catalog::Oid index) noexcept;

class Layout final {
 public:
  Layout(StoreOptions options,
         std::shared_ptr<const catalog::Definition> definition, bool is_table,
         std::vector<catalog::Oid> rules, LayoutParts committed);
  Layout(std::shared_ptr<const Layout> committed, LayoutParts added);

  const std::shared_ptr<const Layout>& WithoutAdded() const noexcept {
    return _without_added;
  }
  bool IsTable() const noexcept { return _is_table; }
  const StoreOptions& Options() const noexcept { return _options; }
  const std::shared_ptr<const catalog::Definition>& Definition()
    const noexcept {
    return _definition;
  }
  std::span<const catalog::Oid> Rules() const noexcept { return _rules; }
  const LayoutParts& Committed() const noexcept { return _committed; }
  const LayoutParts& Added() const noexcept { return _added; }

  const std::shared_ptr<const IndexConfig>& Config() const noexcept {
    return _config;
  }
  const IndexConfig* CommittedConfig(catalog::Oid index = 0) const noexcept;
  const NumbersPtr& Holds() const noexcept { return _holds; }
  const irs::Scorer* Scorer() const noexcept { return _scorer.get(); }
  const std::vector<irs::SortKey>* Sort() const noexcept {
    return _sort.empty() ? nullptr : &_sort;
  }

  bool Complete(const NumbersPtr& holds) const noexcept {
    return holds == _holds || holds->HasAll(_needs);
  }
  bool HasColumn(irs::field_id column) const noexcept {
    return _columns.Has(column);
  }
  bool HasColumnsOf(const catalog::Definition& definition) const;
  bool ReadsColumn(irs::field_id column) const noexcept;

 private:
  void Finish();

  std::shared_ptr<const Layout> _without_added;
  StoreOptions _options;
  std::shared_ptr<const catalog::Definition> _definition;
  std::vector<catalog::Oid> _rules;
  LayoutParts _committed;
  LayoutParts _added;
  std::shared_ptr<const IndexConfig> _committed_config;
  std::shared_ptr<const IndexConfig> _config;
  std::shared_ptr<const irs::Scorer> _scorer;
  std::vector<irs::SortKey> _sort;
  NumbersPtr _holds;
  Numbers _needs;
  Numbers _columns;
  bool _is_table;
};

using LayoutPtr = std::shared_ptr<const Layout>;

bool IsRule(const catalog::Constraint& constraint) noexcept;
std::vector<KeySpec> KeysOf(const catalog::CatalogVersion& version,
                            const catalog::TableDefinition& table,
                            catalog::Oid oid);
KeySpec UniqueKeyOf(const catalog::Object& index,
                    const catalog::TableDefinition& table);

LayoutPtr MakeLayout(const catalog::CatalogVersion& version,
                     const catalog::Object& relation,
                     const Layout* before = nullptr);
LayoutPtr WithAdded(const LayoutPtr& layout,
                    const catalog::CatalogVersion& version,
                    const catalog::Object& table, const LayoutChange& change);
LayoutPtr WithAddedOf(LayoutPtr layout, const Layout& running);
LayoutPtr Renumbered(const Layout& layout,
                     absl::FunctionRef<catalog::Oid(catalog::Oid)> number);

}  // namespace sdb::search
