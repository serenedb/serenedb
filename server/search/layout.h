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

#include <iresearch/common/types.hpp>
#include <iresearch/types.hpp>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "catalog/definition.h"
#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/version.h"
#include "search/index_form.h"
#include "search/key_spec.h"
#include "search/store_options.h"

namespace sdb::search {

class Numbers final {
 public:
  Numbers() = default;
  explicit Numbers(std::vector<irs::field_id> numbers);

  bool Has(irs::field_id number) const noexcept;
  bool HasAll(const Numbers& other) const noexcept;
  std::span<const irs::field_id> All() const noexcept { return _numbers; }

 private:
  std::vector<irs::field_id> _numbers;
};

using NumbersPtr = std::shared_ptr<const Numbers>;

struct LayoutColumn {
  irs::field_id id = 0;
  duckdb::LogicalType type;
  DeclaredCodec codec;
};

struct LayoutIndex {
  catalog::Oid oid = 0;
  std::shared_ptr<const IndexForm> form;
  std::shared_ptr<const IndexConfig> config;
};

struct LayoutChange {
  std::shared_ptr<const catalog::TableDefinition> table;
  std::vector<LayoutIndex> indexes;
  std::vector<irs::field_id> filled;
};

struct LayoutParts {
  bool Empty() const noexcept {
    return columns.empty() && rules.empty() && indexes.empty() && keys.empty();
  }

  std::vector<LayoutColumn> columns;
  std::vector<catalog::Oid> rules;
  std::vector<LayoutIndex> indexes;
  std::vector<KeySpec> keys;
  std::vector<irs::field_id> filled;
};

class Layout final {
 public:
  Layout(StoreOptions options,
         std::shared_ptr<const catalog::Definition> definition,
         LayoutParts committed, LayoutParts added);

  std::shared_ptr<const Layout> With(LayoutParts added) const;
  std::shared_ptr<const Layout> WithoutAdded() const;

  const StoreOptions& Options() const noexcept { return _options; }
  const std::shared_ptr<const catalog::Definition>& Definition()
    const noexcept {
    return _definition;
  }

  const LayoutParts& Committed() const noexcept { return _committed; }
  const LayoutParts& Added() const noexcept { return _added; }

  const std::shared_ptr<const IndexConfig>& Config() const noexcept {
    return _config;
  }
  const std::shared_ptr<const IndexConfig>& CommittedConfig() const noexcept {
    return _committed_config;
  }
  const NumbersPtr& Holds() const noexcept { return _holds; }
  const NumbersPtr& Needs() const noexcept { return _needs; }
  const Numbers& Rules() const noexcept { return _rules; }

  bool Complete(const NumbersPtr& holds) const noexcept {
    return holds == _holds || holds->HasAll(*_needs);
  }
  bool ReadsColumn(irs::field_id column) const noexcept;

 private:
  StoreOptions _options;
  std::shared_ptr<const catalog::Definition> _definition;
  LayoutParts _committed;
  LayoutParts _added;
  std::shared_ptr<const IndexConfig> _config;
  std::shared_ptr<const IndexConfig> _committed_config;
  NumbersPtr _holds;
  NumbersPtr _needs;
  Numbers _rules;
};

using LayoutPtr = std::shared_ptr<const Layout>;

std::shared_ptr<const IndexConfig> MakeConfig(const IndexForm& form,
                                              const StoreOptions& options);
LayoutIndex MakeLayoutIndex(const catalog::Object& index);

std::vector<KeySpec> KeysOf(const catalog::CatalogVersion& version,
                            catalog::Oid table,
                            const catalog::TableDefinition& definition);
LayoutPtr MakeLayout(const catalog::CatalogVersion& version,
                     const catalog::Object& relation);
LayoutParts AddedBy(const catalog::CatalogVersion& version, catalog::Oid table,
                    const Layout& layout, const LayoutChange& change);
Numbers DroppedBy(const Layout& before, const Layout& after);

Numbers KnownBy(const catalog::TableDefinition& definition);

}  // namespace sdb::search
