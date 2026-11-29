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

#include "catalog/entry/tokenizer.h"

#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <duckdb/common/fault_points.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <string_view>
#include <utility>

#include "catalog/persistence/blob.h"
#include "connector/index_expression.hpp"

namespace sdb::catalog {

std::string PackTokenizerOptions(
  const irs::analysis::TokenizerOptions& config) {
  return persistence::Pack(config);
}

std::string PackTokenizerOptions(
  const irs::analysis::BoundTokenizerOptions& config) {
  return persistence::Pack(config);
}

irs::analysis::TokenizerOptions UnpackTokenizerOptions(std::string_view name,
                                                       std::string_view bytes) {
  return persistence::Unpack<irs::analysis::TokenizerOptions>(
    "text search dictionary", name, bytes);
}

irs::analysis::BoundTokenizerOptions UnpackBoundOptions(
  std::string_view name, std::string_view bytes) {
  return persistence::Unpack<irs::analysis::BoundTokenizerOptions>(
    "text search dictionary", name, bytes);
}

TokenizerCatalogEntry::TokenizerCatalogEntry(duckdb::Catalog& catalog,
                                             duckdb::SchemaCatalogEntry& schema,
                                             duckdb::CreateTokenizerInfo& info)
  : duckdb::StandardEntry{duckdb::CatalogType::TOKENIZER_ENTRY, schema, catalog,
                          info.GetQualifiedName().Name(), info.oid},
    _tokenizer{std::make_shared<Tokenizer>(
      search::Features{static_cast<irs::IndexFeatures>(info.features)},
      UnpackTokenizerOptions(info.GetQualifiedName().Name().GetIdentifierName(),
                             info.config))},
    _definition{info.definition} {
  comment = info.comment;
  tags = info.tags;
  dependencies = info.dependencies;
  permissions = info.permissions;
}

TokenizerBinding::TokenizerWrapper TokenizerBinding::Acquire(
  duckdb::ClientContext& context) const {
  irs::analysis::Tokenizer::ptr analyzer;
  {
    const absl::MutexLock lock{&_mutex};
    if (!_pool.empty()) {
      analyzer = std::move(_pool.back());
      _pool.pop_back();
    }
  }
  if (!analyzer) {
    analyzer = irs::analysis::CreateTokenizer(
      _config, irs::DuckDBEngine::Instance().instance().GetSharedObjectCache());
  }
  TokenizerWrapper wrapper{analyzer.release(), Deleter{shared_from_this()}};
  wrapper->Bind(context);
  return wrapper;
}

void TokenizerBinding::Release(
  irs::analysis::Tokenizer::ptr analyzer) const noexcept {
  analyzer->Unbind();
  const absl::MutexLock lock{&_mutex};
  _pool.emplace_back(std::move(analyzer));
}

TokenizerBindingRef Tokenizer::Bind(duckdb::ClientContext& context,
                                    const duckdb::LogicalType& input) const {
  {
    const absl::ReaderMutexLock lock{&_mutex};
    if (const auto it = _by_input.find(input.id()); it != _by_input.end()) {
      return it->second;
    }
  }
  irs::analysis::BindContext ctx{
    .client = context,
    .row_alone = connector::ComputedFromRowAlone,
  };
  auto bound =
    irs::analysis::BindConfig(irs::analysis::Clone(_config), input, ctx);
  auto packed = PackTokenizerOptions(bound);
  auto binding = Intern(std::move(packed), std::move(bound));
  const absl::MutexLock lock{&_mutex};
  return _by_input.try_emplace(input.id(), std::move(binding)).first->second;
}

TokenizerBindingRef Tokenizer::Intern(std::string_view name,
                                      std::string_view bound) const {
  {
    const absl::ReaderMutexLock lock{&_mutex};
    if (const auto it = _bindings.find(bound); it != _bindings.end()) {
      return it->second;
    }
  }
  return Intern(std::string{bound}, UnpackBoundOptions(name, bound));
}

TokenizerBindingRef Tokenizer::Intern(
  std::string packed, irs::analysis::BoundTokenizerOptions bound) const {
  const absl::MutexLock lock{&_mutex};
  auto& binding = _bindings[std::move(packed)];
  if (!binding) {
    binding = std::make_shared<TokenizerBinding>(std::move(bound));
  }
  return binding;
}

duckdb::unique_ptr<duckdb::CreateInfo> TokenizerCatalogEntry::GetInfo() const {
  auto info = duckdb::make_uniq<duckdb::CreateTokenizerInfo>();
  info->SetQualifiedName(GetQualifiedName(name));
  info->features = std::to_underlying(GetFeatures().GetIndexFeatures());
  info->config = PackTokenizerOptions(Config());
  info->definition = _definition;
  SDB_IF_FAILURE("tokenizer_config_without_last_option") {
    auto older = irs::analysis::Clone(Config());
    std::visit(
      [](auto& options) {
        auto fields = irs::utils::FieldsOf(options);
        if constexpr (constexpr auto kCount =
                        std::tuple_size_v<decltype(fields)>;
                      kCount != 0) {
          auto& last = std::get<kCount - 1>(fields);
          last = std::remove_cvref_t<decltype(last)>{};
        }
      },
      older.config);
    info->config = PackTokenizerOptions(older);
  }
  info->comment = comment;
  info->tags = tags;
  info->dependencies = dependencies;
  return std::move(info);
}

duckdb::unique_ptr<duckdb::CatalogEntry> TokenizerCatalogEntry::Copy(
  duckdb::ClientContext& context) const {
  auto info = GetInfo();
  return duckdb::make_uniq<TokenizerCatalogEntry>(
    catalog, ParentSchema(context), info->Cast<duckdb::CreateTokenizerInfo>());
}

}  // namespace sdb::catalog
