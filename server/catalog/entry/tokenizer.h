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

#include <absl/synchronization/mutex.h>

#include <iresearch/analysis/tokenizer.hpp>
#include <iresearch/analysis/tokenizer_config.hpp>
#include <iresearch/analysis/tokenizer_pool.hpp>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/catalog/standard_entry.hpp>
#include <iresearch/parser/parsed_data/create_tokenizer_info.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <memory>
#include <string>
#include <string_view>

#include "search/search_analyzer_impl.h"

namespace sdb::catalog {

std::string PackTokenizerOptions(const irs::analysis::TokenizerOptions& config);

irs::analysis::TokenizerOptions UnpackTokenizerOptions(std::string_view name,
                                                       std::string_view bytes);

std::string BoundPoolKey(const irs::analysis::BoundTokenizerOptions& bound);

[[noreturn]] void ThrowCrossDatabaseReference(
  duckdb::ClientContext& context, const duckdb::CatalogEntry& entry);

duckdb::shared_ptr<irs::analysis::TokenizerPool> PoolOf(
  duckdb::DatabaseInstance& db, irs::analysis::BoundTokenizerOptions&& bound);

duckdb::shared_ptr<irs::analysis::TokenizerPool> PoolOf(
  duckdb::DatabaseInstance& db,
  const irs::analysis::BoundTokenizerOptions& bound);

class Tokenizer final {
 public:
  using Deleter = irs::analysis::TokenizerPool::Deleter;
  using TokenizerWrapper = irs::analysis::TokenizerPool::Lease;

  Tokenizer(search::Features features, irs::analysis::TokenizerOptions config)
    : _config{std::move(config)}, _features{features} {}

  duckdb::shared_ptr<irs::analysis::TokenizerPool> Bind(
    duckdb::ClientContext& context, const duckdb::LogicalType& input,
    duckdb::optional_ptr<const duckdb::SchemaCatalogEntry> schema =
      nullptr) const;

  const irs::analysis::TokenizerOptions& Config() const noexcept {
    return _config;
  }

  search::Features GetFeatures() const noexcept { return _features; }

 private:
  irs::analysis::TokenizerOptions _config;
  search::Features _features;
  mutable absl::Mutex _mutex;
  mutable irs::containers::FlatHashMap<
    duckdb::LogicalTypeId, duckdb::shared_ptr<irs::analysis::TokenizerPool>>
    _by_input ABSL_GUARDED_BY(_mutex);
};

using TokenizerRef = std::shared_ptr<const Tokenizer>;

class TokenizerCatalogEntry final : public duckdb::StandardEntry {
 public:
  static constexpr duckdb::CatalogType Type =
    duckdb::CatalogType::TOKENIZER_ENTRY;
  static constexpr const char* Name = "tokenizer";

  TokenizerCatalogEntry(duckdb::Catalog& catalog,
                        duckdb::SchemaCatalogEntry& schema,
                        duckdb::CreateTokenizerInfo& info);

  const TokenizerRef& GetTokenizer() const noexcept { return _tokenizer; }

  duckdb::shared_ptr<irs::analysis::TokenizerPool> Bind(
    duckdb::ClientContext& context, const duckdb::LogicalType& input) const;

  const irs::analysis::TokenizerOptions& Config() const noexcept {
    return _tokenizer->Config();
  }

  const std::string& Definition() const noexcept { return _definition; }

  search::Features GetFeatures() const noexcept {
    return _tokenizer->GetFeatures();
  }

  duckdb::unique_ptr<duckdb::CatalogEntry> Copy(
    duckdb::ClientContext& context) const final;
  duckdb::unique_ptr<duckdb::CreateInfo> GetInfo() const final;
  std::string ToSQL() const final { return GetInfo()->ToString(); }

 private:
  TokenizerRef _tokenizer;
  std::string _definition;
};

}  // namespace sdb::catalog
