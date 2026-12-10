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

#include <absl/strings/str_cat.h>

#include <iresearch/catalog/catalog.hpp>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <string_view>
#include <utility>

#include "catalog/persistence/blob.h"
#include "connector/functions/tokenizer_functions.h"

namespace sdb::catalog {

std::string PackTokenizerOptions(
  const irs::analysis::TokenizerOptions& config) {
  return persistence::Pack(config);
}

irs::analysis::TokenizerOptions UnpackTokenizerOptions(std::string_view name,
                                                       std::string_view bytes) {
  return persistence::Unpack<irs::analysis::TokenizerOptions>(
    "text search dictionary", name, bytes);
}

std::string BoundPoolKey(const irs::analysis::BoundTokenizerOptions& bound) {
  return absl::StrCat(std::string_view{"\0", 1}, persistence::Pack(bound));
}

void ThrowCrossDatabaseReference(duckdb::ClientContext& context,
                                 const duckdb::CatalogEntry& entry) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("cross-database references are not implemented: \"",
            entry.ParentCatalog().GetName().GetIdentifierName(), ".",
            entry.ParentSchema(context).name.GetIdentifierName(), ".",
            entry.name.GetIdentifierName(), "\""));
}

duckdb::shared_ptr<irs::analysis::TokenizerPool> PoolOf(
  duckdb::DatabaseInstance& db, irs::analysis::BoundTokenizerOptions&& bound) {
  return irs::analysis::TokenizerPool::Get(db, BoundPoolKey(bound),
                                           [&] { return std::move(bound); });
}

duckdb::shared_ptr<irs::analysis::TokenizerPool> PoolOf(
  duckdb::DatabaseInstance& db,
  const irs::analysis::BoundTokenizerOptions& bound) {
  return irs::analysis::TokenizerPool::Get(
    db, BoundPoolKey(bound), [&] { return irs::analysis::Clone(bound); });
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

duckdb::shared_ptr<irs::analysis::TokenizerPool> Tokenizer::Bind(
  duckdb::ClientContext& context, const duckdb::LogicalType& input,
  duckdb::optional_ptr<const duckdb::SchemaCatalogEntry> schema) const {
  {
    const absl::ReaderMutexLock lock{&_mutex};
    if (const auto it = _by_input.find(input.id()); it != _by_input.end()) {
      return it->second;
    }
  }
  auto pool = PoolOf(duckdb::DatabaseInstance::GetDatabase(context),
                     connector::BindOptions(
                       context, irs::analysis::Clone(_config), input, schema));
  const absl::MutexLock lock{&_mutex};
  return _by_input.try_emplace(input.id(), std::move(pool)).first->second;
}

duckdb::shared_ptr<irs::analysis::TokenizerPool> TokenizerCatalogEntry::Bind(
  duckdb::ClientContext& context, const duckdb::LogicalType& input) const {
  return _tokenizer->Bind(context, input, &ParentSchema(context));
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
      []<typename Options>(Options& options) {
        auto fields = irs::utils::FieldsOf(options);
        if constexpr (constexpr auto kCount =
                        std::tuple_size_v<decltype(fields)>;
                      kCount != 0) {
          Options defaults;
          std::get<kCount - 1>(fields) =
            std::move(std::get<kCount - 1>(irs::utils::FieldsOf(defaults)));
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
