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

#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/parsed_data/create_dictionary_info.hpp>
#include <iresearch/parser/parsed_data/create_index_info.hpp>
#include <memory>
#include <string_view>

#include "catalog/definition.hpp"

namespace sdb::replication {

std::unique_ptr<duckdb::CreateIndexInfo> ParseIndex(
  const catalog::PublishedTable& table, std::string_view definition);

std::unique_ptr<duckdb::CreateDictionaryInfo> MissingDictionary(
  duckdb::ClientContext& context, const catalog::PublishedTable& table,
  const duckdb::ParsedIndexKey& key);

}  // namespace sdb::replication
