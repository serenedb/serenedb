////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <duckdb/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <duckdb/parser/parsed_data/create_tokenizer_info.hpp>
#include <iresearch/analysis/tokenizer_config.hpp>
#include <iresearch/utils/containers/stable_vector.hpp>

#include "pg/options_parser.h"

namespace sdb::pg {

void CompileTokenizer(duckdb::ClientContext& context,
                      const duckdb::SchemaCatalogEntry& schema,
                      duckdb::CreateTokenizerInfo& info);

using TokenizerOptionsList =
  irs::containers::StableVector<irs::analysis::TokenizerOptions>;

irs::analysis::TokenizerOptions BuildStage(std::string_view type,
                                           Options options,
                                           TokenizerOptionsList children,
                                           std::string_view operation);

}  // namespace sdb::pg
