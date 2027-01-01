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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/tokenizer/config.hpp"
#include "server/catalog/tokenizer/features.hpp"
#include "server/catalog/tokenizer/options_parser.hpp"
#include "server/catalog/tokenizer/pool.hpp"
#include "server/parser/parsed_expression.hpp"

namespace sdb::pg {

class Dictionary final : public catalog::Running {
 public:
  std::shared_ptr<irs::analysis::TokenizerPool> Bind(
    duckdb::ClientContext& context, const catalog::Object& dictionary,
    const duckdb::LogicalType& input) ABSL_LOCKS_EXCLUDED(_mutex);

 private:
  absl::Mutex _mutex;
  irs::containers::FlatHashMap<duckdb::LogicalTypeId,
                               std::shared_ptr<irs::analysis::TokenizerPool>>
    _by_input ABSL_GUARDED_BY(_mutex);
};

std::shared_ptr<irs::analysis::TokenizerPool> PoolOf(
  duckdb::ClientContext& context, const catalog::Object& dictionary,
  const duckdb::LogicalType& input);

irs::analysis::TokenizerOptions OptionsOf(duckdb::ClientContext& context,
                                          const catalog::Object& dictionary);

search::Features FeaturesOf(const catalog::DictionaryDefinition& dictionary);

catalog::DictionaryDefinition CompileDictionary(
  duckdb::ClientContext& context,
  std::unique_ptr<duckdb::ParsedExpression> stages,
  const catalog::Options& features);

using TokenizerOptionsList =
  std::vector<std::unique_ptr<irs::analysis::TokenizerOptions>>;

irs::analysis::TokenizerOptions BuildStage(std::string_view type,
                                           Options options,
                                           TokenizerOptionsList children,
                                           std::string_view operation);

struct Stopwords {
  std::string words;
  bool hex = false;
};

Stopwords StopwordsOf(const duckdb::Value& words, const duckdb::Value& path,
                      const duckdb::Value& hex);

}  // namespace sdb::pg
