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

#include <cstdint>
#include <iresearch/analysis/tokenizer_config.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/index/column_info.hpp>
#include <iresearch/search/scorers/scorer_options.hpp>
#include <iresearch/types.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "search/search_analyzer_impl.h"

namespace sdb::search {

enum class PkColumnKind : uint8_t {
  None = 0,
  Has = 1,
  Unable = 2,
};

struct FormKey {
  irs::field_id field = irs::field_limits::invalid();
  irs::field_id column = irs::field_limits::invalid();
  duckdb::LogicalType type;
  std::string expression;
};

struct FormField {
  irs::field_id synthetic_column = irs::field_limits::invalid();
  Features features;
  bool store_values = false;
  bool term_dictionary = false;
  bool whole_value = false;
  bool is_keyword = false;
  irs::ColumnOptions column_options;
  std::shared_ptr<irs::analysis::BoundTokenizerOptions> tokenizer;
};

struct UniqueForm {
  irs::field_id field = irs::field_limits::invalid();
  std::vector<irs::field_id> columns;
  std::vector<std::string> expressions;
};

struct IndexForm {
  PkColumnKind pk = PkColumnKind::Has;
  std::vector<FormKey> keys;
  irs::containers::NodeHashMap<irs::field_id, FormField> fields;
  std::optional<irs::ScorerOptions> top_k_scorer;
  std::optional<UniqueForm> unique;
};

}  // namespace sdb::search
