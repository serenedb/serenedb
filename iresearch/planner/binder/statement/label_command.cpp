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

#include "iresearch/planner/binder/statement/label_command.hpp"

#include <string>
#include <vector>

#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/vector/unified_vector_format.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

struct Labels final : GlobalSinkState {
  irs::containers::NodeHashSet<std::string> seen;
  std::vector<std::string_view> in_order;
};

}  // namespace

std::unique_ptr<GlobalSinkState> LabelCommand::Begin(ClientContext&) const {
  return std::make_unique<Labels>();
}

void LabelCommand::Take(GlobalSinkState& state, DataChunk& chunk) const {
  auto& taken = irs::utils::downCast<Labels>(state);
  UnifiedVectorFormat format;
  chunk.data[0].ToUnifiedFormat(format);
  const auto* values = UnifiedVectorFormat::GetData<string_t>(format);
  for (idx_t i = 0; i != chunk.size(); ++i) {
    const auto row = format.sel->get_index(i);
    if (!format.validity.RowIsValid(row)) {
      continue;
    }
    if (const auto [it, added] = taken.seen.emplace(values[row].AsView());
        added) {
      taken.in_order.push_back(*it);
    }
  }
}

std::span<const std::string_view> LabelCommand::LabelsOf(
  const GlobalSinkState& taken) {
  return irs::utils::downCast<Labels>(taken).in_order;
}

}  // namespace duckdb
