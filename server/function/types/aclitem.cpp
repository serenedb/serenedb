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

#include "server/function/types/aclitem.hpp"

#include "iresearch/vector/executor/unary.hpp"
#include "server/function/types/cast.hpp"
#include "server/catalog/types/logical.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include <optional>
#include <string>

#include "server/catalog/store/cluster.hpp"
#include "server/execution/dml/insert_limits.hpp"
#include "server/catalog/system/acl.hpp"

namespace sdb::pg {
namespace {

struct AclitemInputState final : irs::pg::InputState {
  explicit AclitemInputState(duckdb::ClientContext* context)
    : roles{catalog::RolesOf(context)} {}

  std::shared_ptr<const duckdb::SecuritySnapshot> roles;
};

std::unique_ptr<duckdb::FunctionLocalState> InitAclitemInput(
  duckdb::CastLocalStateParameters& parameters) {
  return std::make_unique<AclitemInputState>(parameters.context.get());
}

bool TextToAclitem(duckdb::Vector& source, duckdb::Vector& result,
                   duckdb::idx_t count, duckdb::CastParameters& parameters) {
  const auto& roles = parameters.local_state->Cast<AclitemInputState>().roles;
  SDB_ASSERT(roles);
  bool converted = true;
  std::string text;
  auto& heap = duckdb::StringVector::GetStringHeap(result);
  duckdb::UnaryExecutor::Execute<duckdb::string_t, duckdb::string_t>(
    source, result, count,
    [&](duckdb::string_t input) -> std::optional<duckdb::string_t> {
      duckdb::AclItem item{};
      if (auto error = ParseAcl(input.AsView(), *roles, false, item)) {
        InputError(std::move(*error), parameters);
        converted = false;
        return std::nullopt;
      }
      text.clear();
      AppendAcl(text, item, *roles);
      return heap.AddString(text);
    });
  return converted;
}

}  // namespace

void RegisterAclitem(duckdb::CastFunctionSet& casts) {
  irs::pg::RegisterTextInput(casts, irs::pg::ACLITEM(), TextToAclitem,
                             InitAclitemInput);
}

}  // namespace sdb::pg
