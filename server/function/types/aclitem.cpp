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

#include <memory>
#include <optional>
#include <string>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/string.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/system/acl.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/catalog/view.hpp"
#include "server/function/types/cast.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::pg {
namespace {

struct AclitemInputState final : irs::pg::InputState {
  explicit AclitemInputState(const catalog::CatalogView& view) : view{view} {}

  const catalog::CatalogView& view;
};

std::unique_ptr<duckdb::FunctionLocalState> InitAclitemInput(
  duckdb::CastLocalStateParameters& parameters) {
  return std::make_unique<AclitemInputState>(
    ConnectionContext::Get(*parameters.context).View());
}

bool TextToAclitem(duckdb::Vector& source, duckdb::Vector& result,
                   duckdb::idx_t count, duckdb::CastParameters& parameters) {
  const auto& view =
    irs::utils::downCast<AclitemInputState>(*parameters.local_state).view;
  std::string text;
  return irs::pg::ConvertValues<duckdb::string_t, duckdb::string_t>(
    source, result, count, parameters,
    [&](const duckdb::string_t& input, duckdb::string_t& acl) {
      catalog::Grant grant;
      auto error = ParseAcl(input.AsView(), view, false, grant);
      if (!error) {
        text.clear();
        AppendAcl(text, grant, view);
        acl = duckdb::StringVector::AddString(result, text);
      }
      return error;
    });
}

duckdb::BoundCastInfo BindAclitemInput(duckdb::BindCastInput& input,
                                       const duckdb::LogicalType&,
                                       const duckdb::LogicalType&) {
  return input.context
           ? duckdb::BoundCastInfo{TextToAclitem, nullptr, InitAclitemInput}
           : duckdb::BoundCastInfo{nullptr};
}

}  // namespace

void RegisterAclitem(duckdb::CastFunctionSet& casts) {
  irs::pg::RegisterTextInput(casts, irs::pg::ACLITEM(), BindAclitemInput);
}

}  // namespace sdb::pg
