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

#include "server/function/types/reg.hpp"

#include <memory>
#include <optional>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/string.hpp"
#include "server/catalog/pg_catalog/functions/regproc.hpp"
#include "server/catalog/system/session.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/function/types/cast.hpp"

using irs::pg::RegKind;

namespace sdb::pg {
namespace {

struct RegInputState final : irs::pg::InputState {
  RegInputState(duckdb::ClientContext& context, const catalog::RunScope* scope)
    : session{context, scope} {}

  Session session;
};

struct RegOutputState final : duckdb::FunctionLocalState {
  RegOutputState(duckdb::ClientContext& context, const catalog::RunScope* scope)
    : texts{context, scope} {}

  RegTexts texts;
};

std::unique_ptr<duckdb::FunctionLocalState> InitRegInput(
  duckdb::CastLocalStateParameters& parameters) {
  return std::make_unique<RegInputState>(
    *parameters.context,
    static_cast<const catalog::RunScope*>(parameters.scope));
}

std::unique_ptr<duckdb::FunctionLocalState> InitRegOutput(
  duckdb::CastLocalStateParameters& parameters) {
  return std::make_unique<RegOutputState>(
    *parameters.context,
    static_cast<const catalog::RunScope*>(parameters.scope));
}

template<RegKind Kind>
bool TextToReg(duckdb::Vector& source, duckdb::Vector& result,
               duckdb::idx_t count, duckdb::CastParameters& parameters) {
  const auto& session =
    irs::utils::downCast<RegInputState>(*parameters.local_state).session;
  irs::pg::SqlErrorData error;
  bool converted = true;
  duckdb::UnaryExecutor::Execute<duckdb::string_t, int64_t>(
    source, result, count,
    [&](const duckdb::string_t& text) -> std::optional<int64_t> {
      if (const auto oid = RegIn(session, Kind, text.AsView(),
                                 parameters.error_message ? &error : nullptr)) {
        return static_cast<int64_t>(*oid);
      }
      InputError(std::move(error), parameters);
      converted = false;
      return std::nullopt;
    });
  return converted;
}

template<RegKind Kind>
bool RegToText(duckdb::Vector& source, duckdb::Vector& result,
               duckdb::idx_t count, duckdb::CastParameters& parameters) {
  auto& texts =
    irs::utils::downCast<RegOutputState>(*parameters.local_state).texts;
  duckdb::UnaryExecutor::Execute<int64_t, duckdb::string_t>(
    source, result, count, [&](int64_t oid) {
      return duckdb::StringVector::AddString(
        result, texts.Of(Kind, static_cast<uint64_t>(oid)));
    });
  return true;
}

template<auto Convert, auto Init>
duckdb::BoundCastInfo BindRegCast(duckdb::BindCastInput& input,
                                  const duckdb::LogicalType&,
                                  const duckdb::LogicalType&) {
  return input.context ? duckdb::BoundCastInfo{Convert, nullptr, Init}
                       : duckdb::BoundCastInfo{nullptr};
}

template<RegKind Kind>
void RegisterRegCasts(duckdb::CastFunctionSet& casts,
                      const duckdb::LogicalType& reg) {
  const auto oid = irs::pg::OID();
  irs::pg::RegisterTextInput(casts, reg,
                             BindRegCast<TextToReg<Kind>, InitRegInput>);
  casts.RegisterCastFunction(reg, duckdb::LogicalType::VARCHAR,
                             BindRegCast<RegToText<Kind>, InitRegOutput>, 50);
  casts.RegisterCastFunction(
    oid, reg, duckdb::BoundCastInfo{duckdb::DefaultCasts::ReinterpretCast}, 1);
  casts.RegisterCastFunction(
    reg, oid, duckdb::BoundCastInfo{duckdb::DefaultCasts::ReinterpretCast}, 1);
}

}  // namespace

void RegisterRegTypes(duckdb::CastFunctionSet& casts) {
  RegisterRegCasts<RegKind::Proc>(casts, irs::pg::REGPROC());
  RegisterRegCasts<RegKind::Procedure>(casts, irs::pg::REGPROCEDURE());
  RegisterRegCasts<RegKind::Oper>(casts, irs::pg::REGOPER());
  RegisterRegCasts<RegKind::Operator>(casts, irs::pg::REGOPERATOR());
  RegisterRegCasts<RegKind::Class>(casts, irs::pg::REGCLASS());
  RegisterRegCasts<RegKind::Type>(casts, irs::pg::REGTYPE());
  RegisterRegCasts<RegKind::Collation>(casts, irs::pg::REGCOLLATION());
  RegisterRegCasts<RegKind::Config>(casts, irs::pg::REGCONFIG());
  RegisterRegCasts<RegKind::Dictionary>(casts, irs::pg::REGDICTIONARY());
  RegisterRegCasts<RegKind::Role>(casts, irs::pg::REGROLE());
  RegisterRegCasts<RegKind::Namespace>(casts, irs::pg::REGNAMESPACE());
}

}  // namespace sdb::pg
