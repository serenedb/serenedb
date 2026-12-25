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

#include "pg/types/reg.h"

#include <array>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector_operations/unary_executor.hpp>
#include <iresearch/function/cast/default_casts.hpp>
#include <iresearch/pg/types/cast.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <memory>
#include <optional>

#include "pg/catalog/functions/pg_catalog/regproc.h"
#include "pg/catalog/utils/session.h"

using irs::pg::RegKind;

namespace sdb::pg {
namespace {

struct RegInputState final : irs::pg::InputState {
  RegInputState(duckdb::ClientContext& context, const catalog::RunScope* scope)
    : session{context, scope} {}

  Session session;
};

struct WrittenReg {
  int64_t oid = 0;
  duckdb::string_t text;
};

std::unique_ptr<duckdb::FunctionLocalState> InitRegInput(
  duckdb::CastLocalStateParameters& parameters) {
  return std::make_unique<RegInputState>(*parameters.context, parameters.scope);
}

std::unique_ptr<duckdb::FunctionLocalState> InitRegOutput(
  duckdb::CastLocalStateParameters& parameters) {
  return std::make_unique<SessionState>(*parameters.context, parameters.scope);
}

template<RegKind Kind>
bool TextToReg(duckdb::Vector& source, duckdb::Vector& result,
               duckdb::idx_t count, duckdb::CastParameters& parameters) {
  const auto& session = parameters.local_state->Cast<RegInputState>().session;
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
  const auto& session = parameters.local_state->Cast<SessionState>().session;
  std::array<WrittenReg, 64> written{};
  duckdb::UnaryExecutor::Execute<int64_t, duckdb::string_t>(
    source, result, count, [&](int64_t oid) {
      auto& same = written[static_cast<uint64_t>(oid) % written.size()];
      if (same.oid != oid || oid == 0) {
        const auto text = RegOut(session, Kind, static_cast<uint64_t>(oid));
        same = {
          .oid = oid,
          .text = duckdb::StringVector::AddString(result, AsView(text)),
        };
      }
      return same.text;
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
