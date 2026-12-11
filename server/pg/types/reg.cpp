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

#include <iresearch/common/vector/vector_iterator.hpp>
#include <iresearch/common/vector_operations/unary_executor.hpp>
#include <iresearch/function/cast/default_casts.hpp>
#include <iresearch/pg/types/cast.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/utils/assert.hpp>
#include <optional>
#include <string_view>

#include "pg/catalog/functions/pg_catalog/regproc.h"
#include "pg/catalog/utils/session.h"

using irs::pg::RegKind;

namespace sdb::pg {
namespace {

struct RegInputState final : irs::pg::InputState {
  explicit RegInputState(duckdb::CastLocalStateParameters& parameters)
    : session{MakeSession(parameters.context.get(), parameters.bound_role,
                          parameters.search_path)} {}

  Session session;
};

duckdb::unique_ptr<duckdb::FunctionLocalState> InitRegInput(
  duckdb::CastLocalStateParameters& parameters) {
  return duckdb::make_uniq<RegInputState>(parameters);
}

duckdb::unique_ptr<duckdb::FunctionLocalState> InitRegCast(
  duckdb::CastLocalStateParameters& parameters) {
  return duckdb::make_uniq<SessionState>(
    parameters.context.get(), parameters.bound_role, parameters.search_path);
}

template<RegKind Kind>
bool TextToReg(duckdb::Vector& source, duckdb::Vector& result,
               duckdb::idx_t count, duckdb::CastParameters& params) {
  const auto& session = params.local_state->Cast<RegInputState>().session;
  SDB_ASSERT(session.context);
  irs::pg::SqlErrorData error;
  bool converted = true;
  duckdb::UnaryExecutor::Execute<duckdb::string_t, int64_t>(
    source, result, count,
    [&](duckdb::string_t text) -> std::optional<int64_t> {
      if (const auto oid = RegIn(session, Kind, text.AsView(),
                                 params.error_message ? &error : nullptr)) {
        return static_cast<int64_t>(*oid);
      }
      InputError(std::move(error), params);
      converted = false;
      return std::nullopt;
    });
  return converted;
}

template<RegKind Kind>
bool RegToText(duckdb::Vector& source, duckdb::Vector& result,
               duckdb::idx_t count, duckdb::CastParameters& params) {
  const auto& session = params.local_state->Cast<SessionState>().session;
  auto src = source.Values<int64_t>();
  auto* dst_data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
  auto& dst_validity = duckdb::FlatVector::ValidityMutable(result);
  auto& heap = duckdb::StringVector::GetStringHeap(result);
  for (duckdb::idx_t i = 0; i < count; i++) {
    auto value = src[i];
    if (!value.IsValid()) {
      dst_validity.SetInvalid(i);
      continue;
    }
    const auto text =
      RegOut(session, Kind, static_cast<uint64_t>(value.GetValue()));
    dst_data[i] = heap.AddString(text.data(), text.size());
  }
  return true;
}

template<RegKind Kind>
void RegisterRegCasts(duckdb::CastFunctionSet& casts,
                      const duckdb::LogicalType& reg) {
  irs::pg::RegisterTextInput(casts, reg, TextToReg<Kind>, InitRegInput);
  casts.RegisterCastFunction(
    reg, duckdb::LogicalType::VARCHAR,
    duckdb::BoundCastInfo(RegToText<Kind>, nullptr, InitRegCast), 50);
  casts.RegisterCastFunction(
    irs::pg::OID(), reg,
    duckdb::BoundCastInfo(duckdb::DefaultCasts::ReinterpretCast), 1);
  casts.RegisterCastFunction(
    reg, irs::pg::OID(),
    duckdb::BoundCastInfo(duckdb::DefaultCasts::ReinterpretCast), 1);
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
