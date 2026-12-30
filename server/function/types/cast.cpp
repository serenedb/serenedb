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

#include "iresearch/types/operator/cast.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <iterator>
#include <string>

#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/function/types/cast.hpp"
#include "server/function/types/geometric.hpp"
#include "server/function/types/range.hpp"

namespace irs::pg {
namespace {

bool ReportsInputErrors(const duckdb::LogicalType& type) {
  switch (type.BaseOid()) {
    case 0:
      return type.id() == duckdb::LogicalTypeId::BLOB;
    case kTid:
    case kPgLsn:
    case kMacaddr:
    case kMacaddr8:
    case kInt2Vector:
    case kOidvector:
    case kMoney:
    case kXml:
    case kAclitem:
      return true;
    default:
      return IsRegLike(type) || IsRange(type) || IsMultirange(type) ||
             GeometricOf(type);
  }
}

duckdb::BoundCastInfo TextCast(duckdb::ClientContext& context,
                               const duckdb::LogicalType& type) {
  duckdb::GetCastFunctionInput input{context};
  return duckdb::CastFunctionSet::Get().GetCastFunction(
    duckdb::LogicalType::VARCHAR, type, input);
}

constexpr std::array kStringTypes = {&NAME, &CHARACTERDATA, &SQLIDENTIFIER,
                                     &YESORNO};

template<typename Cast, typename TextCost>
void RegisterInputs(duckdb::CastFunctionSet& casts,
                    const duckdb::LogicalType& type, const Cast& cast,
                    const TextCost& text_cost) {
  for (const auto text : {duckdb::LogicalTypeId::VARCHAR,
                          duckdb::LogicalTypeId::STRING_LITERAL}) {
    const duckdb::LogicalType source{text};
    casts.RegisterCastFunction(source, type, cast(), text_cost(source));
  }
  for (const auto string : kStringTypes) {
    casts.RegisterCastFunction(string(), type, cast(), -1);
  }
}

struct StorageCastData final : duckdb::BoundCastData {
  StorageCastData(duckdb::LogicalType storage, duckdb::BoundCastInfo convert,
                  duckdb::BoundCastInfo check)
    : storage{std::move(storage)},
      convert{std::move(convert)},
      check{std::move(check)} {}

  std::unique_ptr<duckdb::BoundCastData> Copy() const final {
    return std::make_unique<StorageCastData>(storage, convert.Copy(),
                                             check.Copy());
  }

  duckdb::LogicalType storage;
  duckdb::BoundCastInfo convert;
  duckdb::BoundCastInfo check;
};

struct StorageCastState final : duckdb::FunctionLocalState {
  std::unique_ptr<duckdb::FunctionLocalState> convert;
  std::unique_ptr<duckdb::FunctionLocalState> check;
};

std::unique_ptr<duckdb::FunctionLocalState> InitStorageCast(
  duckdb::CastLocalStateParameters& parameters) {
  const auto& data =
    irs::utils::downCast<StorageCastData>(*parameters.cast_data);
  const auto state_of = [&](const duckdb::BoundCastInfo& cast)
    -> std::unique_ptr<duckdb::FunctionLocalState> {
    if (!cast.HasInitLocalState()) {
      return nullptr;
    }
    duckdb::CastLocalStateParameters child{parameters, cast.GetCastData()};
    return cast.InitLocalState(child);
  };
  auto state = std::make_unique<StorageCastState>();
  state->convert = state_of(data.convert);
  state->check = state_of(data.check);
  return state;
}

bool StorageCast(duckdb::Vector& source, duckdb::Vector& result,
                 duckdb::idx_t count, duckdb::CastParameters& parameters) {
  const auto& data =
    irs::utils::downCast<StorageCastData>(*parameters.cast_data);
  const auto& state =
    irs::utils::downCast<StorageCastState>(*parameters.local_state);
  duckdb::Vector storage{data.storage, count};
  duckdb::CastParameters convert{parameters, data.convert.GetCastData(),
                                 state.convert.get()};
  const bool converted = data.convert.Cast(source, storage, count, convert);
  duckdb::CastParameters check{parameters, data.check.GetCastData(),
                               state.check.get()};
  return data.check.Cast(storage, result, count, check) && converted;
}

}  // namespace

TextInput::TextInput(duckdb::ClientContext& context,
                     const duckdb::LogicalType& type)
  : _reports{ReportsInputErrors(type)},
    _cast{TextCast(context, type)},
    _cache{duckdb::Allocator::Get(context), type, 1},
    _source{duckdb::LogicalType::VARCHAR, 1},
    _result{_cache} {
  duckdb::FlatVector::SetSize(_source, 1);
  if (_cast.HasInitLocalState()) {
    duckdb::CastLocalStateParameters parameters{context, _cast.GetCastData()};
    _state = _cast.InitLocalState(parameters);
  }
  SDB_ASSERT(!_reports || _state);
}

bool TextInput::Cast(duckdb::string_t text, std::string* message) {
  _result.ResetFromCache(_cache);
  duckdb::FlatVector::GetDataMutable<duckdb::string_t>(_source)[0] = text;
  if (_reports) {
    irs::utils::downCast<InputState>(*_state).error.reset();
  }
  duckdb::CastParameters parameters{_cast.GetCastData(), false, message,
                                    _state.get()};
  return _cast.Cast(_source, _result, 1, parameters);
}

bool TextInput::Valid(duckdb::string_t text) {
  std::string message;
  return Cast(text, &message);
}

std::optional<irs::pg::SqlErrorData> TextInput::Error(duckdb::string_t text) {
  std::string message;
  if (Cast(text, &message)) {
    return std::nullopt;
  }
  if (!_reports) {
    try {
      Cast(text, nullptr);
    } catch (const irs::InputError& error) {
      return error.Error();
    }
  } else if (auto& error = irs::utils::downCast<InputState>(*_state).error) {
    return std::move(*error);
  }
  return SQL_ERROR_DATA(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                        ERR_MSG(message));
}

std::unique_ptr<duckdb::FunctionLocalState> InitInput(
  duckdb::CastLocalStateParameters&) {
  return std::make_unique<InputState>();
}

void InputError(irs::pg::SqlErrorData&& error,
                duckdb::CastParameters& parameters) {
  if (!parameters.error_message) {
    irs::ThrowSqlError(std::move(error));
  }
  duckdb::HandleCastError::AssignError(error.errmsg, parameters, error.errcode);
  if (!parameters.local_state) {
    return;
  }
  if (auto& state = irs::utils::downCast<InputState>(*parameters.local_state);
      !state.error) {
    state.error = std::move(error);
  }
}

void RegisterTextInput(duckdb::CastFunctionSet& casts,
                       const duckdb::LogicalType& type,
                       duckdb::cast_function_t input,
                       duckdb::init_cast_local_state_t init_local_state) {
  RegisterInputs(
    casts, type,
    [&] { return duckdb::BoundCastInfo{input, nullptr, init_local_state}; },
    [](const duckdb::LogicalType&) -> int64_t { return 50; });
}

void RegisterTextInput(duckdb::CastFunctionSet& casts,
                       const duckdb::LogicalType& type,
                       duckdb::bind_cast_function_t bind) {
  RegisterInputs(
    casts, type, [&] { return bind; },
    [](const duckdb::LogicalType&) -> int64_t { return 50; });
}

void ReplaceTextInput(duckdb::CastFunctionSet& casts,
                      const duckdb::LogicalType& type,
                      duckdb::cast_function_t input) {
  RegisterInputs(
    casts, type,
    [&] { return duckdb::BoundCastInfo{input, nullptr, InitInput}; },
    [&](const duckdb::LogicalType& source) {
      return casts.ImplicitCastCost(source, type);
    });
}

void RequireEveryField(const duckdb::BindCastInput& input,
                       const duckdb::LogicalType& source,
                       const duckdb::LogicalType& target) {
  if (source.id() != duckdb::LogicalTypeId::STRUCT ||
      target.id() != duckdb::LogicalTypeId::STRUCT) {
    return;
  }
  const auto matches = duckdb::MatchFields(target, source);
  if (absl::c_count_if(matches, [](const auto& match) {
        return match.IsValid();
      }) != std::ssize(duckdb::StructType::GetChildTypes(target))) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANNOT_COERCE),
                    ERR_MSG("cannot cast type ", source.ToString(), " to ",
                            target.ToString()),
                    CURSOR_POS(input.query_location));
  }
}

duckdb::BoundCastInfo BindStorageCast(duckdb::BindCastInput& input,
                                      const duckdb::LogicalType& source,
                                      duckdb::LogicalType storage,
                                      duckdb::BoundCastInfo check) {
  auto convert = input.GetCastFunction(source, storage);
  return {StorageCast,
          std::make_unique<StorageCastData>(
            std::move(storage), std::move(convert), std::move(check)),
          InitStorageCast};
}

void RegisterStorageCasts(duckdb::CastFunctionSet& casts,
                          const duckdb::LogicalType& storage,
                          const duckdb::LogicalType& type,
                          duckdb::cast_function_t check,
                          duckdb::bind_cast_function_t bind) {
  casts.RegisterCastFunction(storage, type, check, -1);
  auto sources =
    storage.id() == duckdb::LogicalTypeId::LIST
      ? std::vector{duckdb::LogicalType::LIST(duckdb::LogicalType::ANY),
                    duckdb::LogicalType::ARRAY(duckdb::LogicalType::ANY,
                                               duckdb::optional_idx{})}
      : std::vector{
          duckdb::LogicalType::STRUCT({{"any", duckdb::LogicalType::ANY}}),
          duckdb::LogicalType::TUPLE({duckdb::LogicalType::ANY})};
  sources.push_back(duckdb::LogicalType::JSON());
  sources.push_back(duckdb::LogicalType::VARIANT());
  for (const auto& source : sources) {
    casts.RegisterCastFunction(source, type, bind, -1);
  }
}

}  // namespace irs::pg
