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

#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/executor/variadic.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/catalog/pg_catalog/functions/regproc.hpp"
#include "server/catalog/system/function_registry.hpp"
#include "server/catalog/system/session.hpp"
#include "server/function/types/cast.hpp"
#include "server/planner/binder.hpp"

namespace sdb::pg {
namespace {

class InputCheck final : public duckdb::FunctionLocalState {
 public:
  InputCheck(duckdb::ClientContext& context, const catalog::RunScope* scope)
    : _session{context, scope} {}

  irs::pg::TextInput& Input(std::string_view type) {
    if (!_input || type != _type) {
      RegIn(_session, irs::pg::RegKind::Type, type, nullptr);
      const auto binder = duckdb::Binder::CreateBinder(*_session.context);
      binder->Enter(binder->NewScope(_session.lookup));
      _input.emplace(*_session.context, binder->GetNamedType(type));
      _type = type;
    }
    return *_input;
  }

 private:
  Session _session;
  std::string _type;
  std::optional<irs::pg::TextInput> _input;
};

std::unique_ptr<duckdb::FunctionLocalState> InitInputCheck(
  duckdb::ExpressionState& state, const duckdb::BoundFunctionExpression& expr,
  duckdb::FunctionData*) {
  return std::make_unique<InputCheck>(state.GetContext(), expr.Scope().get());
}

InputCheck& InputCheckOf(duckdb::ExpressionState& state) {
  return irs::utils::downCast<InputCheck>(
    *duckdb::ExecuteFunctionState::GetFunctionState(state));
}

void InputIsValidFunction(duckdb::DataChunk& args,
                          duckdb::ExpressionState& state,
                          duckdb::Vector& result) {
  auto& check = InputCheckOf(state);
  duckdb::VariadicExecutor::Execute<bool, duckdb::string_t, duckdb::string_t>(
    args, result,
    [&](const duckdb::string_t& text, const duckdb::string_t& type) {
      return check.Input(type.AsView()).Valid(text);
    });
}

void WriteNonEmpty(duckdb::VectorWriter<duckdb::string_t>& writer,
                   std::string_view text) {
  if (text.empty()) {
    writer.WriteNull();
  } else {
    writer.WriteValue(duckdb::string_t{text});
  }
}

void InputErrorInfoFunction(duckdb::DataChunk& args,
                            duckdb::ExpressionState& state,
                            duckdb::Vector& result) {
  auto& check = InputCheckOf(state);
  const auto texts = args.data[0].Values<duckdb::string_t>();
  const auto types = args.data[1].Values<duckdb::string_t>();
  auto writer = duckdb::FlatVector::Writer<duckdb::VectorStructType<
    duckdb::string_t, duckdb::string_t, duckdb::string_t, duckdb::string_t>>(
    result, args.size());
  for (duckdb::idx_t row = 0; row < args.size(); ++row) {
    const auto text = texts[row];
    const auto type = types[row];
    if (!text.IsValid() || !type.IsValid()) {
      writer.WriteNull();
      continue;
    }
    const auto error =
      check.Input(type.GetValue().AsView()).Error(text.GetValue());
    writer.WriteValue([&](auto& message, auto& detail, auto& hint,
                          auto& sql_error_code) {
      if (!error) {
        message.WriteNull();
        detail.WriteNull();
        hint.WriteNull();
        sql_error_code.WriteNull();
        return;
      }
      message.WriteValue(duckdb::string_t{error->errmsg});
      WriteNonEmpty(detail, error->errdetail);
      WriteNonEmpty(hint, error->errhint);
      char code[irs::pg::kSqlStateSize];
      irs::pg::UnpackSqlState(code, error->errcode);
      sql_error_code.WriteValue(duckdb::string_t{code, irs::pg::kSqlStateSize});
    });
  }
}

}  // namespace

void RegisterInputCheckFunctions(duckdb::BuiltinFunctions& loader) {
  const duckdb::LogicalType text{duckdb::LogicalType::VARCHAR};
  duckdb::ScalarFunction is_valid{{text, text},
                                  duckdb::LogicalType::BOOLEAN,
                                  InputIsValidFunction,
                                  nullptr,
                                  nullptr,
                                  InitInputCheck};
  duckdb::ScalarFunction error_info{{text, text},
                                    duckdb::LogicalType::STRUCT({
                                      {"message", text},
                                      {"detail", text},
                                      {"hint", text},
                                      {"sql_error_code", text},
                                    }),
                                    InputErrorInfoFunction,
                                    nullptr,
                                    nullptr,
                                    InitInputCheck};
  error_info.GetSignature().SetRecordResult();
  RegisterScalars(loader, {
                            {.name = "pg_input_is_valid",
                             .function = std::move(is_valid),
                             .fallible = true},
                            {.name = "pg_input_error_info",
                             .function = std::move(error_info),
                             .fallible = true},
                          });
}

}  // namespace sdb::pg
