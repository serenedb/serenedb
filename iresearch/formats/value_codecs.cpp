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

#include "iresearch/formats/value_codecs.hpp"

#include <absl/strings/match.h>

#include "iresearch/common/string_util.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/pg/pg_value_decoder.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"

namespace duckdb {
namespace {

class CastDecoder final : public ValueDecoder {
 public:
  explicit CastDecoder(ClientContext& context_p) : context(context_p) {}

  bool Decode(Vector& text, Vector& out, idx_t offset, idx_t count,
              ErrorData& error) final {
    std::string message;
    Vector slice(text, offset, offset + count);
    Vector result(out.GetType(), count);
    const bool cast = VectorOperations::TryCast(context, slice, result, count,
                                                &message, false, true);
    result.Flatten();
    if (out.GetType().InternalType() == PhysicalType::VARCHAR) {
      const auto values = FlatVector::GetData<string_t>(result);
      const auto& validity = FlatVector::Validity(result);
      auto target = FlatVector::GetDataMutable<string_t>(out);
      for (idx_t row = 0; row < count; row++) {
        if (validity.RowIsValid(row)) {
          target[offset + row] = values[row];
        } else {
          FlatVector::SetNull(out, offset + row, true);
        }
      }
      StringVector::AddHeapReference(out, result);
    } else {
      VectorOperations::Copy(result, out, count, 0, offset);
    }
    if (cast) {
      return true;
    }
    error = ErrorData(ExceptionType::CONVERSION, message);
    return false;
  }

 private:
  ClientContext& context;
};

std::unique_ptr<Expression> BindTimestampParser(ClientContext& context,
                                                const LogicalType& type,
                                                const std::string& format) {
  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(std::make_unique<BoundReferenceExpression>(
    LogicalType::VARCHAR, storage_t(0)));
  children.push_back(
    std::make_unique<BoundConstantExpression>(Value::LIST({Value(format)})));
  return BoundCastExpression::AddCastToType(
    context,
    FunctionBinder(context).BindScalarFunction("try_strptime",
                                               std::move(children)),
    type, true);
}

class FormattedTimestampDecoder final : public ValueDecoder {
 public:
  FormattedTimestampDecoder(ClientContext& context, const LogicalType& type,
                            const std::string& format,
                            std::unique_ptr<ValueDecoder> unformatted)
    : _parser(BindTimestampParser(context, type, format)),
      _executor(context, *_parser),
      _unformatted(std::move(unformatted)) {
    _texts.InitializeEmpty({LogicalType::VARCHAR});
  }

  bool Decode(Vector& text, Vector& out, idx_t offset, idx_t count,
              ErrorData& error) final {
    Vector slice(text, offset, offset + count);
    _texts.data[0].Reference(slice);
    _texts.SetCardinalityUnsafe(count);
    Vector parsed(out.GetType(), count);
    _executor.ExecuteExpression(_texts, parsed);
    parsed.Flatten();
    const auto& is_parsed = FlatVector::Validity(parsed);
    if (is_parsed.CheckAllValid(count)) {
      VectorOperations::Copy(parsed, out, count, 0, offset);
      return true;
    }
    for (idx_t row = 0; row < count; row++) {
      if (is_parsed.RowIsValid(row)) {
        FlatVector::SetNull(text, offset + row, true);
      }
    }
    const bool decoded = _unformatted->Decode(text, out, offset, count, error);
    const auto values = FlatVector::GetData<int64_t>(parsed);
    auto target = FlatVector::GetDataMutable<int64_t>(out);
    for (idx_t row = 0; row < count; row++) {
      if (is_parsed.RowIsValid(row)) {
        target[offset + row] = values[row];
        FlatVector::SetNull(out, offset + row, false);
      }
    }
    return decoded;
  }

 private:
  std::unique_ptr<Expression> _parser;
  ExpressionExecutor _executor;
  std::unique_ptr<ValueDecoder> _unformatted;
  DataChunk _texts;
};

}  // namespace

ValueRendering ValueRenderingFromString(const std::string& name,
                                        const std::string& option) {
  if (absl::EqualsIgnoreCase(name, "duckdb")) {
    return ValueRendering::NATIVE;
  }
  if (absl::EqualsIgnoreCase(name, "postgres")) {
    return ValueRendering::POSTGRES;
  }
  throw InvalidInputException("%s must be 'duckdb' or 'postgres', got '%s'",
                              option, name);
}

std::unique_ptr<ValueDecoder> MakeValueDecoder(ClientContext& context,
                                               const LogicalType& type,
                                               ValueRendering rendering) {
  if (rendering == ValueRendering::NATIVE) {
    return std::make_unique<CastDecoder>(context);
  }
  return irs::pg::MakePostgresDecoder(context, type);
}

std::unique_ptr<ValueDecoder> WithTimestampFormat(
  ClientContext& context, const LogicalType& type, const std::string& format,
  std::unique_ptr<ValueDecoder> unformatted) {
  return std::make_unique<FormattedTimestampDecoder>(context, type, format,
                                                     std::move(unformatted));
}

}  // namespace duckdb
