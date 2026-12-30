////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/strings/match.h>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/normalizer.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/string_common.hpp"

namespace duckdb {
namespace {

using text::NormalizationForm;
using text::Normalizer;

IRS_NO_INLINE string_t NormalizeText(NormalizationForm form,
                                     const string_t& input, StringHeap& heap) {
  const auto view = input.AsView();
  if (Normalizer::IsNormalized(form, view)) {
    return input;
  }
  return WriteBoundedString(
    heap, view.size(), Normalizer::Utf8Bound(form, view.size()),
    [&](char* output) { return Normalizer::Normalize(form, view, output); });
}

string_t Normalize(NormalizationForm form, const string_t& input,
                   StringHeap& heap) {
  const auto& leads = text::UNSAFE_LEAD_CLASSES[static_cast<size_t>(form)];
  if (input.IsInlined() && !irs::analysis::classify::HasLead(input, leads)) {
    return input;
  }
  return NormalizeText(form, input, heap);
}

struct NFCNormalizeOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(const INPUT_TYPE& input, StringHeap& heap) {
    return Normalize(NormalizationForm::NFC, input, heap);
  }
};

NormalizationForm ReadNormalizationForm(std::string_view name) {
  for (const auto& [form, form_name] :
       {std::pair{NormalizationForm::NFC, "NFC"},
        std::pair{NormalizationForm::NFD, "NFD"},
        std::pair{NormalizationForm::NFKC, "NFKC"},
        std::pair{NormalizationForm::NFKD, "NFKD"}}) {
    if (absl::EqualsIgnoreCase(name, form_name)) {
      return form;
    }
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("invalid normalization form: ", name));
}

template<typename RESULT_TYPE, typename FUN>
void ExecuteWithForm(DataChunk& args, Vector& result, FUN&& fun) {
  string_t last("NFC");
  auto form = NormalizationForm::NFC;
  BinaryExecutor::Execute<string_t, string_t, RESULT_TYPE>(
    args.data[0], args.data[1], result,
    [&](const string_t& input, const string_t& name) {
      if (name != last) {
        form = ReadNormalizationForm(name.AsView());
        last = name;
      }
      return fun(form, input);
    });
}

void NFCNormalizeFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  D_ASSERT(args.ColumnCount() == 1);
  UnaryExecutor::ExecuteString<string_t, string_t, NFCNormalizeOperator>(
    args.data[0], result);
  StringVector::AddHeapReference(result, args.data[0]);
}

void NormalizeFunction(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  ExecuteWithForm<string_t>(args, result,
                            [&](NormalizationForm form, const string_t& input) {
                              return Normalize(form, input, heap);
                            });
  StringVector::AddHeapReference(result, args.data[0]);
}

void IsNFCNormalizedFunction(DataChunk& args, ExpressionState&,
                             Vector& result) {
  UnaryExecutor::Execute<string_t, bool>(
    args.data[0], result, [](const string_t& input) {
      return Normalizer::IsNormalized(NormalizationForm::NFC, input.AsView());
    });
}

void IsNormalizedFunction(DataChunk& args, ExpressionState&, Vector& result) {
  ExecuteWithForm<bool>(args, result,
                        [](NormalizationForm form, const string_t& input) {
                          return Normalizer::IsNormalized(form, input.AsView());
                        });
}

ScalarFunctionSet GetNormalizationFunctions(const LogicalType& type,
                                            scalar_function_t nfc,
                                            scalar_function_t with_form) {
  ScalarFunctionSet set;
  ScalarFunction function({}, type, std::move(nfc));
  function.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  set.AddFunction(function);
  function.GetSignature().AddParameter("form", LogicalType::VARCHAR);
  function.SetFunctionCallback(std::move(with_form));
  function.SetFallible();
  set.AddFunction(std::move(function));
  return set;
}

}  // namespace

ScalarFunction NFCNormalizeFun::GetFunction() {
  ScalarFunction fun("nfc_normalize", {}, LogicalType::VARCHAR,
                     NFCNormalizeFunction);
  fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  return fun;
}

ScalarFunctionSet NormalizeFun::GetFunctions() {
  return GetNormalizationFunctions(LogicalType::VARCHAR, NFCNormalizeFunction,
                                   NormalizeFunction);
}

ScalarFunctionSet IsNormalizedFun::GetFunctions() {
  return GetNormalizationFunctions(
    LogicalType::BOOLEAN, IsNFCNormalizedFunction, IsNormalizedFunction);
}

}  // namespace duckdb
