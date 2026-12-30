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

#include <absl/algorithm/container.h>

#include "iresearch/utils/system/stack_depth.hpp"
#include "server/function/scalar/json/executors.hpp"

namespace duckdb {

static bool JSONFuzzyEquals(const JSONNode& haystack, const JSONNode& needle,
                            JSONNodePair unequal = {}) {
  if (needle.type != haystack.type &&
      !(needle.IsInteger() && haystack.IsInteger())) {
    return false;
  }

  // Strict equality
  if (!unequal.Within(haystack, needle)) {
    unequal = {};
    if (JSONEquals(haystack, needle, unequal)) {
      return true;
    }
  }

  // Fuzzy equality (contained in)
  switch (needle.type) {
    case JSONValueType::ARRAY:
      StackDepth::Check();
      return absl::c_all_of(needle.Elements(), [&](const JSONNode& wanted) {
        return absl::c_any_of(haystack.Elements(), [&](const JSONNode& child) {
          return JSONFuzzyEquals(child, wanted, unequal);
        });
      });
    case JSONValueType::OBJECT:
      StackDepth::Check();
      return absl::c_all_of(needle.Keys(), [&](const JSONNode& key) {
        const auto* const child = haystack.Get(key.GetString());
        return child && JSONFuzzyEquals(*child, *(&key + 1), unequal);
      });
    default:
      return false;
  }
}

static bool JSONContains(const JSONNode& haystack, const JSONNode& needle) {
  if (JSONFuzzyEquals(haystack, needle)) {
    return true;
  }

  switch (haystack.type) {
    case JSONValueType::ARRAY:
      StackDepth::Check();
      return absl::c_any_of(haystack.Elements(), [&](const JSONNode& child) {
        return JSONContains(child, needle);
      });
    case JSONValueType::OBJECT:
      StackDepth::Check();
      return absl::c_any_of(haystack.Keys(), [&](const JSONNode& key) {
        return JSONContains(*(&key + 1), needle);
      });
    default:
      return false;
  }
}

static void JSONContainsFunction(DataChunk& args, ExpressionState& state,
                                 Vector& result) {
  D_ASSERT(args.data.size() == 2);
  auto& lstate = JSONFunctionLocalState::ResetAndGet(state);

  const auto& haystacks = args.data[0];
  const auto& needles = args.data[1];

  if (needles.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    if (ConstantVector::IsNull(needles)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("JSON Contains called with constant NULL needles"));
    }
    auto& needle_str = *ConstantVector::GetData<string_t>(needles);
    auto& needle =
      JSONCommon::ReadBorrowedDocument(lstate.second_parser, needle_str);
    UnaryExecutor::Execute<string_t, bool>(
      haystacks, result, [&](string_t haystack_str) {
        auto& haystack =
          JSONCommon::ReadBorrowedDocument(lstate.parser, haystack_str);
        return JSONContains(haystack, needle);
      });
  } else {
    BinaryExecutor::Execute<string_t, string_t, bool>(
      haystacks, needles, result,
      [&](string_t haystack_str, string_t needle_str) {
        auto& needle =
          JSONCommon::ReadBorrowedDocument(lstate.second_parser, needle_str);
        auto& haystack =
          JSONCommon::ReadBorrowedDocument(lstate.parser, haystack_str);
        return JSONContains(haystack, needle);
      });
  }
}

static void GetContainsFunctionInternal(ScalarFunctionSet& set,
                                        const LogicalType& lhs,
                                        const LogicalType& rhs) {
  ScalarFunction fun({}, LogicalType::BOOLEAN, JSONContainsFunction, nullptr,
                     nullptr, JSONFunctionLocalState::Init);
  fun.GetSignature().AddParameter("haystack", lhs).AddParameter("needle", rhs);
  set.AddFunction(fun);
}

ScalarFunctionSet JSONFunctions::GetContainsFunction() {
  ScalarFunctionSet set("json_contains");
  GetContainsFunctionInternal(set, LogicalType::VARCHAR, LogicalType::VARCHAR);
  GetContainsFunctionInternal(set, LogicalType::VARCHAR, LogicalType::JSON());
  GetContainsFunctionInternal(set, LogicalType::JSON(), LogicalType::VARCHAR);
  set.SetFallible();
  GetContainsFunctionInternal(set, LogicalType::JSON(), LogicalType::JSON());
  // TODO: implement json_contains that accepts path argument as well

  return set;
}

}  // namespace duckdb
