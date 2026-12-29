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

#include <optional>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/struct.hpp"
#include "re2/re2.h"
#include "re2/stringpiece.h"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/regexp.hpp"
#include "server/function/scalar/string/string_common.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

using regexp_util::CreateStringPiece;
using regexp_util::MATCHES_PER_INTERRUPT_CHECK;
using regexp_util::NextMatch;
using regexp_util::ParseRegexOptions;
using regexp_util::TryParseConstantPattern;

std::unique_ptr<FunctionLocalState> RegexpExtractAll::InitLocalState(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data) {
  auto& info = downCast<RegexpBaseBindData>(*bind_data);
  if (info.constant_pattern) {
    return std::make_unique<RegexLocalState>(info, true);
  }
  return std::make_unique<RegexPatternCacheState>(info);
}

std::unique_ptr<FunctionLocalState> RegexpExtractAllStruct::InitLocalState(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data) {
  auto& info = downCast<RegexpExtractAllStructBindData>(*bind_data);
  if (info.constant_pattern) {
    return std::make_unique<RegexLocalState>(info, true);
  }
  return nullptr;
}

template<typename CB>
idx_t ExtractAllMatches(ExpressionState& state, const string_t& string,
                        re2::RE2& pattern, int32_t group,
                        RegexStringPieceArgs& args, CB&& emit) {
  if (group < 0) {
    return 0;
  }
  auto input = CreateStringPiece(string);
  // If the requested group index is out of bounds
  // we want to throw only if there is a match
  bool throw_on_group_found = (idx_t)group > args.size;

  idx_t startpos = 0;
  idx_t count = 0;
  for (idx_t iteration = 0;
       NextMatch(pattern, input, startpos, args.group_buffer,
                 UnsafeNumericCast<int>(args.size + 1));
       iteration++) {
    if (!iteration && throw_on_group_found) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Pattern has ", args.size,
                              " groups. Cannot access group ", group));
    }
    emit(args.group_buffer[group]);
    if (++count % MATCHES_PER_INTERRUPT_CHECK == 0) {
      state.InterruptCheck();
    }
    if (startpos > input.size()) {
      // Empty match found at the end of the string
      break;
    }
  }
  return count;
}

re2::RE2& GetPattern(const RegexpBaseBindData& info, ExpressionState& state,
                     optional_ptr<re2::RE2> pattern_p) {
  if (info.constant_pattern) {
    auto& lstate =
      downCast<RegexLocalState>(*ExecuteFunctionState::GetFunctionState(state));
    return lstate.constant_pattern;
  }
  return *pattern_p;
}

void RegexpExtractAll::Execute(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  const auto& info = downCast<RegexpBaseBindData>(*func_expr.BindInfo());

  const auto& strings = args.data[0];
  const auto& patterns = args.data[1];
  D_ASSERT(result.GetType().id() == LogicalTypeId::LIST);

  auto strings_entries = strings.Values<string_t>();
  auto pattern_entries = patterns.Values<string_t>();
  std::optional<VectorIterator<int32_t>> group_entries;
  if (args.ColumnCount() >= 3) {
    group_entries.emplace(args.data[2]);
  }

  // Reference the 'strings' StringBuffer, because we won't need to allocate new
  // data for the result, all returned strings are substrings of the originals
  StringVector::AddHeapReference(ListVector::GetChildMutable(result), strings);

  std::unique_ptr<RegexStringPieceArgs> non_const_args;
  optional_ptr<RegexPatternCache> cache;
  optional_ptr<re2::RE2> stored_re;
  if (!info.constant_pattern) {
    non_const_args = std::make_unique<RegexStringPieceArgs>();
    cache = &downCast<RegexPatternCacheState>(
               *ExecuteFunctionState::GetFunctionState(state))
               .cache;
  }

  auto list_writer =
    FlatVector::Writer<VectorListType<string_t>>(result, args.size());
  for (idx_t row = 0; row < args.size(); row++) {
    bool pattern_valid = true;
    if (!info.constant_pattern) {
      auto pattern_entry = pattern_entries[row];
      if (!pattern_entry.IsValid()) {
        pattern_valid = false;
      } else {
        stored_re = &cache->Get(CreateStringPiece(pattern_entry.GetValue()));
        non_const_args->SetSize(
          UnsafeNumericCast<idx_t>(stored_re->NumberOfCapturingGroups()));
      }
    }
    auto string_entry = strings_entries[row];
    if (!pattern_valid || !string_entry.IsValid() ||
        (group_entries && !(*group_entries)[row].IsValid())) {
      list_writer.WriteNull();
      continue;
    }
    const int32_t group_index =
      group_entries ? (*group_entries)[row].GetValue() : 0;
    auto& re = GetPattern(info, state, stored_re);
    auto& groups = info.constant_pattern
                     ? downCast<RegexLocalState>(
                         *ExecuteFunctionState::GetFunctionState(state))
                         .group_buffer
                     : *non_const_args;
    auto& string_val = string_entry.GetValue();
    auto list = list_writer.WriteDynamicList();
    ExtractAllMatches(
      state, string_val, re, group_index, groups,
      [&](const re2::StringPiece& match_group) {
        auto& child_writer = list.WriteElement();
        if (match_group.empty()) {
          if (match_group.data() == nullptr) {
            // Unmatched optional group -> NULL
            child_writer.WriteNull();
          } else {
            child_writer.WriteStringRef(string_t(string_val.GetData(), 0));
          }
        } else {
          regexp_util::VerifyUTF8Result(re, match_group.data(),
                                        match_group.size());
          // Every group is a substring of the original, we can find the offset
          // via pointer
          D_ASSERT(match_group.data() >= string_val.GetData());
          auto offset =
            UnsafeNumericCast<idx_t>(match_group.data() - string_val.GetData());
          child_writer.WriteStringRef(
            string_t(string_val.GetData() + offset,
                     UnsafeNumericCast<uint32_t>(match_group.size())));
        }
      });
  }
}

static list_entry_t ExtractStructAllSingleTuple(
  ExpressionState& state, const string_t& string_val, re2::RE2& re,
  std::span<re2::StringPiece> group_spans, std::span<Vector> child_entries,
  Vector& result) {
  const idx_t group_count = child_entries.size();
  idx_t current_list_size = ListVector::GetListSize(result);
  list_entry_t result_entry;
  result_entry.offset = current_list_size;

  auto input_piece = CreateStringPiece(string_val);
  idx_t startpos = 0;
  while (NextMatch(re, input_piece, startpos, group_spans.data(),
                   UnsafeNumericCast<int>(group_count + 1))) {
    // Ensure capacity
    if (current_list_size + 1 >= ListVector::GetListCapacity(result)) {
      ListVector::Reserve(result, ListVector::GetListCapacity(result) * 2);
    }
    // Write each selected group
    for (idx_t g = 0; g < group_count; g++) {
      auto& child_vec = child_entries[g];
      child_vec.SetVectorType(VectorType::FLAT_VECTOR);
      auto cdata = FlatVector::GetDataMutable<string_t>(child_vec);
      auto& span = group_spans[g + 1];
      if (span.empty()) {
        if (span.data() == nullptr) {
          // Unmatched optional group -> always NULL
          FlatVector::ValidityMutable(child_vec).SetInvalid(current_list_size);
        }
        cdata[current_list_size] = string_t(string_val.GetData(), 0);
      } else {
        regexp_util::VerifyUTF8Result(re, span.data(), span.size());
        auto offset = span.data() - string_val.GetData();
        cdata[current_list_size] =
          string_t(string_val.GetData() + offset,
                   UnsafeNumericCast<uint32_t>(span.size()));
      }
    }
    current_list_size++;
    if ((current_list_size - result_entry.offset) %
          MATCHES_PER_INTERRUPT_CHECK ==
        0) {
      state.InterruptCheck();
    }
    if (startpos > input_piece.size()) {
      break;  // empty match at end
    }
  }
  result_entry.length = current_list_size - result_entry.offset;
  ListVector::SetListSize(result, current_list_size);
  return result_entry;
}

void RegexpExtractAllStruct::Execute(DataChunk& args, ExpressionState& state,
                                     Vector& result) {
#ifdef D_ASSERT_IS_ENABLED
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  const auto& info =
    downCast<RegexpExtractAllStructBindData>(*func_expr.BindInfo());
  // Struct multi-match variant only supports constant pattern (enforced in
  // Bind)
  D_ASSERT(info.constant_pattern);
#endif

  // Expect arguments: string, pattern, list_of_group_names [, options]
  const auto& strings = args.data[0];

  D_ASSERT(result.GetType().id() == LogicalTypeId::LIST);
  auto& struct_vector = ListVector::GetChildMutable(result);
  D_ASSERT(struct_vector.GetType().id() == LogicalTypeId::STRUCT);
  auto& child_entries = StructVector::GetEntries(struct_vector);
  const idx_t group_count = child_entries.size();

  // Reference original string buffer for zero-copy substring assignment
  for (auto& child : child_entries) {
    StringVector::AddHeapReference(child, strings);
    child.SetVectorType(VectorType::FLAT_VECTOR);
  }

  auto strings_entries = strings.Values<string_t>();
  ListVector::Reserve(result, STANDARD_VECTOR_SIZE);

  auto& lstate =
    downCast<RegexLocalState>(*ExecuteFunctionState::GetFunctionState(state));

  std::vector<re2::StringPiece> group_spans(group_count + 1);

  auto list_entries = FlatVector::Writer<list_entry_t>(result, args.size());
  for (idx_t row = 0; row < args.size(); row++) {
    auto string_entry = strings_entries[row];
    if (!string_entry.IsValid()) {
      list_entries.WriteNull();
      continue;
    }
    auto& string_val = string_entry.GetValue();
    auto result_list =
      ExtractStructAllSingleTuple(state, string_val, lstate.constant_pattern,
                                  group_spans, child_entries, result);
    list_entries.WriteValue(result_list);
  }
}

std::unique_ptr<FunctionData> RegexpExtractAllStruct::Bind(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  auto& function = input.GetBoundFunction();

  // arguments: string, pattern, LIST<VARCHAR> group_names [, options]
  if (arguments.size() < 3) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
      ERR_MSG(
        "regexp_extract_all struct variant requires at least 3 arguments"));
  }
  re2::RE2::Options options;
  options.set_thread_safe(false);
  options.set_valid_utf8(true);
  std::string constant_string;
  bool constant_pattern =
    TryParseConstantPattern(input.GetConstant(1), constant_string);
  if (!constant_pattern) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
                    ERR_MSG(SQLQuotedIdentifier::ToString(function.GetName()),
                            " with LIST requires a constant pattern"));
  }
  if (arguments.size() >= 4) {
    ParseRegexOptions(input.GetConstant(3), options);
  }
  options.set_log_errors(false);
  std::vector<std::string> group_names;
  child_list_t<LogicalType> struct_children;
  regexp_util::ParseGroupNameList(function.GetName().GetIdentifierName(),
                                  input.GetConstant(2), constant_string,
                                  options, true, group_names, struct_children);
  function.SetReturnType(
    LogicalType::LIST(LogicalType::STRUCT(struct_children)));
  return std::make_unique<RegexpExtractAllStructBindData>(
    options, std::move(constant_string), constant_pattern,
    std::move(group_names));
}

std::unique_ptr<FunctionData> RegexpExtractAll::Bind(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();

  D_ASSERT(arguments.size() >= 2);

  re2::RE2::Options options;
  options.set_thread_safe(false);
  options.set_valid_utf8(true);

  std::string constant_string;
  bool constant_pattern =
    TryParseConstantPattern(input.TryGetConstant(1), constant_string);

  if (arguments.size() >= 4) {
    ParseRegexOptions(input.GetConstant(3), options);
  }
  return std::make_unique<RegexpExtractBindData>(
    options, std::move(constant_string), constant_pattern,
    static_cast<int8_t>(0));
}

}  // namespace duckdb
