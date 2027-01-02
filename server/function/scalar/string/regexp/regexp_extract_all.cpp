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

#include <absl/container/inlined_vector.h>

#include <optional>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/debug/assert.hpp"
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

namespace {

template<typename NEXT, typename EMIT>
void ForEachMatch(ExpressionState& state, const re2::StringPiece& input,
                  NEXT&& next_match, EMIT&& emit) {
  idx_t position = 0;
  for (idx_t count = 1; position <= input.size() && next_match(position);
       count++) {
    emit();
    if (count % MATCHES_PER_INTERRUPT_CHECK == 0) {
      state.InterruptCheck();
    }
  }
}

list_entry_t ExtractStructAllSingleTuple(
  ExpressionState& state, const string_t& string_val, const re2::RE2& re,
  std::span<re2::StringPiece> group_spans, std::span<Vector> child_entries,
  Vector& result) {
  const idx_t group_count = child_entries.size();
  idx_t current_list_size = ListVector::GetListSize(result);
  list_entry_t result_entry;
  result_entry.offset = current_list_size;

  const auto input_piece = CreateStringPiece(string_val);
  ForEachMatch(
    state, input_piece,
    [&](idx_t& position) {
      return NextMatch(re, input_piece, position, group_spans.data(),
                       UnsafeNumericCast<int>(group_count + 1));
    },
    [&] {
      // Ensure capacity
      if (current_list_size + 1 >= ListVector::GetListCapacity(result)) {
        ListVector::Reserve(result, ListVector::GetListCapacity(result) * 2);
      }
      // Write each selected group
      for (idx_t g = 0; g < group_count; g++) {
        auto& child_vec = child_entries[g];
        const auto& span = group_spans[g + 1];
        if (!span.data()) {
          // Unmatched optional group -> always NULL
          FlatVector::ValidityMutable(child_vec).SetInvalid(current_list_size);
        }
        regexp_util::VerifyUTF8Result(re, span.data(), span.size());
        FlatVector::GetDataMutable<string_t>(child_vec)[current_list_size] =
          string_t(span.data() ? span.data() : string_val.GetData(),
                   UnsafeNumericCast<uint32_t>(span.size()));
      }
      current_list_size++;
    });
  result_entry.length = current_list_size - result_entry.offset;
  ListVector::SetListSize(result, current_list_size);
  return result_entry;
}

}  // namespace

void RegexpExtractAll::Execute(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  const auto& strings = args.data[0];
  D_ASSERT(result.GetType().id() == LogicalTypeId::LIST);

  auto strings_entries = strings.Values<string_t>();
  auto pattern_entries = args.data[1].Values<string_t>();
  std::optional<VectorIterator<int32_t>> group_entries;
  if (args.ColumnCount() >= 3) {
    group_entries.emplace(args.data[2]);
  }

  // Reference the 'strings' StringBuffer, because we won't need to allocate new
  // data for the result, all returned strings are substrings of the originals
  StringVector::AddHeapReference(ListVector::GetChildMutable(result), strings);

  RegexRowPattern patterns{state};
  absl::InlinedVector<re2::StringPiece, 10> groups;
  auto list_writer =
    FlatVector::Writer<VectorListType<string_t>>(result, args.size());
  for (idx_t row = 0; row < args.size(); row++) {
    const auto pattern_entry = pattern_entries[row];
    const auto string_entry = strings_entries[row];
    if (!pattern_entry.IsValid() || !string_entry.IsValid() ||
        (group_entries && !(*group_entries)[row].IsValid())) {
      list_writer.WriteNull();
      continue;
    }
    const auto& re = patterns.Get(pattern_entry.GetValue());
    const auto input = CreateStringPiece(string_entry.GetValue());
    auto list = list_writer.WriteDynamicList();
    const auto emit = [&](const re2::StringPiece& part) IRS_FORCE_INLINE {
      auto& child_writer = list.WriteElement();
      if (!part.data()) {
        // Unmatched optional group -> NULL
        child_writer.WriteNull();
        return;
      }
      regexp_util::VerifyUTF8Result(re, part.data(), part.size());
      child_writer.WriteStringRef(
        string_t(part.data(), UnsafeNumericCast<uint32_t>(part.size())));
    };
    const int32_t group = group_entries ? (*group_entries)[row].GetValue() : 0;
    if (group == 0) {
      patterns.WithNextMatch(re, [&](const auto& next_match) {
        re2::StringPiece match;
        ForEachMatch(
          state, input,
          [&](idx_t& position) { return next_match(input, position, match); },
          [&] { emit(match); });
      });
    } else if (group > 0) {
      const bool missing = group > re.NumberOfCapturingGroups();
      groups.resize(missing ? 1 : group + 1);
      ForEachMatch(
        state, input,
        [&](idx_t& position) {
          return NextMatch(re, input, position, groups.data(),
                           UnsafeNumericCast<int>(groups.size()));
        },
        [&] {
          // If the requested group index is out of bounds
          // we want to throw only if there is a match
          if (missing) {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
              ERR_MSG("Pattern has ", re.NumberOfCapturingGroups(),
                      " groups. Cannot access group ", group));
          }
          emit(groups[group]);
        });
    }
  }
}

void RegexpExtractAllStruct::Execute(DataChunk& args, ExpressionState& state,
                                     Vector& result) {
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

  // Struct multi-match variant only supports constant pattern (enforced in
  // Bind)
  const RegexRowPattern patterns{state};
  SDB_ASSERT(patterns.Constant());
  const auto& re = patterns.Constant()->constant_pattern;

  std::vector<re2::StringPiece> group_spans(group_count + 1);

  auto list_entries = FlatVector::Writer<list_entry_t>(result, args.size());
  for (idx_t row = 0; row < args.size(); row++) {
    auto string_entry = strings_entries[row];
    if (!string_entry.IsValid()) {
      list_entries.WriteNull();
      continue;
    }
    list_entries.WriteValue(ExtractStructAllSingleTuple(
      state, string_entry.GetValue(), re, group_spans, child_entries, result));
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
  auto options = regexp_util::MakeOptions();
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

  auto options = regexp_util::MakeOptions();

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
