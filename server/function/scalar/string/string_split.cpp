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

#include <array>
#include <bit>
#include <string_view>
#include <vector>

#include "iresearch/utils/bits/csv_simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/executor/ternary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/regexp.hpp"
#include "server/function/scalar/string/string_common.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

constexpr idx_t STRING_SPLIT_CHECK_ELEMENTS = 1 << 14;

struct RegularStringSplit {
  static constexpr bool VERIFY_UTF8 = false;
  // PG's string_to_array and regexp_split_to_array disagree on both degenerate
  // separators, so the executor has to know which family it is running as.
  static constexpr bool IS_REGEX = false;

  static idx_t Find(const char* input_data, idx_t input_size, idx_t start,
                    const char* delim_data, idx_t delim_size, idx_t& match_size,
                    void* data) {
    match_size = delim_size;
    if (delim_size == 0) {
      return start;
    }
    auto pos =
      FindStrInStr(const_uchar_ptr_cast(input_data + start), input_size - start,
                   const_uchar_ptr_cast(delim_data), delim_size);
    if (pos == DConstants::INVALID_INDEX) {
      return pos;
    }
    return start + pos;
  }
};

struct RegexpStringSplit {
  //! \C can split a multi-byte character
  static constexpr bool VERIFY_UTF8 = true;
  static constexpr bool IS_REGEX = true;

  static idx_t Find(const char* input_data, idx_t input_size, idx_t start,
                    const char* delim_data, idx_t delim_size, idx_t& match_size,
                    void* data) {
    D_ASSERT(data);
    auto regex = reinterpret_cast<re2::RE2*>(data);
    re2::StringPiece match;
    // match against the full input so that anchors and assertions see the
    // original context
    if (!regex->Match(re2::StringPiece(input_data, input_size), start,
                      input_size, RE2::UNANCHORED, &match, 1)) {
      return DConstants::INVALID_INDEX;
    }
    match_size = match.size();
    return UnsafeNumericCast<idx_t>(match.data() - input_data);
  }
};

struct StringSplitter {
  template<typename OP, typename CB>
  static void Split(const string_t& input, const string_t& delim, void* data,
                    CB&& emit) {
    D_ASSERT(delim.GetSize() != 0);
    const auto input_data = input.GetData();
    const auto input_size = input.GetSize();
    idx_t start = 0;
    while (start < input_size) {
      idx_t match_size = 0;
      const auto pos = OP::Find(input_data, input_size, start, delim.GetData(),
                                delim.GetSize(), match_size, data);
      if (pos > input_size) {
        break;
      }
      D_ASSERT(input_size >= pos + match_size);
      emit(input_data + start, pos - start);
      start = pos + match_size;
    }
    emit(input_data + start, input_size - start);
  }

  template<typename OP, typename CB>
  static void SplitIgnoringDegenerate(const string_t& input,
                                      const string_t& delim, void* data,
                                      CB&& emit) {
    auto input_data = input.GetData();
    auto input_size = input.GetSize();
    idx_t start = 0;
    idx_t prev_match_end = 0;
    for (idx_t search = 0; search <= input_size;) {
      idx_t match_size = 0;
      auto pos = OP::Find(input_data, input_size, search, delim.GetData(),
                          delim.GetSize(), match_size, data);
      if (pos > input_size) {
        break;
      }
      auto match_end = pos + match_size;
      if (pos < input_size && match_end > prev_match_end) {
        emit(input_data + start, pos - start);
        start = match_end;
      }
      prev_match_end = match_end;
      search = match_end;
      if (match_size == 0) {
        do {
          search++;
        } while (search < input_size &&
                 irs::utf8_utils::IsContinuation(input_data[search]));
      }
    }
    emit(input_data + start, input_size - start);
  }
};

template<typename OP, bool NULL_STRING = false, typename GET_DATA>
void StringSplitExecutor(DataChunk& args, ExpressionState& state,
                         Vector& result, GET_DATA&& get_data) {
  auto input_entries = args.data[0].Values<string_t>();
  auto delim_entries = args.data[1].Values<string_t>();
  std::optional<VectorIterator<string_t>> null_entries;
  if constexpr (NULL_STRING) {
    null_entries.emplace(args.data[2]);
  }

  D_ASSERT(result.GetType().id() == LogicalTypeId::LIST);
  result.SetVectorType(VectorType::FLAT_VECTOR);

  auto list_writer =
    FlatVector::Writer<VectorListType<string_t>>(result, args.size());
  idx_t unchecked = 0;
  auto count_element = [&] {
    if (++unchecked == STRING_SPLIT_CHECK_ELEMENTS) {
      unchecked = 0;
      state.InterruptCheck();
    }
  };
  for (idx_t i = 0; i < args.size(); i++) {
    auto input_entry = input_entries[i];
    if (!input_entry.IsValid()) {
      list_writer.WriteNull();
      continue;
    }
    auto delim_entry = delim_entries[i];
    if (OP::IS_REGEX && !delim_entry.IsValid()) {
      // PG compat: regexp_split_to_array(x, NULL) is NULL. Checked before the
      // row's list is claimed below, since a claimed row cannot be turned back
      // into a NULL.
      list_writer.WriteNull();
      continue;
    }
    const auto& input = input_entry.GetValue();
    auto list = list_writer.WriteDynamicList();
    std::optional<string_t> null_string;
    if constexpr (NULL_STRING) {
      if (const auto null_entry = (*null_entries)[i]; null_entry.IsValid()) {
        null_string = null_entry.GetValue();
      }
    }
    const auto write = [&](const char* part_data, idx_t part_size) {
      const string_t part(part_data, UnsafeNumericCast<uint32_t>(part_size));
      if (NULL_STRING && null_string && part == *null_string) {
        list.WriteElement().WriteNull();
      } else {
        list.WriteElement().WriteStringRef(part);
      }
      count_element();
    };
    if (!delim_entry.IsValid()) {
      // PG compat: string_to_array's NULL delim splits the input into
      // individual UTF-8 characters.
      auto input_data = input.GetData();
      auto input_size = input.GetSize();
      idx_t pos = 0;
      while (pos < input_size) {
        int char_len = 0;
        irs::utf8_utils::Utf8ToCodepoint(input_data + pos, char_len,
                                         input_size - pos);
        if (char_len <= 0 || pos + static_cast<idx_t>(char_len) > input_size) {
          char_len = 1;  // fallback for invalid UTF-8
        }
        write(input_data + pos, static_cast<idx_t>(char_len));
        pos += static_cast<idx_t>(char_len);
      }
      continue;
    }
    if (!OP::IS_REGEX && input.GetSize() == 0) {
      // PG compat: string_to_array('', <any separator>) is an empty list, where
      // regexp_split_to_array('', <pattern>) keeps the one empty element the
      // splitter emits.
      continue;
    }
    // PG compat: string_to_array's empty delimiter returns the input as a
    // single-element list, not a per-character split. An empty *regex* keeps
    // matching every position, which is what PG's regexp_split_to_array does
    // too.
    const auto& delim = delim_entry.GetValue();
    if (!OP::IS_REGEX && delim.GetSize() == 0) {
      write(input.GetData(), input.GetSize());
      continue;
    }
    auto* data = get_data(delim);
    auto emit = [&](const char* split_data, idx_t split_size) {
      if constexpr (OP::VERIFY_UTF8) {
        regexp_util::VerifyUTF8Result(*static_cast<const re2::RE2*>(data),
                                      split_data, split_size);
      }
      write(split_data, split_size);
    };
    if constexpr (OP::IS_REGEX) {
      StringSplitter::SplitIgnoringDegenerate<OP>(input, delim, data, emit);
    } else {
      StringSplitter::Split<OP>(input, delim, data, emit);
    }
  }

  StringVector::AddHeapReference(ListVector::GetChildMutable(result),
                                 args.data[0]);
}

void StringSplitFunction(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  StringSplitExecutor<RegularStringSplit>(
    args, state, result, [](const string_t&) -> void* { return nullptr; });
}

void StringToArrayFunction(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  StringSplitExecutor<RegularStringSplit, true>(
    args, state, result, [](const string_t&) -> void* { return nullptr; });
}

template<bool Reverse>
IRS_FORCE_INLINE string_t SplitPartByte(std::string_view rest, char byte,
                                        idx_t skip) {
  while (skip > CSV_BLOCK_BYTES) {
    if (skip > rest.size()) {
      return string_t{"", 0};
    }
    const auto offset = Reverse ? rest.size() - CSV_BLOCK_BYTES : 0;
    skip -= std::popcount(CsvVector(rest.data() + offset).Equal(byte));
    rest = Reverse ? rest.substr(0, offset) : rest.substr(CSV_BLOCK_BYTES);
  }
  for (;;) {
    const auto pos = Reverse ? FindLast(rest, byte) : rest.find(byte);
    if (pos == std::string_view::npos) {
      return skip == 0 ? string_t{rest} : string_t{"", 0};
    }
    if (skip == 0) {
      return string_t{Reverse ? rest.substr(pos + 1) : rest.substr(0, pos)};
    }
    rest = Reverse ? rest.substr(0, pos) : rest.substr(pos + 1);
    --skip;
  }
}

using SplitOffsets = std::vector<uint32_t>;

string_t SplitPart(const string_t& input, const string_t& delimiter,
                   int64_t position, SplitOffsets& delimiters) {
  const auto input_data = input.GetData();
  const auto input_size = input.GetSize();
  const auto empty = string_t(input_data, 0);
  if (input_size == 0 || position == 0) {
    return empty;
  }
  const auto delimiter_size = delimiter.GetSize();
  if (delimiter_size == 0) {
    return position == 1 || position == -1 ? input : empty;
  }
  if (delimiter_size == 1) {
    const auto byte = *delimiter.GetData();
    return position > 0
             ? SplitPartByte<false>(input.AsView(), byte, position - 1)
             : SplitPartByte<true>(input.AsView(), byte, -(position + 1));
  }
  const auto needle = delimiter.AsView();
  const auto finder = UseFinder(input_size, delimiter_size)
                        ? re2::LiteralFinder{needle}
                        : re2::LiteralFinder{};
  const auto find = [&](idx_t start) IRS_FORCE_INLINE {
    return FindStrInStr(const_uchar_ptr_cast(input_data) + start,
                        input_size - start, const_uchar_ptr_cast(needle.data()),
                        delimiter_size, finder);
  };
  const auto part = [&](idx_t start, idx_t end) {
    return string_t(input_data + start,
                    UnsafeNumericCast<uint32_t>(end - start));
  };
  if (position >= -1) {
    idx_t start = 0;
    for (int64_t current = 1;; current++) {
      const auto pos = find(start);
      if (pos > input_size - start) {
        return current == position || position == -1 ? part(start, input_size)
                                                     : empty;
      }
      if (current == position) {
        return part(start, start + pos);
      }
      start += pos + delimiter_size;
    }
  }
  const auto from_end = static_cast<idx_t>(-(position + 1)) + 1;
  const auto collect = [&](auto save, auto get) IRS_FORCE_INLINE {
    idx_t count = 0;
    for (idx_t start = 0;;) {
      const auto pos = find(start);
      if (pos > input_size - start) {
        break;
      }
      save(count++, UnsafeNumericCast<uint32_t>(start + pos));
      start += pos + delimiter_size;
    }
    if (from_end > count + 1) {
      return empty;
    }
    const auto index = count + 1 - from_end;
    const auto start = index == 0 ? 0 : get(index - 1) + delimiter_size;
    return part(start, get(index));
  };
  std::array<uint32_t, 16> recent;
  if (from_end <= recent.size()) {
    const auto at = [&](idx_t i) -> auto& { return recent[i % recent.size()]; };
    return collect([&](idx_t i, uint32_t offset) { at(i) = offset; }, at);
  }
  if (from_end - 1 > input_size / delimiter_size) {
    return empty;
  }
  return collect([&](idx_t i, uint32_t offset) {
                   if (i == delimiters.size()) {
                     delimiters.push_back(offset);
                   } else {
                     delimiters[i] = offset;
                   }
                 },
                 [&](idx_t i) { return delimiters[i]; });
}

void SplitPartFunction(DataChunk& args, ExpressionState& state,
                       Vector& result) {
  SplitOffsets delimiters;
  TernaryExecutor::Execute<string_t, string_t, int64_t, string_t>(
    args.data[0], args.data[1], args.data[2], result,
    [&](const string_t& input, const string_t& delimiter, int64_t position) {
      return SplitPart(input, delimiter, position, delimiters);
    });
  StringVector::AddHeapReference(result, args.data[0]);
}

void StringSplitRegexFunction(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<RegexpMatchesBindData>(*func_expr.BindInfo());
  if (info.constant_pattern) {
    // fast path: pre-compiled regex
    auto& lstate =
      downCast<RegexLocalState>(*ExecuteFunctionState::GetFunctionState(state));
    StringSplitExecutor<RegexpStringSplit>(
      args, state, result,
      [&](const string_t&) -> void* { return &lstate.constant_pattern; });
  } else {
    auto& cache = downCast<RegexPatternCacheState>(
                    *ExecuteFunctionState::GetFunctionState(state))
                    .cache;
    StringSplitExecutor<RegexpStringSplit>(
      args, state, result, [&](const string_t& delim) -> void* {
        return &cache.Get(regexp_util::CreateStringPiece(delim));
      });
  }
}

}  // namespace

ScalarFunction StringSplitFun::GetFunction() {
  auto varchar_list_type = LogicalType::LIST(LogicalType::VARCHAR);

  ScalarFunction string_split({}, varchar_list_type, StringSplitFunction);
  string_split.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("separator", LogicalType::VARCHAR);
  string_split.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return string_split;
}

ScalarFunctionSet StringToArrayFun::GetFunctions() {
  auto function = StringSplitFun::GetFunction();
  ScalarFunctionSet string_to_array;
  string_to_array.AddFunction(function);
  function.GetSignature().AddParameter("null_string", LogicalType::VARCHAR);
  function.SetFunctionCallback(StringToArrayFunction);
  string_to_array.AddFunction(function);
  return string_to_array;
}

ScalarFunction SplitPartFun::GetFunction() {
  ScalarFunction split_part({}, LogicalType::VARCHAR, SplitPartFunction);
  split_part.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("delimiter", LogicalType::VARCHAR)
    .AddParameter("position", LogicalType::BIGINT);
  return split_part;
}

ScalarFunctionSet StringSplitRegexFun::GetFunctions() {
  auto varchar_list_type = LogicalType::LIST(LogicalType::VARCHAR);
  ScalarFunctionSet regexp_split;
  ScalarFunction regex_fun({}, varchar_list_type, StringSplitRegexFunction,
                           RegexpMatchesBind, nullptr, RegexInitLocalState,
                           LogicalType::INVALID, FunctionStability::CONSISTENT,
                           FunctionNullHandling::SPECIAL_HANDLING);
  regex_fun.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("regex", LogicalType::VARCHAR);
  regexp_split.AddFunction(regex_fun);
  // regexp options
  regex_fun.GetSignature().AddParameter("options", LogicalType::VARCHAR);
  regexp_split.AddFunction(regex_fun);
  regexp_split.SetFallible();
  return regexp_split;
}

}  // namespace duckdb
