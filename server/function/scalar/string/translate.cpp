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

#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/vector/executor/ternary.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/scalar/string/functions.hpp"

namespace duckdb {

static constexpr idx_t TRANSLATE_CHECK_BYTES = 1 << 20;
static constexpr int32_t TRANSLATE_UNMAPPED = -2;
static constexpr int32_t TRANSLATE_DELETE = -1;

struct TranslateMap {
  TranslateMap(const string_t& needle, const string_t& thread) {
    auto input_needle = needle.GetData();
    auto size_needle = needle.GetSize();

    auto input_thread = thread.GetData();
    auto size_thread = thread.GetSize();

    ascii.fill(TRANSLATE_UNMAPPED);
    idx_t i = 0, j = 0;
    int sz = 0;

    // Character to be replaced
    while (i < size_needle && j < size_thread) {
      auto codepoint_needle =
        irs::utf8_utils::Utf8ToCodepoint(input_needle, sz, size_needle - i);
      input_needle += sz;
      i += UnsafeNumericCast<idx_t>(sz);
      auto codepoint_thread =
        irs::utf8_utils::Utf8ToCodepoint(input_thread, sz, size_thread - j);
      input_thread += sz;
      j += UnsafeNumericCast<idx_t>(sz);
      Map(codepoint_needle, codepoint_thread);
    }

    // Character to be deleted
    while (i < size_needle) {
      auto codepoint_needle =
        irs::utf8_utils::Utf8ToCodepoint(input_needle, sz, size_needle - i);
      input_needle += sz;
      i += UnsafeNumericCast<idx_t>(sz);
      Map(codepoint_needle, TRANSLATE_DELETE);
    }
  }

  void Map(int32_t from, int32_t to) {
    maps_ascii &= from < 128 && to < 128;
    if (from >= 0 && from < 128) {
      if (ascii[from] == TRANSLATE_UNMAPPED) {
        ascii[from] = to;
      }
    } else {
      other.try_emplace(from, to);
    }
  }

  int32_t Find(int32_t codepoint) const {
    if (codepoint >= 0 && codepoint < 128) {
      return ascii[codepoint];
    }
    auto entry = other.find(codepoint);
    return entry == other.end() ? TRANSLATE_UNMAPPED : entry->second;
  }

  std::array<int32_t, 128> ascii;
  irs::TrackedFlatHashMap<int32_t, int32_t> other;
  bool maps_ascii = true;
};

static void TranslateBytes(const Vector& input, const TranslateMap& map,
                           Vector& result) {
  std::array<uint8_t, 256> targets;
  std::array<bool, 256> kept;
  bool deletes = false;
  for (idx_t byte = 0; byte < targets.size(); byte++) {
    const auto target = byte < 128 ? map.ascii[byte] : TRANSLATE_UNMAPPED;
    targets[byte] = static_cast<uint8_t>(target < 0 ? byte : target);
    kept[byte] = target != TRANSLATE_DELETE;
    deletes |= !kept[byte];
  }
  irs::Resolve(deletes, [&]<bool DELETES> IRS_FORCE_INLINE {
    UnaryExecutor::Execute<string_t, string_t>(
      input, result, [&](const string_t& text) {
        const auto data = const_data_ptr_cast(text.GetData());
        const auto size = text.GetSize();
        auto target = StringVector::EmptyString(result, size);
        const auto out = data_ptr_cast(target.GetDataWriteable());
        idx_t length = 0;
        for (idx_t i = 0; i < size; i++) {
          out[DELETES ? length : i] = targets[data[i]];
          length += kept[data[i]];
        }
        if constexpr (DELETES) {
          return string_t(target.GetData(),
                          UnsafeNumericCast<uint32_t>(length));
        } else {
          target.Finalize();
          return target;
        }
      });
  });
}

static string_t TranslateScalarFunction(const string_t& haystack,
                                        const TranslateMap& map,
                                        irs::TrackedVector<char>& result,
                                        ExpressionState& state) {
  auto input_haystack = haystack.GetData();
  auto size_haystack = haystack.GetSize();

  // Reuse the buffer
  result.clear();
  result.reserve(size_haystack);

  int sz = 0, c_sz = 0;
  char c[5] = {'\0', '\0', '\0', '\0', '\0'};
  idx_t unchecked = 0;
  for (idx_t i = 0; i < size_haystack; i += UnsafeNumericCast<idx_t>(sz)) {
    int32_t target;
    const auto byte = static_cast<unsigned char>(*input_haystack);
    if (byte < 128) {
      sz = 1;
      target = map.ascii[byte];
    } else {
      target = map.Find(irs::utf8_utils::Utf8ToCodepoint(input_haystack, sz,
                                                         size_haystack - i));
    }
    if (target == TRANSLATE_UNMAPPED) {
      result.insert(result.end(), input_haystack, input_haystack + sz);
    } else if (target != TRANSLATE_DELETE) {
      irs::utf8_utils::CodepointToUtf8(target, c_sz, c);
      result.insert(result.end(), c, c + c_sz);
    }
    input_haystack += sz;
    unchecked += UnsafeNumericCast<idx_t>(sz);
    if (unchecked >= TRANSLATE_CHECK_BYTES) {
      state.InterruptCheck();
      unchecked = 0;
    }
  }

  if (result.size() > string_t::MAX_STRING_SIZE) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
      ERR_MSG("Cannot create a string of size: '", result.size(),
              "' in TRANSLATE, the maximum supported string size is: '",
              string_t::MAX_STRING_SIZE, "'"));
  }
  return string_t(result.data(), UnsafeNumericCast<uint32_t>(result.size()));
}

static void TranslateFunction(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  const auto& haystack = args.data[0];
  const auto& needle = args.data[1];
  const auto& thread = args.data[2];
  irs::TrackedVector<char> buffer;
  auto& heap = StringVector::GetStringHeap(result);
  const auto translate = [&](const string_t& text, const TranslateMap& map) {
    return heap.CopyString(TranslateScalarFunction(text, map, buffer, state));
  };
  const auto is_constant = [](const Vector& vector) {
    return vector.GetVectorType() == VectorType::CONSTANT_VECTOR &&
           !ConstantVector::IsNull(vector);
  };
  if (!is_constant(needle) || !is_constant(thread)) {
    TernaryExecutor::Execute<string_t, string_t, string_t, string_t>(
      haystack, needle, thread, result,
      [&](const string_t& text, const string_t& from, const string_t& to) {
        return translate(text, TranslateMap{from, to});
      });
    return;
  }
  const TranslateMap map{*ConstantVector::GetData<string_t>(needle),
                         *ConstantVector::GetData<string_t>(thread)};
  if (map.maps_ascii) {
    TranslateBytes(haystack, map, result);
    return;
  }
  UnaryExecutor::Execute<string_t, string_t>(
    haystack, result, args.size(),
    [&](const string_t& text) { return translate(text, map); });
}

ScalarFunction TranslateFun::GetFunction() {
  ScalarFunction fun({}, LogicalType::VARCHAR, TranslateFunction);
  fun.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("from", LogicalType::VARCHAR)
    .AddParameter("to", LogicalType::VARCHAR);
  fun.SetFallible();
  return fun;
}

}  // namespace duckdb
