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

#pragma once

#include <absl/functional/function_ref.h>

#include <algorithm>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/common/optional_ptr.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/unified_vector_format.hpp>
#include <iresearch/planner/expression.hpp>
#include <iresearch/storage/shared_object_cache.hpp>
#include <limits>
#include <memory>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/analysis/scan_sink.hpp"
#include "iresearch/analysis/text/classify/block_masks.hpp"
#include "iresearch/analysis/token_sink.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/type_id.hpp"
#include "iresearch/utils/type_info.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace duckdb {

class ClientContext;

}

namespace irs {

enum class Case : uint8_t {
  Lower = 0,
  None,
  Upper,
};

}

namespace irs::analysis {

template<typename OnRow>
IRS_FORCE_INLINE bool ForEachRow(const duckdb::UnifiedVectorFormat& fmt,
                                 duckdb::idx_t base, uint32_t count,
                                 OnRow on_row) {
  for (uint32_t i = 0; i < count; ++i) {
    if (!on_row(i, fmt.sel->get_index(base + i))) [[unlikely]] {
      return false;
    }
  }
  return true;
}

template<typename OnRow,
         typename OnNull = decltype([](uint32_t) { return true; })>
IRS_FORCE_INLINE bool ForEachValidRow(const duckdb::UnifiedVectorFormat& fmt,
                                      duckdb::idx_t base, uint32_t count,
                                      OnRow on_row, OnNull on_null = {}) {
  if (fmt.validity.CannotHaveNull()) {
    return ForEachRow(fmt, base, count, std::move(on_row));
  }
  for (uint32_t i = 0; i < count; ++i) {
    const auto idx = fmt.sel->get_index(base + i);
    if (fmt.validity.RowIsValid(idx)) {
      if (!on_row(i, idx)) [[unlikely]] {
        return false;
      }
    } else if (!on_null(i)) [[unlikely]] {
      return false;
    }
  }
  return true;
}

inline bool IsIdentitySel(const duckdb::UnifiedVectorFormat& fmt) {
  return fmt.sel == duckdb::FlatVector::IncrementalSelectionVector();
}

inline constexpr auto kWordRows = BitsRequired<duckdb::validity_t>();

inline uint64_t ValidRows(const duckdb::UnifiedVectorFormat& fmt,
                          uint32_t first, uint32_t n) {
  SDB_ASSERT(first % kWordRows == 0 && n <= kWordRows);
  if (IsIdentitySel(fmt)) {
    return fmt.validity.GetValidityEntryUnsafe(first / kWordRows) & LowBits(n);
  }
  uint64_t rows = 0;
  for (uint32_t i = 0; i != n; ++i) {
    rows |= uint64_t{fmt.validity.RowIsValid(fmt.sel->get_index(first + i))}
            << i;
  }
  return rows;
}

template<typename OnWord>
IRS_FORCE_INLINE bool ForEachValidityWord(
  const duckdb::UnifiedVectorFormat& fmt, uint32_t count, OnWord on_word) {
  SDB_ASSERT(!fmt.validity.CannotHaveNull());
  for (uint32_t first = 0; first < count; first += kWordRows) {
    const auto n = std::min(kWordRows, count - first);
    if (!on_word(first, n, ValidRows(fmt, first, n))) [[unlikely]] {
      return false;
    }
  }
  return true;
}

template<typename OnRow>
IRS_FORCE_INLINE bool ForEachValidRow(const duckdb::UnifiedVectorFormat& fmt,
                                      uint32_t count, OnRow on_row) {
  if (fmt.validity.CannotHaveNull()) {
    return ForEachRow(fmt, 0, count, std::move(on_row));
  }
  return ForEachValidityWord(
    fmt, count, [&](uint32_t first, uint32_t, uint64_t rows) IRS_FORCE_INLINE {
      return AllSetBits(rows, [&](uint32_t bit) IRS_FORCE_INLINE {
        return on_row(first + bit, fmt.sel->get_index(first + bit));
      });
    });
}

template<typename OnRow, typename OnNull>
IRS_FORCE_INLINE bool ForEachValidRow(const duckdb::UnifiedVectorFormat& fmt,
                                      uint32_t count, OnRow on_row,
                                      OnNull on_null) {
  return ForEachValidRow(fmt, duckdb::idx_t{0}, count, std::move(on_row),
                         std::move(on_null));
}

template<typename OnNull>
IRS_FORCE_INLINE bool ForEachInvalidRow(const duckdb::UnifiedVectorFormat& fmt,
                                        uint32_t count, OnNull on_null) {
  return fmt.validity.CannotHaveNull() ||
         ForEachValidityWord(
           fmt, count,
           [&](uint32_t first, uint32_t n, uint64_t rows) IRS_FORCE_INLINE {
             return AllSetBits(rows ^ LowBits(n),
                               [&](uint32_t bit) IRS_FORCE_INLINE {
                                 return on_null(first + bit);
                               });
           });
}

inline bool HasInvalidRows(const duckdb::UnifiedVectorFormat& fmt,
                           uint32_t count) {
  if (IsIdentitySel(fmt)) {
    return !fmt.validity.CheckAllValid(count);
  }
  return !ForEachInvalidRow(fmt, count, [](uint32_t) { return false; });
}

template<typename OnRun>
IRS_FORCE_INLINE bool ForEachValidRun(const duckdb::UnifiedVectorFormat& fmt,
                                      uint32_t count, OnRun on_run) {
  if (count == 0) {
    return true;
  }
  if (fmt.validity.CannotHaveNull()) {
    return on_run(0, count);
  }
  constexpr auto kClosed = std::numeric_limits<uint32_t>::max();
  uint32_t run = kClosed;
  return ForEachValidityWord(
           fmt, count,
           [&](uint32_t first, uint32_t n, uint64_t rows) IRS_FORCE_INLINE {
             const auto before = (rows << 1) | uint64_t{run != kClosed};
             return AllSetBits((rows ^ before) & LowBits(n),
                               [&](uint32_t bit) IRS_FORCE_INLINE {
                                 const auto row = first + bit;
                                 if (run == kClosed) {
                                   run = row;
                                   return true;
                                 }
                                 const auto start = std::exchange(run, kClosed);
                                 return on_run(start, row - start);
                               });
           }) &&
         (run == kClosed || on_run(run, count - run));
}

struct BindContext {
  duckdb::ClientContext& client;
  absl::FunctionRef<bool(const duckdb::Expression&)> row_alone;
  duckdb::optional_ptr<const duckdb::SchemaCatalogEntry> schema;
};

struct MakeContext {
  duckdb::LogicalTypeId input;
  duckdb::SharedObjectCache& cache;
};

template<typename T, typename Config>
struct ChildOptions {
  using Owner = T;
  std::vector<std::unique_ptr<Config>> children;
};

template<typename T, typename Config>
auto SerdeFields(ChildOptions<T, Config>& options) {
  return std::tie(options.children);
}

template<typename T, typename Config>
auto SerdeFields(const ChildOptions<T, Config>& options) {
  return std::tie(options.children);
}

duckdb::LogicalTypeId TextOrBytes(std::string_view stage,
                                  const duckdb::LogicalType& input);

class Tokenizer {
 public:
  using ptr = std::unique_ptr<Tokenizer>;

  explicit Tokenizer(TokenTraits traits) noexcept : _traits{traits} {}
  virtual ~Tokenizer() = default;

  virtual TypeInfo::type_id type() const noexcept = 0;

  TokenTraits Traits() const noexcept { return _traits; }

  virtual void Bind(duckdb::ClientContext& /*ctx*/) {}

  virtual void Unbind() noexcept {}

  virtual size_t MemoryUsage() const noexcept { return 0; }

  virtual BlockTraits WantedBlockTraits() const noexcept { return {}; }

  virtual bool Fill(const duckdb::string_t& value, TokenSink& sink,
                    FillCtx ctx) = 0;

  bool Fill(const duckdb::string_t& value, doc_id_t doc, TokenSink& sink,
            FillCtx ctx) {
    sink.BeginValue(doc, value.GetSize());
    const bool ok = Fill(value, sink, ctx);
    if (!ok) [[unlikely]] {
      sink.RejectValue();
    }
    sink.EndValue();
    return ok;
  }

  virtual void Fill(const duckdb::UnifiedVectorFormat& fmt, uint32_t count,
                    doc_id_t first_doc, TokenSink& sink, FillCtx ctx) = 0;

  virtual bool FillTokens(std::span<const duckdb::string_t> /*tokens*/,
                          TokenSink& /*sink*/, FillCtx /*ctx*/) {
    return false;
  }

  virtual bool Scan(const duckdb::string_t& value, ScanSink& sink,
                    BlockTraits known) {
    return Fill(value, sink,
                {.layout = TokenLayout::TermsPos, .traits = known});
  }

  bool FillTokens(std::span<const duckdb::string_t> tokens, doc_id_t doc,
                  TokenSink& sink, FillCtx ctx) {
    uint32_t size = 0;
    for (const auto& token : tokens) {
      size += token.GetSize();
    }
    sink.BeginValue(doc, size);
    const bool ok = FillTokens(tokens, sink, ctx);
    if (!ok) [[unlikely]] {
      sink.RejectValue();
    }
    sink.EndValue();
    return ok;
  }

  virtual void FillRow(const duckdb::UnifiedVectorFormat& values,
                       duckdb::idx_t offset, uint32_t count, doc_id_t doc,
                       TokenSink& sink, FillCtx ctx) {
    const auto* data =
      duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(values);
    ForEachValidRow(values, offset, count, [&](uint32_t, uint32_t idx) {
      Fill(data[idx], doc, sink, ctx);
      return true;
    });
  }

 private:
  TokenTraits _traits;
};

// The generic per-block preparation step: derive only the facts some
// consumer declared it wants; every trait is an all-valid-values property.
inline BlockTraits ComputeBlockTraits(const duckdb::UnifiedVectorFormat& fmt,
                                      uint32_t count,
                                      const duckdb::string_t* data,
                                      BlockTraits wanted, BlockTraits known) {
  if (wanted.ascii && !known.ascii) {
    known.ascii =
      ForEachValidRow(fmt, count, [&](uint32_t, uint32_t idx) IRS_FORCE_INLINE {
        return utf8_utils::IsAscii(data[idx].GetData(), data[idx].GetSize());
      });
  }
  return known;
}

IRS_FORCE_INLINE inline BlockTraits ComputeValueTraits(
  const duckdb::string_t& value, BlockTraits wanted, BlockTraits known) {
  if (wanted.ascii && !known.ascii) {
    known.ascii = utf8_utils::IsAscii(value.GetData(), value.GetSize());
  }
  return known;
}

template<typename Impl>
class TypedTokenizer : public Tokenizer {
 public:
  using Tokenizer::Fill;
  using Tokenizer::FillTokens;
  using Tokenizer::Tokenizer;

  template<typename Self = Impl>
  static ptr Make(const typename Self::Options& options,
                  const MakeContext& ctx) {
    if constexpr (std::is_constructible_v<Self, const typename Self::Options&,
                                          const MakeContext&>) {
      return std::make_unique<Self>(options, ctx);
    } else {
      return std::make_unique<Self>(options);
    }
  }

  TypeInfo::type_id type() const noexcept final {
    return irs::Type<Impl>::id();
  }

  constexpr std::tuple<> PrepareBatch(BlockTraits) { return {}; }

  void FillRow(const duckdb::UnifiedVectorFormat& values, duckdb::idx_t offset,
               uint32_t count, doc_id_t doc, TokenSink& sink,
               FillCtx ctx) override;

  bool Fill(const duckdb::string_t& value, TokenSink& sink, FillCtx ctx) final;

  void Fill(const duckdb::UnifiedVectorFormat& fmt, uint32_t count,
            doc_id_t first_doc, TokenSink& sink, FillCtx ctx) final;

 protected:
  template<typename AppendValue>
  static bool FillValues(Impl& self, const duckdb::UnifiedVectorFormat& values,
                         duckdb::idx_t offset, uint32_t count, doc_id_t doc,
                         TokenSink& sink, FillCtx ctx, AppendValue&& append);

  template<typename Sink>
  bool ScanWithProgress(const duckdb::string_t& value, Sink& sink,
                        BlockTraits known);
};

}  // namespace irs::analysis
