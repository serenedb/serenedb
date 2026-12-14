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

#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/common/optional_ptr.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/unified_vector_format.hpp>
#include <iresearch/planner/expression.hpp>
#include <iresearch/storage/shared_object_cache.hpp>
#include <memory>
#include <optional>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <vector>

#include "iresearch/analysis/scan_sink.hpp"
#include "iresearch/analysis/text/classify/block_masks.hpp"
#include "iresearch/analysis/token_sink.hpp"
#include "iresearch/analysis/tokenizer_tree.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"
#include "iresearch/utils/type_id.hpp"
#include "iresearch/utils/type_info.hpp"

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

template<typename OnRow,
         typename OnNull = decltype([](uint32_t) { return true; })>
IRS_FORCE_INLINE bool ForEachValidRow(const duckdb::UnifiedVectorFormat& fmt,
                                      duckdb::idx_t base, uint32_t count,
                                      OnRow on_row, OnNull on_null = {}) {
  if (fmt.validity.CannotHaveNull()) {
    for (uint32_t i = 0; i < count; ++i) {
      if (!on_row(i, fmt.sel->get_index(base + i))) [[unlikely]] {
        return false;
      }
    }
    return true;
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

template<typename OnRow,
         typename OnNull = decltype([](uint32_t) { return true; })>
IRS_FORCE_INLINE bool ForEachValidRow(const duckdb::UnifiedVectorFormat& fmt,
                                      uint32_t count, OnRow on_row,
                                      OnNull on_null = {}) {
  return ForEachValidRow(fmt, 0, count, std::move(on_row), std::move(on_null));
}

inline bool IsIdentitySel(const duckdb::UnifiedVectorFormat& fmt) {
  return fmt.sel == duckdb::FlatVector::IncrementalSelectionVector();
}

template<typename OnNull>
IRS_FORCE_INLINE bool ForEachInvalidRow(const duckdb::UnifiedVectorFormat& fmt,
                                        uint32_t count, OnNull on_null) {
  return ForEachValidRow(
    fmt, count, [](uint32_t, uint32_t) { return true; }, std::move(on_null));
}

inline bool HasInvalidRows(const duckdb::UnifiedVectorFormat& fmt,
                           uint32_t count) {
  if (IsIdentitySel(fmt)) {
    return !fmt.validity.CheckAllValid(count);
  }
  if (fmt.validity.CannotHaveNull()) {
    return false;
  }
  return !ForEachInvalidRow(fmt, count, [](uint32_t) { return false; });
}

template<typename OnRun>
IRS_FORCE_INLINE bool ForEachValidRun(const duckdb::UnifiedVectorFormat& fmt,
                                      uint32_t count, OnRun on_run) {
  if (count != 0 && fmt.validity.CannotHaveNull()) {
    return on_run(0, count);
  }
  uint32_t i = 0;
  while (i < count) {
    while (i < count && !fmt.validity.RowIsValid(fmt.sel->get_index(i))) {
      ++i;
    }
    const uint32_t run = i;
    while (i < count && fmt.validity.RowIsValid(fmt.sel->get_index(i))) {
      ++i;
    }
    if (i != run && !on_run(run, i - run)) [[unlikely]] {
      return false;
    }
  }
  return true;
}

struct BindContext {
  duckdb::ClientContext& client;
  absl::FunctionRef<bool(const duckdb::Expression&)> row_alone;
  duckdb::optional_ptr<const duckdb::SchemaCatalogEntry> schema;
};

struct MakeContext {
  duckdb::LogicalTypeId input;
  duckdb::SharedObjectCache& cache;
  TrackedAllocator<> alloc;
};

template<typename T, typename Config>
struct ChildOptions {
  using Owner = T;
  using Children = TreeChildren<Config>;
  Children children;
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
  using ptr = TrackedUniquePtr<Tokenizer>;

  Tokenizer(TrackedAllocator<> alloc, TokenTraits traits) noexcept
    : _traits{traits}, _scratch{alloc} {}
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

 protected:
  TrackedAllocator<> Scratch() noexcept { return TrackedAllocator<>{_scratch}; }

 private:
  TokenTraits _traits;
  LocalBudget _scratch;
};

using Tokenizers = TrackedVector<Tokenizer::ptr>;

// The generic per-block preparation step: derive only the facts some
// consumer declared it wants; every trait is an all-valid-values property.
inline BlockTraits ComputeBlockTraits(const duckdb::UnifiedVectorFormat& fmt,
                                      uint32_t count,
                                      const duckdb::string_t* data,
                                      BlockTraits wanted, BlockTraits known) {
  if (wanted.ascii && !known.ascii) {
    known.ascii =
      ForEachValidRow(fmt, count, [&](uint32_t, uint32_t idx) IRS_FORCE_INLINE {
        return classify::IsAsciiValue(data[idx].GetData(), data[idx].GetSize());
      });
  }
  return known;
}

IRS_FORCE_INLINE inline BlockTraits ComputeValueTraits(
  const duckdb::string_t& value, BlockTraits wanted, BlockTraits known) {
  if (wanted.ascii && !known.ascii) {
    known.ascii = classify::IsAsciiValue(value.GetData(), value.GetSize());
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
    if constexpr (std::is_constructible_v<Self, TrackedAllocator<>,
                                          const typename Self::Options&,
                                          const MakeContext&>) {
      return MakeTrackedObject<Self>(ctx.alloc, options, ctx);
    } else {
      return MakeTrackedObject<Self>(ctx.alloc, options);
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
