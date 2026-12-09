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

#include <absl/cleanup/cleanup.h>

#include <duckdb/common/types/string_type.hpp>
#include <ranges>
#include <span>
#include <string_view>
#include <type_traits>
#include <vector>

#include "iresearch/analysis/token_sink.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/empty.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

struct ValueWindow {
  const char* begin = nullptr;
  const char* end = nullptr;
  uint32_t dense_pos = 0;
  bool dense = true;

  void Reset(duckdb::string_t value) noexcept {
    dense_pos = 0;
    const auto size = value.GetSize();
    begin = size > duckdb::string_t::INLINE_LENGTH ? value.GetData() : nullptr;
    end = begin ? begin + size : nullptr;
  }

  bool AppendTerms(const TokenBatch& batch,
                   TrackedVector<duckdb::string_t>& terms,
                   ArenaAllocator& arena) {
    const auto count = batch.count;
    const auto first = terms.size();
    terms.insert(terms.end(), batch.terms, batch.terms + count);
    auto* const added = terms.data() + first;
    bool interned = false;
    for (uint32_t i = 0; i < count; ++i) {
      const auto size = added[i].GetSize();
      if (size <= duckdb::string_t::INLINE_LENGTH) [[likely]] {
        continue;
      }
      const auto* data = added[i].GetData();
      if (begin && data >= begin && data + size <= end) {
        continue;
      }
      interned = true;
      added[i] = Intern(arena, data, static_cast<uint32_t>(size));
    }
    return interned;
  }

  void AppendPos(const TokenBatch& batch, TrackedVector<uint32_t>& pos) {
    const auto count = batch.count;
    if (dense) {
      const auto ordinals =
        std::views::iota(dense_pos + 1, dense_pos + 1 + count);
      pos.insert(pos.end(), ordinals.begin(), ordinals.end());
      dense_pos += count;
    } else {
      pos.insert(pos.end(), batch.pos, batch.pos + count);
    }
  }

 private:
  IRS_NO_INLINE static duckdb::string_t Intern(ArenaAllocator& arena,
                                               const char* data,
                                               uint32_t size) {
    return ArenaString(arena, std::string_view{data, size});
  }
};

template<TokenLayout L = TokenLayout::Terms>
class ValueTokens final : public TokenConsumer, public StoreSink {
 public:
  static constexpr TokenLayout kLayout = L;

  explicit ValueTokens(TrackedAllocator<> alloc)
    requires(L == TokenLayout::Terms)
    : ValueTokens{alloc, TokenTraits{}} {}

  ValueTokens(TokenTraits producer, TrackedAllocator<> alloc)
    requires(L != TokenLayout::Terms)
    : ValueTokens{alloc, producer} {}

  ValueTokens(const ValueTokens&) = delete;
  ValueTokens& operator=(const ValueTokens&) = delete;

  std::span<const duckdb::string_t> terms() const noexcept { return _terms; }
  bytes_view store() const noexcept { return _store; }
  bool interned() const noexcept { return _interned; }

  std::span<const uint32_t> pos() const noexcept
    requires(L != TokenLayout::Terms)
  {
    return _pos;
  }

  std::span<const uint32_t> offs_start() const noexcept
    requires(L == TokenLayout::TermsPosOffs)
  {
    return _offs_start;
  }

  std::span<const uint32_t> offs_end() const noexcept
    requires(L == TokenLayout::TermsPosOffs)
  {
    return _offs_end;
  }

  size_t MemoryUsage() const noexcept {
    size_t size = _terms.capacity() * sizeof(duckdb::string_t) +
                  _store.capacity() + _arena.SizeInBytes();
    if constexpr (L != TokenLayout::Terms) {
      size += _pos.capacity() * sizeof(uint32_t);
    }
    if constexpr (L == TokenLayout::TermsPosOffs) {
      size +=
        (_offs_start.capacity() + _offs_end.capacity()) * sizeof(uint32_t);
    }
    return size;
  }

  void Prepare(duckdb::string_t value) {
    Discard();
    if (_interned) {
      _arena.Rewind();
      _interned = false;
    }
    _window.Reset(value);
  }

  void Assign(std::span<const duckdb::string_t> terms)
    requires(L == TokenLayout::TermsPos)
  {
    Discard();
    _terms.assign(terms.begin(), terms.end());
    const auto ordinals = std::views::iota(
      uint32_t{1}, uint32_t{1} + static_cast<uint32_t>(terms.size()));
    _pos.assign(ordinals.begin(), ordinals.end());
  }

  void Discard() noexcept {
    _terms.clear();
    _store.clear();
    if constexpr (L != TokenLayout::Terms) {
      _pos.clear();
    }
    if constexpr (L == TokenLayout::TermsPosOffs) {
      _offs_start.clear();
      _offs_end.clear();
    }
  }

  void Consume(TokenBatch& batch, DocRuns) final {
    const auto count = batch.count;
    if (_window.AppendTerms(batch, _terms, _arena)) {
      _interned = true;
    }
    if constexpr (L != TokenLayout::Terms) {
      _window.AppendPos(batch, _pos);
    }
    if constexpr (L == TokenLayout::TermsPosOffs) {
      if (_offsets) {
        _offs_start.insert(_offs_start.end(), batch.offs_start,
                           batch.offs_start + count);
        _offs_end.insert(_offs_end.end(), batch.offs_end,
                         batch.offs_end + count);
      }
    }
  }

  void OnStore(doc_id_t, bytes_view blob) final {
    _store.assign(blob.data(), blob.size());
  }

 private:
  ValueTokens(TrackedAllocator<> alloc, TokenTraits producer)
    : _arena{alloc.Budget(), {.keep = kMaxRetainedArenaBytes}},
      _terms{alloc},
      _pos{alloc},
      _offs_start{alloc},
      _offs_end{alloc},
      _store{alloc},
      _window{.dense = !producer.explicit_pos},
      _offsets{producer.offsets} {}

  ArenaAllocator _arena;
  TrackedVector<duckdb::string_t> _terms;
  [[no_unique_address]] utils::Need<L != TokenLayout::Terms,
                                    TrackedVector<uint32_t>> _pos;
  [[no_unique_address]] utils::Need<L == TokenLayout::TermsPosOffs,
                                    TrackedVector<uint32_t>> _offs_start;
  [[no_unique_address]] utils::Need<L == TokenLayout::TermsPosOffs,
                                    TrackedVector<uint32_t>> _offs_end;
  TrackedBstring _store;
  ValueWindow _window;
  bool _offsets = false;
  bool _interned = false;
};

class ValueAnalyzer {
 public:
  explicit ValueAnalyzer(TrackedAllocator<> alloc) : _writer{alloc} {}

  template<typename Consumer>
  IRS_FORCE_INLINE bool Analyze(analysis::Tokenizer& tokenizer,
                                duckdb::string_t value, Consumer& out,
                                BlockTraits traits = {}) {
    StoreSink* store = nullptr;
    if constexpr (std::is_base_of_v<StoreSink, Consumer>) {
      store = &out;
    }
    _writer.Bind(out, store);
    out.Prepare(value);
    const FillCtx ctx{Consumer::kLayout, traits};
    absl::Cleanup discard = [&] { Discard(out); };
    bool ok;
    if constexpr (Consumer::kLayout == TokenLayout::TermsPosOffs) {
      ok = tokenizer.Fill(value, doc_limits::min(), _writer, ctx);
    } else {
      ok = tokenizer.Fill(value, _writer, ctx);
    }
    if (!ok) [[unlikely]] {
      return false;
    }
    _writer.Finish();
    std::move(discard).Cancel();
    return true;
  }

  size_t MemoryUsage() const noexcept { return sizeof(TokenSink); }

 private:
  template<typename Consumer>
  IRS_NO_INLINE void Discard(Consumer& out) noexcept {
    _writer.Discard();
    out.Discard();
  }

  TokenSink _writer;
};

class ScanAnalyzer {
 public:
  explicit ScanAnalyzer(TrackedAllocator<> alloc) : _writer{alloc} {}

  const TokenBatch& Batch() const noexcept { return _writer.Batch(); }

  template<typename Consumer>
  IRS_FORCE_INLINE bool Scan(analysis::Tokenizer& tokenizer,
                             duckdb::string_t value, Consumer& out) {
    static_assert(Consumer::kLayout == TokenLayout::TermsPos);
    _writer.Bind(out, nullptr);
    absl::Cleanup discard = [&] { _writer.Discard(); };
    out.Prepare(value);
    _writer.BeginScan();
    if (!tokenizer.Scan(value, _writer, {})) [[unlikely]] {
      out.Discard();
      return false;
    }
    _writer.Finish();
    std::move(discard).Cancel();
    return true;
  }

 private:
  ScanSink _writer;
};

}  // namespace irs
