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

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>

#include <duckdb/common/types/string_type.hpp>
#include <span>
#include <string_view>
#include <type_traits>
#include <vector>

#include "iresearch/analysis/token_sink.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/containers/tracked_buffer.hpp"
#include "iresearch/utils/empty.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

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

  ~ValueTokens() {
    const auto alloc = _arena.Account();
    _terms.Free(alloc);
    _store.Free(alloc);
    if constexpr (L != TokenLayout::Terms) {
      _pos.Free(alloc);
    }
    if constexpr (L == TokenLayout::TermsPosOffs) {
      _offs_start.Free(alloc);
      _offs_end.Free(alloc);
    }
  }

  std::span<const duckdb::string_t> terms() const noexcept {
    return {_terms.data(), _terms.size()};
  }
  bytes_view store() const noexcept { return {_store.data(), _store.size()}; }
  bool interned() const noexcept { return _interned; }

  std::span<const uint32_t> pos() const noexcept
    requires(L != TokenLayout::Terms)
  {
    return {_pos.data(), _pos.size()};
  }

  std::span<const uint32_t> offs_start() const noexcept
    requires(L == TokenLayout::TermsPosOffs)
  {
    return {_offs_start.data(), _offs_start.size()};
  }

  std::span<const uint32_t> offs_end() const noexcept
    requires(L == TokenLayout::TermsPosOffs)
  {
    return {_offs_end.data(), _offs_end.size()};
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
    _dense_pos = 0;
    const auto size = value.GetSize();
    _val_begin =
      size > duckdb::string_t::INLINE_LENGTH ? value.GetData() : nullptr;
    _val_end = _val_begin ? _val_begin + size : nullptr;
  }

  void Assign(std::span<const duckdb::string_t> terms)
    requires(L == TokenLayout::TermsPos)
  {
    Discard();
    const auto alloc = _arena.Account();
    absl::c_copy(terms, _terms.Append(alloc, terms.size()));
    auto* const pos = _pos.Append(alloc, terms.size());
    for (uint32_t i = 0; i < terms.size(); ++i) {
      pos[i] = i + 1;
    }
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
    const auto alloc = _arena.Account();
    auto* const terms = _terms.Append(alloc, count);
    absl::c_copy(std::span{batch.terms, count}, terms);
    for (uint32_t i = 0; i < count; ++i) {
      const auto size = terms[i].GetSize();
      if (size <= duckdb::string_t::INLINE_LENGTH) [[likely]] {
        continue;
      }
      const auto* data = terms[i].GetData();
      if (_val_begin && data >= _val_begin && data + size <= _val_end) {
        continue;
      }
      terms[i] = Intern(data, static_cast<uint32_t>(size));
    }
    if constexpr (L != TokenLayout::Terms) {
      auto* const pos = _pos.Append(alloc, count);
      if (_dense) {
        for (uint32_t i = 0; i < count; ++i) {
          pos[i] = _dense_pos + 1 + i;
        }
        _dense_pos += count;
      } else {
        absl::c_copy(std::span{batch.pos, count}, pos);
      }
    }
    if constexpr (L == TokenLayout::TermsPosOffs) {
      if (_offsets) {
        absl::c_copy(std::span{batch.offs_start, count},
                     _offs_start.Append(alloc, count));
        absl::c_copy(std::span{batch.offs_end, count},
                     _offs_end.Append(alloc, count));
      }
    }
  }

  void OnStore(doc_id_t, bytes_view blob) final {
    _store.Overwrite(_arena.Account(), blob.size(), [&](byte_type* p) {
      absl::c_copy(blob, p);
      return blob.size();
    });
  }

 private:
  static constexpr size_t kMaxRetainedArenaBytes = 64 * 1024;

  ValueTokens(TrackedAllocator<> alloc, TokenTraits producer)
    : _arena{alloc.Budget(), {.keep = kMaxRetainedArenaBytes}},
      _dense{!producer.explicit_pos},
      _offsets{producer.offsets} {}

  IRS_NO_INLINE duckdb::string_t Intern(const char* data, uint32_t size) {
    _interned = true;
    return ArenaString(_arena, std::string_view{data, size});
  }

  ArenaAllocator _arena;
  containers::TrackedBuffer<duckdb::string_t> _terms;
  [[no_unique_address]] utils::Need<L != TokenLayout::Terms,
                                    containers::TrackedBuffer<uint32_t>> _pos;
  [[no_unique_address]] utils::Need<L == TokenLayout::TermsPosOffs,
                                    containers::TrackedBuffer<uint32_t>>
    _offs_start;
  [[no_unique_address]] utils::Need<L == TokenLayout::TermsPosOffs,
                                    containers::TrackedBuffer<uint32_t>>
    _offs_end;
  containers::TrackedBuffer<byte_type> _store;
  const char* _val_begin = nullptr;
  const char* _val_end = nullptr;
  uint32_t _dense_pos = 0;
  bool _dense = true;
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
