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

#include <absl/synchronization/mutex.h>

#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/byte_set.hpp"
#include "iresearch/utils/containers/tracked_hash.hpp"
#include "iresearch/utils/regexp_utils.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"
#include "re2/prog.h"

namespace irs {

class RegexpAcceptor {
 public:
  using PayloadType = byte_type;
  static constexpr bool kHasPayload = false;
  static constexpr bool kCheapRuns = true;
  static constexpr bool kMayBeUnknown = true;

  static constexpr uint32_t kMaxLabel = 255;

  using Mask = ByteSet;

  struct Row {
    Mask loop;
    const int* set{nullptr};
    uint32_t set_size{0};
    uint32_t context{0};
    std::atomic_bool built{false};
    bool accept{false};
    bool dead{false};
    bool unknown{false};
    bool assertions{false};
    uint8_t lo{1};
    uint8_t hi{0};

    std::atomic<const Row*>* Next() noexcept {
      return reinterpret_cast<std::atomic<const Row*>*>(this + 1);
    }
    const std::atomic<const Row*>* Next() const noexcept {
      return reinterpret_cast<const std::atomic<const Row*>*>(this + 1);
    }
  };

  using State = const Row*;

  struct WildcardTag {};

  enum class PartKind : uint8_t {
    Term,
    Prefix,
    Wildcard,
    Perl,
    PosixEre,
    WildcardBytes,
    PerlBytes,
    PosixEreBytes,
  };

  struct Part {
    PartKind kind;
    bytes_view pattern;
  };

  struct ExemptKey {
    TrackedBstring key;
    bool prefix;
  };

  static constexpr int64_t kDefaultMaxMem = 64 << 20;
  static constexpr size_t kDefaultMaxDfaMem = size_t{16} << 20;

  RegexpAcceptor(bytes_view pattern, RegexpSyntax syntax = RegexpSyntax::Perl,
                 int64_t max_mem = kDefaultMaxMem,
                 size_t max_dfa_mem = kDefaultMaxDfaMem);
  RegexpAcceptor(WildcardTag, bytes_view pattern,
                 int64_t max_mem = kDefaultMaxMem,
                 size_t max_dfa_mem = kDefaultMaxDfaMem);
  explicit RegexpAcceptor(std::span<const Part> parts,
                          int64_t max_mem = kDefaultMaxMem,
                          size_t max_dfa_mem = kDefaultMaxDfaMem);
  RegexpAcceptor(const RegexpAcceptor&) = delete;
  RegexpAcceptor& operator=(const RegexpAcceptor&) = delete;
  ~RegexpAcceptor();

  bool ok() const noexcept { return _start && !_start->dead; }

  std::string_view Error() const noexcept { return _error; }

  State Start() const noexcept { return _start; }

  bytes_view LowerBound() const noexcept { return _lower; }

  bool MatchesByLiteral() const noexcept { return _contained; }

  std::span<const TrackedBstring> RequiredSuffixes() const noexcept {
    return _suffixes;
  }

  std::span<const ExemptKey> ExemptKeys() const noexcept { return _exempt; }

  bytes_view RequiredInfix() const noexcept { return _infix; }

  const KeyBytes& Bytes() const noexcept { return _bytes; }

  bool Finite() const noexcept { return _finite; }

  std::span<const TrackedBstring> Literals() const noexcept {
    return _literals;
  }

  const std::array<uint8_t, kMaxLabel + 1>& Bytemap() const noexcept {
    return _bytemap;
  }

  static bool Alive(State state) noexcept { return !state->dead; }

  static bool Unknown(State state) noexcept { return state->unknown; }

  State Step(State from, byte_type label) const {
    const auto c = _bytemap[label];
    if (const auto* next = from->Next()[c].load(std::memory_order_acquire))
      [[likely]] {
      return next;
    }
    return StepSlow(from, c);
  }

  bool Accept(State state, PayloadType& payload) const noexcept {
    payload = 0;
    return state->accept;
  }

  static size_t Stay(const Mask& loop, const byte_type* p, size_t n) noexcept {
    constexpr size_t kBlock = 16;
    constexpr uint32_t kAll = (uint32_t{1} << kBlock) - 1;
    if (n == 0 || !loop.Contains(p[0])) {
      return 0;
    }
    size_t i = 1;
    for (; i + kBlock <= n; i += kBlock) {
      const auto stays = ClassifyByteSet16(p + i, loop);
      if (stays != kAll) {
        return i + static_cast<size_t>(std::countr_one(stays));
      }
    }
    for (; i != n; ++i) {
      if (!loop.Contains(p[i])) {
        return i;
      }
    }
    return n;
  }

  size_t StepRun(State from, const byte_type* p, size_t n, State& out) const {
    const auto i = Stay(Built(from).loop, p, n);
    out = i == n ? from : Step(from, p[i]);
    return i;
  }

  bool LiveRange(State state, uint32_t& lo, uint32_t& hi) const {
    const auto& row = Built(state);
    lo = row.lo;
    hi = row.hi;
    return row.lo <= row.hi;
  }

  bool Matches(bytes_view term) const;

  size_t MemoryUsage() const;

 private:
  static constexpr size_t kMaxBoundLength = 32;
  static constexpr size_t kFloodRows = 256;
  static constexpr size_t kChunkBytes = size_t{64} << 10;

  void Compile(bytes_view pattern, RegexpSyntax syntax, bool wildcard,
               int64_t max_mem);
  void CompileParts(std::span<const Part> parts, int64_t max_mem);
  void Setup();

  re2::Prog::Inst* Inst(int id) const noexcept {
    return id < _split ? _prog->inst(id) : _bytes_prog->inst(id - _split);
  }
  int Out(int id, re2::Prog::Inst* ip) const noexcept {
    return ip->out() + (id < _split ? 0 : _split);
  }
  bool Fail(int id) const noexcept { return id == 0 || id == _split; }
  int Size() const noexcept {
    return _bytes_prog ? _split + _bytes_prog->size() : _split;
  }
  template<typename Ints, typename Indices>
  void AddStarts(Ints& queue, Indices& index, Ints& stack) const;

  const Row& Built(State state) const {
    if (!state->built.load(std::memory_order_acquire)) [[unlikely]] {
      Build(const_cast<Row*>(state));
    }
    return *state;
  }

  State StepSlow(State from, uint8_t c) const;
  ByteSet DeadBytesLocked() const;
  void Build(Row* row) const;
  void BuildLocked(Row* row) const;
  State InternLocked(std::span<const int> queue, uint32_t context) const;
  size_t RowBytes(size_t set_size) const noexcept;
  Row* AllocateLocked(size_t set_size) const;
  template<typename Ints, typename Indices>
  void AddToQueue(Ints& queue, Indices& index, Ints& stack, int id,
                  uint32_t satisfied) const;
  template<typename Ints, typename Indices>
  void Resolve(const int* set, uint32_t size, uint32_t satisfied, Ints& queue,
               Indices& index, Ints& stack) const;
  bool Simulate(State from, bytes_view rest) const;

  mutable LocalBudget _budget;
  std::unique_ptr<re2::Prog> _prog;
  std::array<uint8_t, kMaxLabel + 1> _bytemap{};
  std::array<uint8_t, kMaxLabel + 1> _representative{};
  uint32_t _classes{0};
  State _start{nullptr};
  TrackedBstring _lower{TrackedAllocator<>{_budget}};
  TrackedVector<TrackedBstring> _suffixes{TrackedAllocator<>{_budget}};
  TrackedVector<ExemptKey> _exempt{TrackedAllocator<>{_budget}};
  TrackedBstring _infix{TrackedAllocator<>{_budget}};
  TrackedVector<TrackedBstring> _literals{TrackedAllocator<>{_budget}};
  KeyBytes _bytes;
  TrackedString _error{TrackedAllocator<>{_budget}};
  bool _finite{false};
  bool _text{true};
  bool _contained{false};
  size_t _max_dfa_mem{kDefaultMaxDfaMem};

  mutable absl::Mutex _mutex;
  mutable containers::TrackedFlatHashMap<std::string_view, Row*> _rows{
    TrackedAllocator<>{_budget}};
  mutable TrackedVector<TrackedVector<std::byte>> _chunks{
    TrackedAllocator<>{_budget}};
  mutable size_t _chunk_used{kChunkBytes};
  mutable size_t _chunk_size{kChunkBytes};
  mutable size_t _arena_bytes{0};
  mutable size_t _dfa_mem{0};
  mutable Row* _dead{nullptr};
  mutable Row* _unknown{nullptr};
  mutable TrackedVector<int> _queue{TrackedAllocator<>{_budget}};
  mutable TrackedVector<uint32_t> _index{TrackedAllocator<>{_budget}};
  mutable TrackedVector<int> _stack{TrackedAllocator<>{_budget}};
  mutable TrackedVector<int> _canon{TrackedAllocator<>{_budget}};
  mutable TrackedVector<int> _resolved{TrackedAllocator<>{_budget}};
  mutable TrackedVector<uint32_t> _resolved_index{TrackedAllocator<>{_budget}};
  std::unique_ptr<re2::Prog> _bytes_prog;
  int _split{0};
};

}  // namespace irs
