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
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/automaton/ranged_automaton.hpp"
#include "iresearch/utils/automaton/regexp_pattern.hpp"
#include "iresearch/utils/bits/byte_set.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/small_vector.hpp"
#include "iresearch/utils/string/string.hpp"
#include "re2/prog.h"

namespace irs {

struct RegexpRow : RangedRow {
  bool assertions{false};
  uint32_t set_size{0};
  uint32_t context{0};
  const int* set{nullptr};
};

class RegexpAcceptor : public RangedAutomaton<RegexpRow> {
 public:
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
    bstring key;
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

  bool ok() const noexcept { return _start && !_start->dead; }

  std::string_view Error() const noexcept { return _error; }

  bytes_view LowerBound() const noexcept { return _lower; }

  bool MatchesByLiteral() const noexcept { return _contained; }

  std::span<const bstring> RequiredSuffixes() const noexcept {
    return _suffixes;
  }

  std::span<const ExemptKey> ExemptKeys() const noexcept { return _exempt; }

  bytes_view RequiredInfix() const noexcept { return _infix; }

  const KeyBytes& Bytes() const noexcept { return _bytes; }

  bool Finite() const noexcept { return _finite; }

  std::span<const bstring> Literals() const noexcept { return _literals; }

  State TargetLocked(const Row& from, byte_type label) const;

  bool Matches(bytes_view term) const;

  size_t MemoryUsage() const;

 private:
  static constexpr size_t kMaxBoundLength = 32;
  static constexpr size_t kFloodRows = 256;
  static constexpr size_t kLargeProgram = 16384;
  static constexpr size_t kMaxKnown = 1024;
  static constexpr size_t kFewSteps = 6;

  struct Known {
    std::array<int, kFewSteps> steps{};
    State target{nullptr};
  };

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
  void AddStarts(std::vector<int>& queue, std::span<uint32_t> index,
                 std::vector<int>& stack) const;

  ByteSet DeadBytesLocked() const;
  void CollectLocked(const Row& from, uint32_t before) const;
  State InternLocked(std::span<const int> queue, uint32_t context) const;
  void AddToQueue(std::vector<int>& queue, std::span<uint32_t> index,
                  std::vector<int>& stack, int id, uint32_t satisfied) const;
  void Resolve(const int* set, uint32_t size, uint32_t satisfied,
               std::vector<int>& queue, std::span<uint32_t> index,
               std::vector<int>& stack) const;
  bool Simulate(State from, bytes_view rest) const;

  std::unique_ptr<re2::Prog> _prog;
  bool _finite{false};
  bool _text{true};
  bool _contained{false};
  int _split{0};
  bstring _lower;
  std::vector<bstring> _suffixes;
  std::vector<ExemptKey> _exempt;
  bstring _infix;
  std::vector<bstring> _literals;
  KeyBytes _bytes;
  std::string _error;

  mutable containers::FlatHashMap<std::string_view, Row*> _rows;
  mutable std::vector<Known> _known;
  mutable std::vector<containers::SmallVector<int, kFewSteps>> _steps;
  mutable std::pair<const Row*, uint32_t> _collected;
  mutable std::vector<int> _queue;
  mutable std::vector<uint32_t> _index;
  mutable std::vector<int> _stack;
  mutable std::vector<int> _canon;
  mutable std::vector<int> _resolved;
  mutable std::vector<uint32_t> _resolved_index;
  std::unique_ptr<re2::Prog> _bytes_prog;
};

}  // namespace irs
