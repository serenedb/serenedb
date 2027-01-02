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

#include <algorithm>
#include <array>
#include <bitset>
#include <cstdint>
#include <span>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::detail {

inline constexpr uint32_t kMostVerified = 128;

template<typename Verifier>
class VerifiedBatch {
 public:
  template<typename Approx>
  doc_id_t Next(Approx& approx, Verifier& verifier) {
    if (_at + 1 < _count) {
      return _docs[++_at];
    }
    _size = std::min(_size * 2, kMostVerified);
    return Fill(approx.Next(), approx, verifier);
  }

  template<typename Approx>
  doc_id_t Seek(Approx& approx, Verifier& verifier, doc_id_t target) {
    while (_at < _count && _docs[_at] < target) {
      ++_at;
    }
    if (_at < _count) {
      return _docs[_at];
    }
    _size = std::max<uint32_t>(_size / 2, 1);
    return Fill(approx.Seek(target), approx, verifier);
  }

  bool Match(doc_id_t doc) const {
    SDB_ASSERT(_at < _count && _docs[_at] == doc);
    return _matched[_at];
  }

 private:
  template<typename Approx>
  doc_id_t Fill(doc_id_t first, Approx& approx, Verifier& verifier) {
    _at = 0;
    _count = 0;
    if (doc_limits::eof(first)) {
      return first;
    }
    _docs[_count++] = first;
    while (_count < _size) {
      const auto doc = approx.Next();
      if (doc_limits::eof(doc)) {
        break;
      }
      _docs[_count++] = doc;
    }
    verifier.Check(std::span<const doc_id_t>{_docs.data(), _count}, _matched);
    return first;
  }

  std::array<doc_id_t, kMostVerified> _docs;
  std::bitset<kMostVerified> _matched;
  uint32_t _count = 0;
  uint32_t _at = 0;
  uint32_t _size = 4;
};

template<typename Verifier>
class ProbedBatch {
 public:
  template<typename Approx>
  doc_id_t Probe(Approx& approx, doc_id_t target) {
    while (_at != _count && _docs[_at] < target) {
      ++_at;
    }
    if (_at != _count) {
      return _docs[_at];
    }
    return target < _next ? _next : approx.Probe(target);
  }

  template<typename Approx>
  bool Match(Approx& approx, Verifier& verifier, doc_id_t doc) {
    if (_at != _count && _docs[_at] == doc) {
      ++_asked;
      return _matched[_at];
    }
    const bool foreseen = doc == _next && 2 * _asked >= _count;
    _size = foreseen ? std::min(_size * 2, kMostVerified)
                     : std::max<uint32_t>(_size / 2, 1);
    Fill(approx, doc);
    verifier.Check(std::span<const doc_id_t>{_docs.data(), _count}, _matched);
    return _matched[0];
  }

 private:
  template<typename Approx>
  void Fill(Approx& approx, doc_id_t first) {
    constexpr uint32_t kMostProbes = 4;
    _docs[0] = first;
    _count = 1;
    _asked = 1;
    _at = 0;
    _next = first + 1;
    for (auto probes = kMostProbes * _size; probes != 0; --probes) {
      const auto found = approx.Probe(_next);
      if (found != _next) {
        _next = found;
        if (doc_limits::eof(found)) {
          return;
        }
        continue;
      }
      if (_count == _size) {
        return;
      }
      _docs[_count++] = found;
      ++_next;
    }
  }

  std::array<doc_id_t, kMostVerified> _docs;
  std::bitset<kMostVerified> _matched;
  doc_id_t _next = doc_limits::kInvalid;
  uint32_t _count = 0;
  uint32_t _at = 0;
  uint32_t _asked = 0;
  uint32_t _size = 1;
};

}  // namespace irs::detail
