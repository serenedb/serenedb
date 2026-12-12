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

#include "iresearch/index/merge/merged_postings.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <limits>
#include <utility>
#include <vector>

namespace irs {
namespace {

template<typename T>
void Fit(std::vector<T>& values, uint64_t size) {
  values.clear();
  if (values.capacity() < size) {
    values = std::vector<T>{};
    values.reserve(size);
  }
}

}  // namespace

uint32_t CompoundPostings::NextDocs(doc_id_t* docs, uint32_t* freqs) {
  for (; _current_itr < _iterators.size(); ++_current_itr) {
    auto& [it, remap, source] = _iterators[_current_itr];
    uint32_t n = 0;
    if (remap->id_map.empty()) {
      n = it->NextDocs(docs, freqs);
      const auto shift = remap->base_id - doc_limits::min();
      for (uint32_t i = 0; i != n; ++i) {
        docs[i] += shift;
      }
    } else {
      n = NextLive(*it, *remap, docs, freqs);
    }
    if (n != 0) {
      if (!_progress(n)) {
        _iterators.clear();
        return 0;
      }
      return n;
    }
  }
  return 0;
}

uint32_t CompoundPostings::NextLive(TermPostings& it, const DocRemap& remap,
                                    doc_id_t* docs, uint32_t* freqs) {
  while (true) {
    if (_at == _size) {
      _size = it.NextDocs(_docs, _freqs);
      _at = 0;
      if (_size == 0) {
        return 0;
      }
    }
    uint64_t skip = 0;
    for (; _at != _size && remap.IsMasked(_docs[_at]); ++_at) {
      if (_has_pos) {
        skip += _freqs[_at];
      }
    }
    if (skip != 0) {
      it.SkipPositions(skip);
    }
    uint32_t n = 0;
    for (; _at != _size && !remap.IsMasked(_docs[_at]); ++_at, ++n) {
      docs[n] = remap.Remap(_docs[_at]);
      if (_has_freq) {
        freqs[n] = _freqs[_at];
      }
    }
    if (n != 0) {
      return n;
    }
  }
}

void SortedPostings::Settle(size_t i) {
  auto& c = _cursors[i];
  auto& [it, remap, source] = _iterators[i];
  while (true) {
    if (c.at == c.size) {
      c.size = it->NextDocs(c.docs, c.freqs);
      c.at = 0;
      if (c.size == 0) {
        c.head = doc_limits::eof();
        return;
      }
    }
    const auto doc = c.docs[c.at];
    if (!remap->IsMasked(doc)) {
      c.head = remap->Remap(doc);
      return;
    }
    if (_has_pos) {
      c.skip += c.freqs[c.at];
    }
    ++c.at;
  }
}

void SortedPostings::SiftDown(size_t pos) noexcept {
  const auto size = _heap.size();
  const auto moved = _heap[pos];
  const auto head = _cursors[moved].head;
  while (true) {
    auto child = 2 * pos + 1;
    if (child >= size) {
      break;
    }
    if (child + 1 < size &&
        _cursors[_heap[child + 1]].head < _cursors[_heap[child]].head) {
      ++child;
    }
    if (head < _cursors[_heap[child]].head) {
      break;
    }
    _heap[pos] = _heap[child];
    pos = child;
  }
  _heap[pos] = moved;
}

uint32_t SortedPostings::NextDocs(doc_id_t* docs, uint32_t* freqs) {
  uint32_t n = 0;
  while (n != doc_limits::kBlockSize && !_heap.empty()) {
    const auto best = _heap.front();
    doc_id_t rival_head = doc_limits::eof();
    for (size_t child = 1; child != std::min<size_t>(3, _heap.size());
         ++child) {
      rival_head = std::min(rival_head, _cursors[_heap[child]].head);
    }
    auto& c = _cursors[best];
    while (n != doc_limits::kBlockSize && c.head < rival_head) {
      docs[n] = c.head;
      if (_has_freq) {
        freqs[n] = c.freqs[c.at];
      }
      _input[n] = best;
      _freq[n] = _has_pos ? c.freqs[c.at] : 0;
      _skip[n] = c.skip;
      c.skip = 0;
      ++n;
      ++c.at;
      Settle(best);
    }
    if (doc_limits::eof(c.head)) {
      _heap.front() = _heap.back();
      _heap.pop_back();
      if (_heap.empty()) {
        break;
      }
    }
    SiftDown(0);
  }
  _recorded = n;
  _walked = 0;
  _left = 0;
  if (n != 0 && !_progress(n)) {
    Clear();
    return 0;
  }
  return n;
}

void SortedPostings::NextPositions(uint32_t* pos, uint32_t* offs_start,
                                   uint32_t* offs_len, uint32_t n) {
  while (n != 0) {
    if (_left == 0) {
      SDB_ASSERT(_walked < _recorded);
      _current = _input[_walked];
      if (_skip[_walked] != 0) {
        _iterators[_current].it->SkipPositions(_skip[_walked]);
      }
      _left = _freq[_walked++];
      while (_walked != _recorded && _input[_walked] == _current &&
             _skip[_walked] == 0) {
        _left += _freq[_walked++];
      }
    }
    const auto take = static_cast<uint32_t>(std::min<uint64_t>(n, _left));
    _iterators[_current].it->NextPositions(pos, offs_start, offs_len, take);
    pos += take;
    if (offs_start) {
      offs_start += take;
      offs_len += take;
    }
    n -= take;
    _left -= take;
  }
}

void ReorderedPostings::ReadPositions(TermPostings& it, uint64_t n) {
  auto at = _pos.size();
  SDB_ASSERT(at + n <= _pos.capacity());
  _pos.resize(at + n);
  if (_has_offs) {
    _offs_start.resize(at + n);
    _offs_len.resize(at + n);
  }
  while (n != 0) {
    const auto take = static_cast<uint32_t>(
      std::min<uint64_t>(n, std::numeric_limits<uint32_t>::max()));
    it.NextPositions(_pos.data() + at,
                     _has_offs ? _offs_start.data() + at : nullptr,
                     _has_offs ? _offs_len.data() + at : nullptr, take);
    at += take;
    n -= take;
  }
}

uint64_t ReorderedPostings::BufferBytes(uint64_t docs, uint64_t positions,
                                        IndexFeatures features) noexcept {
  uint64_t position = 0;
  if (IsSubsetOf(IndexFeatures::Pos, features)) {
    position = sizeof(uint32_t);
    if (IsSubsetOf(IndexFeatures::Offs, features)) {
      position += 2 * sizeof(uint32_t);
    }
  }
  return docs * sizeof(Entry) + positions * position;
}

void ReorderedPostings::Load(uint64_t term_docs, uint64_t term_freq) {
  Fit(_entries, term_docs);
  Fit(_pos, _has_pos ? term_freq : 0);
  Fit(_offs_start, _has_offs ? term_freq : 0);
  Fit(_offs_len, _has_offs ? term_freq : 0);
  _next = 0;
  _walk = 0;
  _walk_at = 0;
  doc_id_t docs[doc_limits::kBlockSize];
  uint32_t freqs[doc_limits::kBlockSize];
  for (auto& [it, remap, source] : _iterators) {
    uint64_t skip = 0;
    uint64_t take = 0;
    while (const auto n = it->NextDocs(docs, freqs)) {
      for (uint32_t i = 0; i != n; ++i) {
        const auto freq = _has_freq ? freqs[i] : 0;
        if (remap->IsMasked(docs[i])) {
          if (_has_pos) {
            if (take != 0) {
              ReadPositions(*it, std::exchange(take, 0));
            }
            skip += freq;
          }
          continue;
        }
        if (skip != 0) {
          it->SkipPositions(std::exchange(skip, 0));
        }
        SDB_ASSERT(_entries.size() < _entries.capacity());
        _entries.push_back({.doc = remap->Remap(docs[i]),
                            .freq = freq,
                            .first = _pos.size() + take});
        if (_has_pos) {
          take += freq;
        }
      }
      if (take != 0) {
        ReadPositions(*it, std::exchange(take, 0));
      }
      if (!_progress(n)) {
        Clear();
        return;
      }
    }
  }
  absl::c_sort(_entries, [](const Entry& lhs, const Entry& rhs) {
    return lhs.doc < rhs.doc;
  });
}

uint32_t ReorderedPostings::NextDocs(doc_id_t* docs, uint32_t* freqs) {
  const auto n = static_cast<uint32_t>(
    std::min<size_t>(_entries.size() - _next, doc_limits::kBlockSize));
  for (uint32_t i = 0; i != n; ++i) {
    const auto& entry = _entries[_next + i];
    docs[i] = entry.doc;
    if (_has_freq) {
      freqs[i] = entry.freq;
    }
  }
  _next += n;
  return n;
}

void ReorderedPostings::NextPositions(uint32_t* pos, uint32_t* offs_start,
                                      uint32_t* offs_len, uint32_t n) {
  while (n != 0) {
    SDB_ASSERT(_walk < _next);
    const auto& entry = _entries[_walk];
    const auto take = std::min(n, entry.freq - _walk_at);
    const auto first = entry.first + _walk_at;
    std::copy_n(_pos.data() + first, take, pos);
    pos += take;
    if (offs_start) {
      SDB_ASSERT(_has_offs);
      std::copy_n(_offs_start.data() + first, take, offs_start);
      std::copy_n(_offs_len.data() + first, take, offs_len);
      offs_start += take;
      offs_len += take;
    }
    n -= take;
    _walk_at += take;
    if (_walk_at == entry.freq) {
      ++_walk;
      _walk_at = 0;
    }
  }
}

}  // namespace irs
