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

#include <algorithm>
#include <limits>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/free_memory.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs {
namespace {

template<typename T>
void Fit(ScratchVector<T>& values, uint64_t size) {
  values.clear();
  if (values.capacity() < size) {
    containers::FreeMemory(values);
    values.reserve(size);
  }
}

[[noreturn]] void ThrowOtherNumberOfDocs() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED),
                  ERR_MSG("merge: the posting list of a term holds another "
                          "number of documents than its dictionary says"));
}

}  // namespace

uint32_t CompoundPostings::NextDocs(doc_id_t* docs, uint32_t* freqs) {
  for (; _current_itr < _iterators.size(); ++_current_itr) {
    auto& [it, remap] = _iterators[_current_itr];
    uint32_t n = 0;
    if (remap->id_map.empty()) {
      n = it->NextDocs(docs, freqs);
      const auto shift = remap->base_id;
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

void SortedPostings::Fill(size_t input) {
  auto& block = _blocks[input];
  auto& [it, remap] = _iterators[input];
  block.at = 0;
  block.size = 0;
  while (block.size == 0 && block.left != 0) {
    const auto n = it->NextDocs(block.docs, block.freqs);
    if (n == 0 || n > block.left) {
      ThrowOtherNumberOfDocs();
    }
    block.left -= n;
    for (uint32_t i = 0; i != n; ++i) {
      const auto doc = remap->Remap(block.docs[i]);
      const auto freq = _has_freq ? block.freqs[i] : 0;
      if (doc_limits::eof(doc)) {
        block.skip += freq;
        continue;
      }
      block.docs[block.size] = doc;
      block.freqs[block.size] = freq;
      block.skips[block.size] = std::exchange(block.skip, 0);
      ++block.size;
    }
  }
  _heads[input] = block.size != 0 ? block.docs[0] : doc_limits::kEOF;
  _lasts[input] =
    block.left != 0 ? block.docs[block.size - 1] : doc_limits::kEOF;
}

void SortedPostings::Gather() {
  if (_drained != kNone) {
    Fill(std::exchange(_drained, kNone));
  }
  const size_t inputs = _iterators.size();
  auto limit = doc_limits::kEOF;
  for (const auto last : _lasts) {
    limit = std::min(limit, last);
  }
  uint64_t* const items = _items.Start(inputs * size_t{doc_limits::kBlockSize});
  size_t size = 0;
  for (size_t input = 0; input != inputs; ++input) {
    if (_heads[input] > limit || doc_limits::eof(_heads[input])) {
      continue;
    }
    auto& block = _blocks[input];
    const auto* const docs = block.docs;
    const auto end = static_cast<uint32_t>(
      std::upper_bound(docs + block.at, docs + block.size, limit) - docs);
    const uint64_t slots = input * doc_limits::kBlockSize;
    for (auto at = block.at; at != end; ++at) {
      items[size++] =
        uint64_t{static_cast<uint32_t>(docs[at])} << 32 | (slots + at);
    }
    block.at = end;
    _heads[input] = end != block.size ? docs[end] : doc_limits::kEOF;
    if (end == block.size && block.left != 0) {
      _drained = input;
    }
  }
  _ready = _items.Sort(size, ordering::OneWord{[](uint64_t item) {
                         return static_cast<uint32_t>(item >> 32);
                       }});
  _given = 0;
}

uint32_t SortedPostings::NextDocs(doc_id_t* docs, uint32_t* freqs) {
  if (_given == _ready.size()) {
    Gather();
  }
  const auto n = static_cast<uint32_t>(
    std::min<size_t>(_ready.size() - _given, doc_limits::kBlockSize));
  const auto* const items = _ready.data() + _given;
  for (uint32_t i = 0; i != n; ++i) {
    docs[i] = static_cast<doc_id_t>(items[i] >> 32);
  }
  if (_has_freq) {
    for (uint32_t i = 0; i != n; ++i) {
      const auto place = Place::Of(items[i]);
      freqs[i] = _blocks[place.input].freqs[place.at];
    }
  }
  _walked = _given;
  _given += n;
  _positions = 0;
  if (n != 0 && !_progress(n)) {
    Clear();
    return 0;
  }
  return n;
}

void SortedPostings::NextPositions(uint32_t* pos, uint32_t* offs_start,
                                   uint32_t* offs_len, uint32_t n) {
  const auto* const blocks = _blocks.data();
  while (n != 0) {
    if (_positions == 0) {
      SDB_ASSERT(_walked < _given);
      const auto place = Place::Of(_ready[_walked++]);
      const auto& block = blocks[place.input];
      _current = place.input;
      if (block.skips[place.at] != 0) {
        _iterators[_current].it->SkipPositions(block.skips[place.at]);
      }
      _positions = block.freqs[place.at];
      for (; _walked != _given; ++_walked) {
        const auto next = Place::Of(_ready[_walked]);
        if (next.input != _current || block.skips[next.at] != 0) {
          break;
        }
        _positions += block.freqs[next.at];
      }
    }
    const auto take = static_cast<uint32_t>(std::min<uint64_t>(n, _positions));
    _iterators[_current].it->NextPositions(pos, offs_start, offs_len, take);
    pos += take;
    if (offs_start) {
      offs_start += take;
      offs_len += take;
    }
    n -= take;
    _positions -= take;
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

uint64_t ReorderedPostings::EntryBytes(uint64_t docs, uint64_t positions,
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
  Entry* const entries = _sorting.Start(term_docs);
  size_t size = 0;
  Fit(_pos, _has_pos ? term_freq : 0);
  Fit(_offs_start, _has_offs ? term_freq : 0);
  Fit(_offs_len, _has_offs ? term_freq : 0);
  _next = 0;
  _walk = 0;
  _walk_at = 0;
  doc_id_t docs[doc_limits::kBlockSize];
  uint32_t freqs[doc_limits::kBlockSize];
  for (auto& [it, remap] : _iterators) {
    uint64_t skip = 0;
    uint64_t take = 0;
    while (const auto n = it->NextDocs(docs, freqs)) {
      for (uint32_t i = 0; i != n; ++i) {
        const auto freq = _has_freq ? freqs[i] : 0;
        const auto doc = remap->Remap(docs[i]);
        if (doc_limits::eof(doc)) {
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
        if (size == term_docs) {
          ThrowOtherNumberOfDocs();
        }
        entries[size++] = {
          .doc = doc, .freq = freq, .first = _pos.size() + take};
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
  _entries = _sorting.Sort(size, ordering::OneWord{[](const Entry& entry) {
                             return static_cast<uint32_t>(entry.doc);
                           }});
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
