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

#include <absl/base/internal/endian.h>

#include <span>
#include <vector>

#include "iresearch/formats/basic_term_reader.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

inline constexpr uint32_t kMaxPaths = uint32_t{doc_limits::kMaxDocs};

constexpr field_id PathFieldOf(uint32_t number) noexcept {
  SDB_ASSERT(number < kMaxPaths);
  return field_limits::kFirstPath + number;
}

constexpr uint32_t PathNumberOf(field_id id) noexcept {
  SDB_ASSERT(field_limits::IsPath(id));
  return static_cast<uint32_t>(id - field_limits::kFirstPath);
}

inline field_id NormColumnOf(const IndexFieldOptions& options, field_id id) {
  return field_limits::IsPath(id) ? id : options.GetNormColumnId(id);
}

template<typename Bytes>
void AppendPathKey(Bytes& key, field_id root, bytes_view path) {
  byte_type prefix[sizeof(field_id)];
  absl::big_endian::Store64(prefix, root);
  key.insert(key.end(), prefix, prefix + sizeof(prefix));
  key.insert(key.end(), path.begin(), path.end());
}

field_id PathKeyRoot(bytes_view key);
field_id ReadPathField(field_id root, const PostingMeta& record);

inline bytes_view PathKeyPath(bytes_view key) noexcept {
  SDB_ASSERT(key.size() >= sizeof(field_id));
  return key.substr(sizeof(field_id));
}

class PathKeys {
 public:
  void Reserve(size_t keys) { _entries.reserve(keys); }
  void Add(bytes_view key, uint32_t number);

  size_t Size() const noexcept { return _entries.size(); }
  bool Empty() const noexcept { return _entries.empty(); }
  bytes_view LastKey() const noexcept { return _last; }

  uint32_t NumberAt(size_t i) const noexcept { return _entries[i].number; }
  size_t KeySizeAt(size_t i) const noexcept {
    return _entries[i].shared + SuffixAt(i).size();
  }
  void ReadKey(size_t i, bstring& key) const {
    key.resize(_entries[i].shared);
    key += SuffixAt(i);
  }
  byte_type* ReadKey(size_t i, const byte_type* previous,
                     byte_type* out) const noexcept;

 private:
  struct Entry {
    uint64_t end;
    uint32_t shared;
    uint32_t number;
  };

  bytes_view SuffixAt(size_t i) const noexcept {
    const auto begin = i == 0 ? 0 : _entries[i - 1].end;
    return bytes_view{_suffixes}.substr(begin, _entries[i].end - begin);
  }

  std::vector<Entry> _entries;
  bstring _suffixes;
  bstring _last;
};

class WrittenPaths {
 public:
  explicit WrittenPaths(const PathKeys& paths) : _paths{paths} {}

  void Add(field_id id);
  const PathKeys& Keys() const noexcept { return _written; }

 private:
  const PathKeys& _paths;
  PathKeys _written;
  bstring _key;
  size_t _next = 0;
};

class PathsReader final : public BasicTermReader {
 public:
  explicit PathsReader(const PathKeys& paths) noexcept : _it{paths} {}

  field_id id() const noexcept final { return field_limits::kPaths; }
  FieldProperties properties() const noexcept final { return {}; }
  TermOnlyIterator& iterator() const noexcept final {
    _it.Rewind();
    return _it;
  }

 private:
  class Postings final : public TermPostings {
   public:
    void Reset(doc_id_t doc) noexcept { _doc = doc; }

    uint32_t NextDocs(doc_id_t* docs, uint32_t* freqs) noexcept final;

   private:
    doc_id_t _doc = doc_limits::kEOF;
  };

  class Terms final : public TermOnlyIterator {
   public:
    explicit Terms(const PathKeys& paths) noexcept : _paths{paths} {}

    void Rewind() noexcept {
      _next = 0;
      _key.clear();
    }

    bytes_view value() const noexcept final { return _key; }
    bool next() final;
    TermPostings& postings() noexcept final;
    size_t NextTermsWithPostings(std::span<bytes_view> terms,
                                 std::span<PostingRows> postings,
                                 IndexFeatures features) final;
    Attribute* GetMutable(TypeInfo::type_id) noexcept final { return nullptr; }

   private:
    static constexpr size_t kBatch = 128;

    const PathKeys& _paths;
    size_t _next = 0;
    bstring _key;
    bstring _keys;
    Postings _postings;
    doc_id_t _docs[kBatch];
  };

  mutable Terms _it;
};

}  // namespace irs
