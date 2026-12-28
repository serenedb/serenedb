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

#include "iresearch/index/path_fields.hpp"

#include <algorithm>
#include <cstring>
#include <utility>

#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {

field_id PathKeyRoot(bytes_view key) {
  if (key.size() < sizeof(field_id)) [[unlikely]] {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INDEX_CORRUPTED),
      ERR_MSG("a path key of ", key.size(), " bytes names no field"));
  }
  return absl::big_endian::Load64(key.data());
}

field_id ReadPathField(field_id root, const PostingMeta& record) {
  if (record.docs_count != 1) [[unlikely]] {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED),
                    ERR_MSG("a path of field ", root, " names ",
                            record.docs_count, " fields"));
  }
  return PathFieldOf(static_cast<uint32_t>(record.first));
}

void PathKeys::Add(bytes_view key, uint32_t number) {
  SDB_ASSERT(Empty() || bytes_view{_last} < key);
  const auto shared = CommonPrefixLength(bytes_view{_last}, key);
  const auto suffix = key.substr(shared);
  _suffixes += suffix;
  _entries.emplace_back(_suffixes.size(), static_cast<uint32_t>(shared),
                        number);
  _last.resize(shared);
  _last += suffix;
}

byte_type* PathKeys::ReadKey(size_t i, const byte_type* previous,
                             byte_type* out) const noexcept {
  const auto shared = _entries[i].shared;
  if (shared != 0) {
    std::memcpy(out, previous, shared);
  }
  const auto suffix = SuffixAt(i);
  std::memcpy(out + shared, suffix.data(), suffix.size());
  return out + shared + suffix.size();
}

void WrittenPaths::Add(field_id id) {
  if (!field_limits::IsPath(id)) {
    return;
  }
  const auto number = PathNumberOf(id);
  if (!_written.Empty() && _written.NumberAt(_written.Size() - 1) == number) {
    return;
  }
  do {
    SDB_ASSERT(_next != _paths.Size());
    _paths.ReadKey(_next, _key);
  } while (_paths.NumberAt(_next++) != number);
  _written.Add(_key, number);
}

uint32_t PathsReader::Postings::NextDocs(doc_id_t* docs, uint32_t*) noexcept {
  if (doc_limits::eof(_doc)) {
    return 0;
  }
  docs[0] = std::exchange(_doc, doc_limits::kEOF);
  return 1;
}

bool PathsReader::Terms::next() {
  if (_next == _paths.Size()) {
    return false;
  }
  _paths.ReadKey(_next++, _key);
  return true;
}

TermPostings& PathsReader::Terms::postings() noexcept {
  _postings.Reset(static_cast<doc_id_t>(_paths.NumberAt(_next - 1)));
  return _postings;
}

size_t PathsReader::Terms::NextTermsWithPostings(
  std::span<bytes_view> terms, std::span<PostingRows> postings, IndexFeatures) {
  const size_t n =
    std::min({terms.size(), postings.size(), kBatch, _paths.Size() - _next});
  size_t bytes = 0;
  for (size_t i = 0; i != n; ++i) {
    bytes += _paths.KeySizeAt(_next + i);
  }
  _keys.resize_and_overwrite(bytes, [&](byte_type* data, size_t size) {
    const auto* previous = bytes_view{_key}.data();
    for (size_t i = 0; i != n; ++i) {
      auto* const end = _paths.ReadKey(_next + i, previous, data);
      terms[i] = {data, static_cast<size_t>(end - data)};
      previous = data;
      data = end;
    }
    return size;
  });
  for (size_t i = 0; i != n; ++i) {
    _docs[i] = static_cast<doc_id_t>(_paths.NumberAt(_next + i));
    postings[i] = {.span = {.docs = _docs + i, .count = 1}};
  }
  if (n != 0) {
    _key = terms[n - 1];
  }
  _next += n;
  return n;
}

}  // namespace irs
