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

void AddWrittenPath(std::vector<PathEntry>& written,
                    std::span<const bstring> keys, field_id id) {
  if (!field_limits::IsPath(id)) {
    return;
  }
  const auto number = PathNumberOf(id);
  SDB_ASSERT(number < keys.size());
  SDB_ASSERT(written.empty() || written.back().number <= number);
  if (written.empty() || written.back().number != number) {
    written.emplace_back(keys[number], number);
  }
}

uint32_t PathsReader::Postings::NextDocs(doc_id_t* docs, uint32_t*) noexcept {
  if (doc_limits::eof(_doc)) {
    return 0;
  }
  docs[0] = std::exchange(_doc, doc_limits::kEOF);
  return 1;
}

bool PathsReader::Terms::next() noexcept {
  if (_next == _paths.size()) {
    return false;
  }
  ++_next;
  return true;
}

TermPostings& PathsReader::Terms::postings() noexcept {
  _postings.Reset(static_cast<doc_id_t>(_paths[_next - 1].number));
  return _postings;
}

size_t PathsReader::Terms::NextTermsWithPostings(
  std::span<bytes_view> terms, std::span<PostingRows> postings,
  IndexFeatures) noexcept {
  const size_t n =
    std::min({terms.size(), postings.size(), kBatch, _paths.size() - _next});
  for (size_t i = 0; i != n; ++i) {
    const auto& path = _paths[_next + i];
    _docs[i] = static_cast<doc_id_t>(path.number);
    terms[i] = path.key;
    postings[i] = {.span = {.docs = _docs + i, .count = 1}};
  }
  _next += n;
  return n;
}

}  // namespace irs
