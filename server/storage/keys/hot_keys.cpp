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

#include "server/storage/keys/hot_keys.hpp"

#include <utility>

#include "iresearch/utils/containers/find_or_make.hpp"

namespace sdb::search {

void HotKeys::Add(irs::field_id field, const HashedKey& key,
                  irs::doc_id_t doc) {
  absl::MutexLock lock{&_mutex};
  auto& [newest, previous] = _fields[field];
  bool is_new = false;
  const auto it = irs::containers::FindOrMake(
    newest, key, [&] ABSL_NO_THREAD_SAFETY_ANALYSIS {
      is_new = true;
      return std::pair{HashedKey{_keys.AddBlob(key.key.AsView()), key.hash},
                       doc};
    });
  if (!is_new) {
    previous.emplace(doc, it->second);
    it->second = doc;
  }
}

void HotKeys::Clear() noexcept {
  absl::MutexLock lock{&_mutex};
  _fields.clear();
  _keys.Destroy();
}

void HotKeys::ForEach(irs::field_id field, const HashedKey& key,
                      absl::FunctionRef<bool(irs::doc_id_t)> visit) const {
  absl::ReaderMutexLock lock{&_mutex};
  const auto found = _fields.find(field);
  if (found == _fields.end()) {
    return;
  }
  const auto& entry = found->second;
  const auto it = entry.newest.find(key);
  if (it == entry.newest.end()) {
    return;
  }
  for (auto doc = it->second; visit(doc);) {
    const auto previous = entry.previous.find(doc);
    if (previous == entry.previous.end()) {
      return;
    }
    doc = previous->second;
  }
}

}  // namespace sdb::search
