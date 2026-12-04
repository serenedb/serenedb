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

#include "search/hot_keys.h"

namespace sdb::search {

void HotKeys::Add(irs::field_id field, std::string_view key,
                  irs::doc_id_t doc) {
  absl::MutexLock lock{&_mutex};
  auto stored = MakeFieldKey(field, key);
  stored.key = _arena.String(key);
  const auto [it, inserted] = _newest.try_emplace(stored, doc);
  if (inserted) {
    return;
  }
  _arena.Forget(stored.key);
  _previous.emplace(FieldDoc{.field = field, .doc = doc}, it->second);
  it->second = doc;
}

void HotKeys::Clear() noexcept {
  absl::MutexLock lock{&_mutex};
  _newest = Newest{irs::TrackedAllocator<>{_budget}};
  _previous = Previous{irs::TrackedAllocator<>{_budget}};
  _arena.Rewind();
}

void HotKeys::ForEach(irs::field_id field, std::string_view key,
                      absl::FunctionRef<bool(irs::doc_id_t)> visit) const {
  absl::ReaderMutexLock lock{&_mutex};
  const auto it = _newest.find(MakeFieldKey(field, key));
  if (it == _newest.end()) {
    return;
  }
  for (auto doc = it->second; visit(doc);) {
    const auto previous = _previous.find(FieldDoc{.field = field, .doc = doc});
    if (previous == _previous.end()) {
      return;
    }
    doc = previous->second;
  }
}

}  // namespace sdb::search
