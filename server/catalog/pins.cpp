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

#include "catalog/pins.h"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>

#include <iresearch/common/path.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iterator>
#include <utility>

#include "catalog/database_directory.h"
#include "catalog/log.h"

namespace sdb::catalog {

Pins& Pins::Get() {
  static Pins gPins;
  return gPins;
}

void Pins::Load(duckdb::FileSystem& fs, const std::string& backups) {
  if (!duckdb::Path::IsRemote(backups) && !fs.DirectoryExists(backups)) {
    return;
  }
  std::vector<std::string> names;
  fs.ListFiles(backups,
               [&](duckdb::OpenFileInfo& info) {
                 if (!duckdb::FileSystem::IsDirectory(info) &&
                     !info.path.empty() && !info.path.ends_with('/')) {
                   names.push_back(std::move(info.path));
                 }
               },
               nullptr, {.strict = true});
  bool removed = false;
  for (auto& name : names) {
    const auto path = fs.JoinPath(backups, name);
    if (absl::EndsWith(name, irs::kReplacingSuffix) ||
        name.starts_with(kSessionPinPrefix)) {
      removed = fs.TryRemoveFile(path) || removed;
      continue;
    }
    Add(std::move(name), Log::ReadSegments(fs, path));
  }
  if (removed) {
    fs.SyncDirectory(backups);
  }
}

bool Pins::Reserve(std::string name) {
  absl::MutexLock lock{&_mutex};
  return _pins.try_emplace(std::move(name)).second;
}

void Pins::Add(std::string name, std::span<const uint64_t> segments) {
  absl::MutexLock lock{&_mutex};
  auto& pinned = _pins[std::move(name)];
  for (const auto segment : pinned) {
    if (--_held[segment] == 0) {
      _held.erase(segment);
    }
  }
  pinned.assign(segments.begin(), segments.end());
  for (const auto segment : pinned) {
    ++_held[segment];
  }
}

std::vector<ParkedFiles> Pins::Remove(std::string_view name) {
  std::vector<ParkedFiles> freed;
  absl::MutexLock lock{&_mutex};
  const auto it = _pins.find(name);
  if (it == _pins.end()) {
    return freed;
  }
  for (const auto segment : it->second) {
    if (--_held[segment] != 0) {
      continue;
    }
    _held.erase(segment);
    if (const auto parked = _parked.find(segment);
        parked != _parked.end() && !HoldsLocked(segment)) {
      freed.push_back(std::move(parked->second));
      _parked.erase(parked);
    }
  }
  _pins.erase(it);
  return freed;
}

void Pins::AddSnapshot(std::span<const uint64_t> segments) {
  absl::MutexLock lock{&_mutex};
  _snapshot.insert(segments.begin(), segments.end());
}

std::vector<ParkedFiles> Pins::ReplaceSnapshot(
  std::span<const uint64_t> segments) {
  irs::containers::FlatHashSet<uint64_t> snapshot{segments.begin(),
                                                  segments.end()};
  std::vector<ParkedFiles> freed;
  absl::MutexLock lock{&_mutex};
  _snapshot.swap(snapshot);
  for (auto it = _parked.begin(); it != _parked.end();) {
    if (HoldsLocked(it->first)) {
      ++it;
      continue;
    }
    freed.push_back(std::move(it->second));
    _parked.erase(it++);
  }
  return freed;
}

bool Pins::ParkIfHeld(const std::string& root, uint64_t segment,
                      std::span<const std::string> files) {
  absl::MutexLock lock{&_mutex};
  if (!HoldsLocked(segment)) {
    return false;
  }
  auto& parked = _parked[segment];
  parked.root = root;
  parked.files.insert(parked.files.end(), files.begin(), files.end());
  return true;
}

bool Pins::Holds(uint64_t segment) const {
  absl::ReaderMutexLock lock{&_mutex};
  return HoldsLocked(segment);
}

bool Pins::HoldsLocked(uint64_t segment) const {
  return _held.contains(segment) || _snapshot.contains(segment);
}

bool Pins::Contains(std::string_view name) const {
  absl::ReaderMutexLock lock{&_mutex};
  return _pins.contains(name);
}

bool Pins::Empty() const {
  absl::ReaderMutexLock lock{&_mutex};
  return _pins.empty();
}

std::vector<std::string> Pins::Names() const {
  std::vector<std::string> names;
  {
    absl::ReaderMutexLock lock{&_mutex};
    names.reserve(_pins.size());
    for (const auto& [name, segments] : _pins) {
      names.push_back(name);
    }
  }
  absl::c_sort(names);
  return names;
}

void RemoveParked(std::vector<ParkedFiles> parked) {
  irs::containers::FlatHashMap<std::string, std::vector<std::string>> stores;
  for (auto& [root, files] : parked) {
    auto& all = stores[std::move(root)];
    irs::containers::ReserveMore(all, files.size());
    absl::c_move(files, std::back_inserter(all));
  }
  for (auto& [root, files] : stores) {
    BeginStorageWork();
    RemoveStorage(root, [root, files = std::move(files)] {
      return irs::RemoveIndexFiles(StorageFileSystem(), root, files);
    });
  }
}

}  // namespace sdb::catalog
