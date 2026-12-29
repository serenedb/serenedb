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

#include "server/storage/backup/pins.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>

#include <utility>

#include "iresearch/index/files.hpp"
#include "iresearch/io/files/path.hpp"
#include "server/catalog/log/log.hpp"

namespace sdb::catalog {
namespace {

constexpr uint8_t kAllKinds = (1U << irs::kFileKinds) - 1;

}  // namespace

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
        parked != _parked.end() && Free(parked->second, freed)) {
      _parked.erase(parked);
    }
  }
  _pins.erase(it);
  return freed;
}

void Pins::AddSnapshot(const irs::FileKinds& files) {
  absl::MutexLock lock{&_mutex};
  _unstored = true;
  for (const auto& [id, kinds] : files) {
    _snapshot[id] |= kinds;
  }
}

std::vector<ParkedFiles> Pins::ReplaceSnapshot(irs::FileKinds files) {
  std::vector<ParkedFiles> freed;
  absl::MutexLock lock{&_mutex};
  _unstored = false;
  _snapshot.swap(files);
  absl::erase_if(_parked, [&](auto& parked) {
    _mutex.AssertHeld();
    return Free(parked.second, freed);
  });
  return freed;
}

bool Pins::ParkedForUnstored() const {
  absl::ReaderMutexLock lock{&_mutex};
  return _unstored && !_parked.empty();
}

uint8_t Pins::ParkHeld(std::string_view root, uint64_t id, uint8_t kinds) {
  absl::MutexLock lock{&_mutex};
  return Park(root, id, kinds);
}

void Pins::ParkHeld(std::string_view root,
                    std::vector<irs::ReleasedSegment>& segments) {
  {
    absl::MutexLock lock{&_mutex};
    for (auto& [id, kinds] : segments) {
      kinds = static_cast<uint8_t>(kinds & ~Park(root, id, kinds));
    }
  }
  std::erase_if(segments, [](const irs::ReleasedSegment& segment) {
    return segment.kinds == 0;
  });
}

uint8_t Pins::Park(std::string_view root, uint64_t id, uint8_t kinds) {
  const auto held = static_cast<uint8_t>(kinds & HeldKinds(id));
  if (held != 0) {
    auto& parked = _parked[id];
    parked.root = root;
    parked.id = id;
    parked.kinds |= held;
  }
  return held;
}

bool Pins::Holds(uint64_t segment) const {
  absl::ReaderMutexLock lock{&_mutex};
  return HeldKinds(segment) != 0;
}

uint8_t Pins::HeldKinds(uint64_t id) const {
  if (_held.contains(id)) {
    return kAllKinds;
  }
  const auto it = _snapshot.find(id);
  return it == _snapshot.end() ? uint8_t{0} : it->second;
}

bool Pins::Free(ParkedFiles& parked, std::vector<ParkedFiles>& freed) const {
  const auto held = static_cast<uint8_t>(parked.kinds & HeldKinds(parked.id));
  if (held != parked.kinds) {
    freed.emplace_back(parked.root, parked.id,
                       static_cast<uint8_t>(parked.kinds & ~held));
    parked.kinds = held;
  }
  return held == 0;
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

void RemoveParked(std::span<const ParkedFiles> parked, Removals* later) {
  irs::containers::FlatHashMap<std::string, std::vector<irs::ReleasedSegment>>
    stores;
  for (const auto& [root, id, kinds] : parked) {
    stores[root].emplace_back(id, kinds);
  }
  for (auto& [root, segments] : stores) {
    RemoveFiles(root, std::move(segments), later);
  }
}

}  // namespace sdb::catalog
