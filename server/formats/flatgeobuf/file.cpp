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

#include "server/formats/flatgeobuf/file.hpp"

#include <absl/base/internal/endian.h>

#include <algorithm>
#include <cstring>

#include "iresearch/io/files/open_flags.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/progress_data.hpp"

namespace irs::flatgeobuf {
namespace {

constexpr uint64_t kPrefix = sizeof(uint32_t);
constexpr uint64_t kBlockBytes = 8 << 20;
constexpr size_t kLeafOffset = 4 * sizeof(double);

uint32_t LoadSize(const std::byte* bytes) noexcept {
  return absl::little_endian::Load32(bytes);
}

void AddFeature(uint64_t row, uint64_t begin, uint64_t end,
                FeatureBlock& block) {
  block.features.push_back(
    {.row = row, .offset = begin + kPrefix, .size = end - begin - kPrefix});
}

}  // namespace

template<typename... Parts>
void File::Fail(const Parts&... parts) const {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_IO_ERROR),
    ERR_MSG("corrupt FlatGeobuf file \"", _path, "\": ", parts...));
}

File::File(duckdb::FileSystem& fs, const duckdb::OpenFileInfo& file)
  : _path{file.path},
    _file{fs.OpenFile(file, duckdb::FileFlags::FILE_FLAGS_READ)},
    _size{_file->GetFileSize()} {
  constexpr uint64_t kPatch = 7;
  std::array<std::byte, kMagic.size() + kPrefix> start;
  if (_size < start.size()) {
    Fail("it is only ", _size, " bytes long");
  }
  Read(0, start.size(), start.data());
  if (std::memcmp(start.data(), kMagic.data(), kPatch) != 0) {
    Fail("it doesn't start like one of version 3");
  }
  const auto header_size = LoadSize(start.data() + kMagic.size());
  if (header_size > _size - start.size()) {
    Fail("its header ends after the file");
  }
  ScratchVector<std::byte> bytes;
  bytes.resize(header_size);
  Read(start.size(), header_size, bytes.data());
  _header = ReadHeader(bytes);
  _tree_start = start.size() + header_size;
  if (_header.node_size != 0) {
    if (_header.count > _size / TreeLayout::kNodeBytes) {
      Fail("its index ends after the file");
    }
    _tree = TreeLayout{_header.count, _header.node_size};
  }
  if (_tree.Bytes() > _size - _tree_start) {
    Fail("its index ends after the file");
  }
  _start = _tree_start + _tree.Bytes();
  _next = _start;
}

void File::Read(uint64_t offset, uint64_t size, std::byte* out) const {
  _file->Read(out, size, offset);
}

void File::ReadNodes(uint64_t first, uint64_t count,
                     ScratchVector<std::byte>& out) const {
  out.resize(count * TreeLayout::kNodeBytes);
  Read(_tree_start + first * TreeLayout::kNodeBytes, out.size(), out.data());
}

uint64_t File::CountRows() {
  if (HasTree()) {
    return _header.count;
  }
  absl::MutexLock guard{_lock};
  if (_offsets.empty()) {
    FindOffsets();
  }
  return _offsets.size();
}

void File::FindPlaces(uint64_t first, uint64_t count,
                      std::vector<uint64_t>& places) {
  const auto data_size = _size - _start;
  const auto known = std::min(count + 1, CountRows() - first);
  places.resize(count + 1);
  places.back() = data_size;
  if (HasTree()) {
    ScratchVector<std::byte> nodes;
    ReadNodes(_tree.LevelsFromLeaves()[0].first + first, known, nodes);
    for (uint64_t at = 0; at != known; ++at) {
      places[at] = absl::little_endian::Load64(
        nodes.data() + at * TreeLayout::kNodeBytes + kLeafOffset);
    }
  } else {
    absl::MutexLock guard{_lock};
    std::copy_n(_offsets.begin() + static_cast<ptrdiff_t>(first), known,
                places.begin());
  }
  for (uint64_t at = 0; at != count; ++at) {
    if (places[at + 1] < places[at] + kPrefix || places[at + 1] > data_size) {
      Fail("its index has the wrong place of feature ", first + at);
    }
  }
}

void File::ReadPlaces(uint64_t begin, uint64_t end, size_t known,
                      FeatureBlock& block) const {
  const auto had = block.bytes.size();
  block.bytes.resize(had + (end - begin));
  Read(_start + begin, end - begin, block.bytes.data() + had);
  for (auto& feature : std::span{block.features}.subspan(known)) {
    const auto room = feature.size;
    feature.offset += had - begin;
    feature.size = LoadSize(block.bytes.data() + feature.offset - kPrefix);
    if (feature.size > room) {
      Fail("feature ", feature.row, " ends after its place");
    }
  }
}

uint64_t File::ReadRows(uint64_t first, uint64_t count, FeatureBlock& block) {
  std::vector<uint64_t> places;
  FindPlaces(first, count, places);
  block.Clear();
  uint64_t taken = 0;
  do {
    AddFeature(first + taken, places[taken], places[taken + 1], block);
    ++taken;
  } while (taken != count && places[taken + 1] - places[0] <= kBlockBytes);
  ReadPlaces(places[0], places[taken], 0, block);
  return taken;
}

size_t File::ReadRows(std::span<const int64_t> ascending, FeatureBlock& block,
                      std::vector<uint32_t>& existing) {
  constexpr uint64_t kNearRows = 1 << 8;
  constexpr uint64_t kNearBytes = 1 << 16;
  const auto total = CountRows();
  const auto exists = [&](size_t at) {
    return at != ascending.size() && ascending[at] >= 0 &&
           static_cast<uint64_t>(ascending[at]) < total;
  };
  const auto row = [&](size_t at) {
    return static_cast<uint64_t>(ascending[at]);
  };
  std::vector<uint64_t> places;
  block.Clear();
  size_t at = 0;
  while (at != ascending.size() && block.bytes.size() < kBlockBytes) {
    if (!exists(at)) {
      ++at;
      continue;
    }
    const auto first = row(at);
    auto last = at;
    while (exists(last + 1) && row(last + 1) - row(last) <= kNearRows) {
      ++last;
    }
    FindPlaces(first, row(last) - first + 1, places);
    while (at <= last && block.bytes.size() < kBlockBytes) {
      const auto known = block.features.size();
      const auto begin = places[row(at) - first];
      auto end = begin;
      for (; at <= last && places[row(at) - first] <= end + kNearBytes; ++at) {
        const auto place = row(at) - first;
        AddFeature(row(at), places[place], places[place + 1], block);
        existing.push_back(static_cast<uint32_t>(at));
        end = places[place + 1];
      }
      ReadPlaces(begin, end, known, block);
    }
  }
  return at;
}

bool File::ReadNext(FeatureBlock& block) {
  absl::MutexLock guard{_lock};
  block.Clear();
  if (_next == _size) {
    return false;
  }
  const auto rest = _size - _next;
  block.bytes.resize(std::min(rest, kBlockBytes));
  Read(_next, block.bytes.size(), block.bytes.data());
  if (block.bytes.size() >= kPrefix) {
    const auto first = kPrefix + LoadSize(block.bytes.data());
    if (first > block.bytes.size()) {
      if (first > rest) {
        Fail("feature ", _next_row, " ends after the file");
      }
      const auto had = block.bytes.size();
      block.bytes.resize(first);
      Read(_next + had, first - had, block.bytes.data() + had);
    }
  }
  uint64_t at = 0;
  while (block.bytes.size() - at >= kPrefix) {
    const auto size = LoadSize(block.bytes.data() + at);
    if (size > block.bytes.size() - at - kPrefix) {
      break;
    }
    block.features.push_back(
      {.row = _next_row++, .offset = at + kPrefix, .size = size});
    at += kPrefix + size;
  }
  if (at == 0) {
    Fail("feature ", _next_row, " is cut off");
  }
  _next += at;
  return true;
}

double File::Progress() const {
  absl::MutexLock guard{_lock};
  return duckdb::Percent(_next - _start, _size - _start);
}

void File::FindOffsets() {
  constexpr uint64_t kWindow = 1 << 20;
  ScratchVector<std::byte> window;
  uint64_t window_start = 0;
  auto at = _start;
  while (at != _size) {
    if (_size - at < kPrefix) {
      Fail("its last feature is cut off");
    }
    if (window.empty() || at < window_start ||
        at + kPrefix > window_start + window.size()) {
      window_start = at;
      window.resize(std::min(_size - at, kWindow));
      Read(at, window.size(), window.data());
    }
    const auto size = LoadSize(window.data() + (at - window_start));
    if (size > _size - at - kPrefix) {
      Fail("feature ", _offsets.size(), " ends after the file");
    }
    _offsets.push_back(at - _start);
    at += kPrefix + size;
  }
}

}  // namespace irs::flatgeobuf
