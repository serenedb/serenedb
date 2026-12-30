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

namespace irs::flatgeobuf {
namespace {

constexpr uint64_t kPrefix = sizeof(uint32_t);
constexpr uint64_t kBlockBytes = 8 << 20;
constexpr size_t kLeafOffset = 4 * sizeof(double);

uint32_t LoadSize(const std::byte* bytes) noexcept {
  return absl::little_endian::Load32(bytes);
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

uint32_t File::SizeAt(uint64_t offset) const {
  std::array<std::byte, kPrefix> bytes;
  if (_size - offset < bytes.size()) {
    Fail("its last feature is cut off");
  }
  Read(offset, bytes.size(), bytes.data());
  const auto size = LoadSize(bytes.data());
  if (size > _size - offset - kPrefix) {
    Fail("a feature ends after the file");
  }
  return size;
}

void File::ReadNodes(uint64_t first, uint64_t count,
                     ScratchVector<std::byte>& out) const {
  out.resize(count * TreeLayout::kNodeBytes);
  Read(_tree_start + first * TreeLayout::kNodeBytes, out.size(), out.data());
}

uint64_t File::ReadRows(uint64_t first, uint64_t count,
                        FeatureBlock& block) const {
  const bool to_the_end = first + count == _header.count;
  const auto leaves = _tree.LevelsFromLeaves()[0].first;
  ScratchVector<std::byte> nodes;
  ReadNodes(leaves + first, count + !to_the_end, nodes);
  const auto data_size = _size - _start;
  const auto offset_of = [&](uint64_t at) {
    return at == count && to_the_end
             ? data_size
             : absl::little_endian::Load64(
                 nodes.data() + at * TreeLayout::kNodeBytes + kLeafOffset);
  };
  const auto begin = offset_of(0);
  uint64_t taken = 0;
  auto end = begin;
  block.Clear();
  while (taken != count) {
    const auto next = offset_of(taken + 1);
    if (next < end + kPrefix || next > data_size) {
      Fail("its index has the wrong place of feature ", first + taken);
    }
    if (taken != 0 && next - begin > kBlockBytes) {
      break;
    }
    block.features.push_back(
      {.row = first + taken, .offset = end - begin + kPrefix, .size = 0});
    end = next;
    ++taken;
  }
  block.bytes.resize(end - begin);
  Read(_start + begin, end - begin, block.bytes.data());
  for (auto& feature : block.features) {
    feature.size = LoadSize(block.bytes.data() + feature.offset - kPrefix);
    if (feature.size > block.bytes.size() - feature.offset) {
      Fail("feature ", feature.row, " ends after the file");
    }
  }
  return taken;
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
  return _size == _start ? 100
                         : 100.0 * static_cast<double>(_next - _start) /
                             static_cast<double>(_size - _start);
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

bool File::ReadRow(uint64_t row, FeatureBlock& block) {
  const auto offset = [&] -> std::optional<uint64_t> {
    if (HasTree()) {
      if (row >= _header.count) {
        return std::nullopt;
      }
      ScratchVector<std::byte> node;
      ReadNodes(_tree.LevelsFromLeaves()[0].first + row, 1, node);
      return absl::little_endian::Load64(node.data() + kLeafOffset);
    }
    absl::MutexLock guard{_lock};
    if (_offsets.empty()) {
      FindOffsets();
    }
    return row < _offsets.size() ? std::optional{_offsets[row]} : std::nullopt;
  }();
  if (!offset) {
    return false;
  }
  if (*offset > _size - _start) {
    Fail("its index has the wrong place of feature ", row);
  }
  const auto size = SizeAt(_start + *offset);
  const auto begin = block.bytes.size();
  block.bytes.resize(begin + size);
  Read(_start + *offset + kPrefix, size, block.bytes.data() + begin);
  block.features.push_back({.row = row, .offset = begin, .size = size});
  return true;
}

}  // namespace irs::flatgeobuf
