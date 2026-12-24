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

#include <absl/synchronization/mutex.h>
#include <absl/time/time.h>

#include <algorithm>
#include <cstring>
#include <iresearch/formats/row_ranges.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace tests {

inline duckdb::CsvGrammar TestGrammar(char delimiter, bool strict,
                                      duckdb::NewLineIdentifier new_line) {
  duckdb::CsvGrammar grammar;
  grammar.delimiter[0] = delimiter;
  grammar.quote = '"';
  grammar.escape = '"';
  grammar.new_line = new_line;
  grammar.strict_mode = strict;
  grammar.carry_on_newline = new_line == duckdb::NewLineIdentifier::CARRY_ON;
  grammar.empty_space = delimiter != ' ';
  grammar.trim_quoted_spaces = grammar.empty_space;
  return grammar;
}

inline size_t CopyRowBytes(std::string_view input, char* out, size_t count,
                           size_t offset) {
  if (offset >= input.size()) {
    return 0;
  }
  const auto size = std::min(count, input.size() - offset);
  std::memcpy(out, input.data() + offset, size);
  return size;
}

class PlainRowStream : public duckdb::RowSource {
 public:
  explicit PlainRowStream(std::string data) : _data{std::move(data)} {}

  duckdb::idx_t Read(char* out, duckdb::idx_t count,
                     duckdb::idx_t offset) const override {
    return CopyRowBytes(_data, out, count, offset);
  }

 protected:
  std::string _data;
};

class RowRangesTestStream : public PlainRowStream {
 public:
  using PlainRowStream::PlainRowStream;

  duckdb::optional_idx End() const final { return _data.size(); }
};

class LiveSegments final : public duckdb::RowBuffer {
 public:
  explicit LiveSegments(size_t capacity) { _bytes.reserve(capacity); }

  const char* Add(std::string_view piece) {
    const auto at = _bytes.size();
    _bytes.append(piece);
    _bytes.append(duckdb::RowWindow::PADDING, '#');
    return _bytes.data() + at;
  }

  bool Fits(size_t size) const {
    return _bytes.size() + size + duckdb::RowWindow::PADDING <=
           _bytes.capacity();
  }

 private:
  std::string _bytes;
};

class LiveRowStream final : public duckdb::RowSource {
  using idx_t = duckdb::idx_t;
  static constexpr auto kIdle = duckdb::DConstants::INVALID_INDEX;

 public:
  explicit LiveRowStream(bool viewable = false, idx_t segments_per_owner = 1)
    : _segments_per_owner{segments_per_owner}, _viewable{viewable} {}

  void Append(std::string_view bytes) {
    absl::MutexLock guard(_mutex);
    if (_viewable) {
      if (!_owner || _owned == _segments_per_owner ||
          !_owner->Fits(bytes.size())) {
        _owner = std::make_shared<LiveSegments>(_segments_per_owner *
                                                (bytes.size() + 4096));
        _owned = 0;
      }
      _segments.push_back(
        {_owner, _owner->Add(bytes), _data.size(), bytes.size()});
      ++_owned;
    }
    _data.append(bytes);
  }

  bool Viewable() const final { return _viewable; }

  idx_t View(idx_t offset, idx_t want,
             std::vector<duckdb::RowView>& views) const final {
    absl::MutexLock guard(_mutex);
    WaitForData(offset);
    const auto end = offset + want;
    idx_t covered = 0;
    for (const auto& segment : _segments) {
      const auto from = std::max(segment.offset, offset);
      const auto to = std::min(segment.offset + segment.size, end);
      if (from < to) {
        views.push_back({segment.owner, segment.data + (from - segment.offset),
                         from, to - from});
        covered = to - offset;
      }
    }
    return covered;
  }

  void Close() {
    absl::MutexLock guard(_mutex);
    _closed = true;
  }

  bool AwaitReader() {
    absl::MutexLock guard(_mutex);
    const auto drained = [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex) {
      return _closed || (_waiting_at != kIdle && _waiting_at >= _data.size());
    };
    return _mutex.AwaitWithTimeout(absl::Condition{&drained},
                                   absl::Seconds(30)) &&
           !_closed;
  }

  void Release(idx_t position) final {
    absl::MutexLock guard(_mutex);
    _released = std::max(_released, position);
  }

  idx_t Read(char* out, idx_t count, idx_t offset) const final {
    absl::MutexLock guard(_mutex);
    if (offset < _released) {
      _read_released = true;
    }
    WaitForData(offset);
    const auto size = CopyRowBytes(_data, out, count, offset);
    _copied += size;
    return size;
  }

  duckdb::optional_idx End() const final {
    absl::MutexLock guard(_mutex);
    return _closed ? duckdb::optional_idx{_data.size()}
                   : duckdb::optional_idx{};
  }

  idx_t Copied() const {
    absl::MutexLock guard(_mutex);
    return _copied;
  }

  bool Live() const final { return true; }

  bool Available(idx_t offset) const final {
    absl::MutexLock guard(_mutex);
    return offset < _data.size() || _closed;
  }

  bool ReadReleased() const {
    absl::MutexLock guard(_mutex);
    return _read_released;
  }

 private:
  void WaitForData(idx_t offset) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex) {
    _waiting_at = offset;
    const auto ready = [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex) {
      return offset < _data.size() || _closed;
    };
    _mutex.Await(absl::Condition{&ready});
    _waiting_at = kIdle;
  }

  const idx_t _segments_per_owner;
  mutable absl::Mutex _mutex;
  std::string _data ABSL_GUARDED_BY(_mutex);
  std::vector<duckdb::RowView> _segments ABSL_GUARDED_BY(_mutex);
  std::shared_ptr<LiveSegments> _owner ABSL_GUARDED_BY(_mutex);
  mutable idx_t _waiting_at ABSL_GUARDED_BY(_mutex) = kIdle;
  mutable idx_t _copied ABSL_GUARDED_BY(_mutex) = 0;
  idx_t _owned ABSL_GUARDED_BY(_mutex) = 0;
  idx_t _released ABSL_GUARDED_BY(_mutex) = 0;
  const bool _viewable;
  mutable bool _read_released ABSL_GUARDED_BY(_mutex) = false;
  bool _closed ABSL_GUARDED_BY(_mutex) = false;
};

}  // namespace tests
