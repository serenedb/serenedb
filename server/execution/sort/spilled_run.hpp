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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/io/buffer/temporary_file_manager.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sort/key_columns.hpp"
#include "server/execution/sort/row_format.hpp"
#include "server/execution/sort/row_pages.hpp"

namespace irs {

struct SpilledPage : RowPage {
  std::shared_ptr<duckdb::TemporaryRunFile> file;
  duckdb::TemporaryRunFile::Range range;
};

struct PageRange {
  size_t begin = 0;
  size_t end = 0;
};

struct SpilledRun {
  TrackedVector<SpilledPage> pages;
  std::vector<KeyRange> ranges;
  size_t size = 0;
  size_t bytes = 0;

  void Add(TrackedVector<SpilledPage> more);
  void CutPages(size_t count, TrackedVector<SpilledPage>& cut);
  size_t PageOf(size_t row) const { return irs::PageOf(pages, row); }
  PageRange PagesOf(size_t begin, size_t end) const {
    return begin == end ? PageRange{}
                        : PageRange{PageOf(begin), PageOf(end - 1) + 1};
  }
  size_t PagesEndedBy(size_t row) const {
    return row == size ? pages.size() : PageOf(row);
  }
};

class RunFiles {
 public:
  RunFiles(duckdb::ClientContext& context, size_t count)
    : _context{context}, _files(count) {}

  std::shared_ptr<duckdb::TemporaryRunFile> FileOf(size_t part, size_t parts);

 private:
  struct File {
    absl::Mutex mutex;
    std::weak_ptr<duckdb::TemporaryRunFile> file ABSL_GUARDED_BY(mutex);
  };

  duckdb::ClientContext& _context;
  std::vector<File> _files;
};

class RunWriter final : public PageWriter {
 public:
  RunWriter(duckdb::ClientContext& context, const RowFormat& format,
            std::shared_ptr<duckdb::TemporaryRunFile> file, size_t page_bytes)
    : PageWriter{format, page_bytes, 0},
      _context{context},
      _file{std::move(file)} {}

  TrackedVector<SpilledPage> TakePages() { return std::move(_pages); }

 private:
  void Store(RowPage page, std::span<duckdb::data_t> bytes) final;

  duckdb::ClientContext& _context;
  const std::shared_ptr<duckdb::TemporaryRunFile> _file;
  duckdb::AllocatedData _compressed;
  TrackedVector<SpilledPage> _pages;
};

class PageReader {
 public:
  PageReader(duckdb::ClientContext& context, duckdb::Allocator& allocator,
             const RowFormat& format)
    : _context{context}, _allocator{allocator}, _format{format} {}

  void Read(const SpilledPage& page, duckdb::AllocatedData& memory);

 private:
  duckdb::ClientContext& _context;
  duckdb::Allocator& _allocator;
  const RowFormat& _format;
  duckdb::AllocatedData _compressed;
};

class HeldPages {
 public:
  HeldPages(duckdb::ClientContext& context, duckdb::Allocator& allocator,
            const RowFormat& format)
    : _reader{context, allocator, format} {}

  uint64_t Rows(const SpilledRun& run, size_t page);
  duckdb::AllocatedData Take(const SpilledRun& run, size_t page);

 private:
  struct Page {
    const SpilledRun* run;
    size_t number;
    duckdb::AllocatedData memory;
  };

  TrackedVector<Page>::iterator Find(const SpilledRun& run, size_t page);

  PageReader _reader;
  TrackedVector<Page> _pages;
};

class RunReader {
 public:
  RunReader(duckdb::ClientContext& context, duckdb::Allocator& allocator,
            const RowFormat& format, const SpilledRun& run, size_t page,
            size_t end, duckdb::AllocatedData first);

  struct Rows {
    uint64_t first;
    size_t size;
  };

  struct Cut {
    size_t begin;
    size_t end;
  };

  size_t Known() const { return _known; }
  bool Ended() const { return _next == _end; }
  Rows RowsFrom(size_t row) const;

  template<typename CutPage>
  void ReadNext(size_t kept, const CutPage& cut) {
    const size_t number = _next;
    Page page = ReadPage(kept);
    const uint64_t rows = reinterpret_cast<uintptr_t>(page.memory.get());
    const Cut kept_rows = cut(number, rows);
    page.rows = rows + kept_rows.begin * _format.Width();
    page.begin = _known;
    page.size = kept_rows.end - kept_rows.begin;
    _known += page.size;
    _pages.push_back(std::move(page));
  }

  void Forget();

 private:
  struct Page {
    duckdb::AllocatedData memory;
    uint64_t rows = 0;
    size_t begin = 0;
    size_t size = 0;

    size_t End() const { return begin + size; }
  };

  Page ReadPage(size_t kept);
  void HintNext() const;

  PageReader _reader;
  const RowFormat& _format;
  const SpilledRun& _run;
  size_t _next;
  size_t _end;
  duckdb::AllocatedData _first;
  size_t _known = 0;
  TrackedVector<Page> _pages;
  TrackedVector<Page> _retired;
  TrackedVector<Page> _free;
};

}  // namespace irs
