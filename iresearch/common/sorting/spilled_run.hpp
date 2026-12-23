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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/sorting/key_columns.hpp"
#include "iresearch/common/sorting/row_format.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/storage/temporary_file_manager.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"

namespace irs {

struct SpilledPage {
  std::shared_ptr<duckdb::TemporaryRunFile> file;
  duckdb::TemporaryRunFile::Range range;
  size_t rows = 0;
  size_t first = 0;
  std::unique_ptr<duckdb::data_t[]> first_row;

  uint64_t FirstRow() const {
    return reinterpret_cast<uintptr_t>(first_row.get());
  }
};

struct SpilledRun {
  std::vector<SpilledPage> pages;
  std::vector<KeyRange> ranges;
  size_t size = 0;
  size_t bytes = 0;

  void Add(std::vector<SpilledPage> more);
  void CutPages(size_t count, std::vector<SpilledPage>& cut);
  size_t PageOf(size_t row) const;
};

void FreePages(std::span<const SpilledPage> pages);

class PageWriter {
 public:
  PageWriter(duckdb::ClientContext& context, const RowFormat& format,
             std::shared_ptr<duckdb::TemporaryRunFile> file, size_t page_bytes);

  void Add(std::span<const ordering::WordRow> rows);
  std::vector<SpilledPage> Finish();

 private:
  void Flush();
  std::unique_ptr<duckdb::data_t[]> KeepFirstRow();

  duckdb::ClientContext& _context;
  const RowFormat& _format;
  std::shared_ptr<duckdb::TemporaryRunFile> _file;
  const size_t _page_bytes;
  RowCopier _copier;
  std::vector<duckdb::data_t> _page;
  ScratchVector<duckdb::data_t> _heap;
  size_t _rows = 0;
  size_t _heap_bytes = 0;
  std::vector<SpilledPage> _pages;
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

 private:
  struct Page {
    const SpilledRun* run;
    size_t number;
    duckdb::AllocatedData memory;
  };

  PageReader _reader;
  std::vector<Page> _pages;
};

class RunReader {
 public:
  RunReader(duckdb::ClientContext& context, duckdb::Allocator& allocator,
            const RowFormat& format, const SpilledRun& run, size_t page,
            size_t end);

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
  size_t _known = 0;
  std::vector<Page> _pages;
  std::vector<Page> _retired;
  std::vector<Page> _free;
};

}  // namespace irs
