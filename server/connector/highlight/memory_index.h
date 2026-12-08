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

#include <atomic>
#include <duckdb/common/memory_file_system.hpp>
#include <iresearch/index/segment_session.hpp>
#include <memory>
#include <string>

namespace sdb::connector::highlight {

class MemoryIndex {
 public:
  explicit MemoryIndex(irs::TrackedAllocator<> alloc);

  template<typename WriteDocs>
  irs::WrittenSegment IndexChunk(size_t row_count, WriteDocs&& write_docs) {
    irs::SegmentSession session{_directory, {}, _ids, {}, _alloc};
    session.SetHot(irs::NextSegmentId(_ids));
    {
      auto doc = session.Insert(static_cast<irs::doc_id_t>(row_count));
      doc.NextFieldBatch();
      write_docs(doc);
    }
    return session.Seal();
  }

 private:
  duckdb::MemoryFileSystem _fs;
  std::shared_ptr<const irs::SegmentDirectory> _directory;
  std::atomic_uint64_t _ids{0};
  irs::TrackedAllocator<> _alloc;
};

}  // namespace sdb::connector::highlight
