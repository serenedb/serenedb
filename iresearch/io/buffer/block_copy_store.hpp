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

#include <map>
#include <tuple>
#include <utility>

#include "iresearch/io/buffer/block_handle.hpp"
#include "iresearch/io/buffer/file_buffer.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace duckdb {

class FileBuffer;
class QueryContext;
class TemporaryFileManager;

//! Copies of evicted blocks that have a name, a file each in a directory of the
//! temporary directory. They outlive the database: a later database that uses
//! the same temporary directory reads them instead of fetching the bytes again.
//! A copy stays while a block holds it; the copies no block holds make room for
//! new ones, least recently used first
class BlockCopyStore {
 public:
  ~BlockCopyStore();
  //! The directory of the copies in the temporary directory
  static constexpr const char* DIRECTORY = "external_file_cache";

  //! The copies in the temporary directory [temp_directory], whose disk space
  //! [files] counts. A copy is written to a file named [staging_prefix] and a
  //! number in the temporary directory before it takes its name
  BlockCopyStore(const std::string& temp_directory, TemporaryFileManager& files,
                 std::string staging_prefix);

  //! Finds the copies an earlier database left; the oldest go while the copies
  //! take more than [limit] bytes or than the temporary directory has room for
  void Load(idx_t limit);
  bool Contains(const BlockCopyName& name) const;
  //! Whether the copy [name] exists; true makes the caller a block that holds
  //! it
  bool Hold(const BlockCopyName& name);
  //! A block that held the copy [name] is gone; the copy stays
  void Release(const BlockCopyName& name);
  //! Writes [buffer] as the copy [name] for a block that holds it from then on.
  //! Copies no block holds go, least recently used first, while the copies
  //! would take more than [limit] bytes or than the temporary directory has
  //! room for; false when that is not enough
  bool TryWrite(QueryContext context, const BlockCopyName& name,
                FileBuffer& buffer, idx_t limit);
  //! The copy [name] in a buffer of [type] that allocates [alloc_size] bytes;
  //! null when it is missing or damaged, and then it is gone
  std::unique_ptr<FileBuffer> Read(QueryContext context,
                                   const BlockCopyName& name,
                                   FileBufferType type, idx_t alloc_size,
                                   std::unique_ptr<FileBuffer> reusable_buffer);
  //! Removes the copy [name]: its bytes are no longer those of the file they
  //! were read from
  void Remove(const BlockCopyName& name);
  bool TryMakeRoom(idx_t bytes);
  //! The disk space the copies take
  idx_t Bytes() const;

 private:
  struct Entry {
    idx_t size;
    //! The blocks that hold the copy
    idx_t holds;
    //! Identifies the write that creates the file until it is written
    idx_t write;
    using Node = std::pair<const BlockCopyName, Entry>;
    Node* older = nullptr;
    Node* newer = nullptr;
  };
  struct Less {
    bool operator()(const BlockCopyName& a, const BlockCopyName& b) const {
      return std::tie(a.high, a.low) < std::tie(b.high, b.low);
    }
  };
  using Entries =
    std::map<BlockCopyName, Entry, Less, irs::TrackedAllocator<Entry::Node>>;

  std::string PathOf(const BlockCopyName& name) const;
  void AppendUnheld(Entry::Node& node);
  void UnlinkUnheld(Entry& entry);
  //! Makes the block that called a holder of [entry]
  void HoldLocked(Entries::iterator entry);
  //! Forgets [entry], whose file the caller removes
  void EraseLocked(Entries::iterator entry);
  //! Removes the copies no block holds, least recently used first, until
  //! [reserves] is true; false when none is left. Files are removed under the
  //! lock, so a removal never takes the file of a later write of the same name
  template<typename RESERVES>
  bool MakeRoomLocked(const RESERVES& reserves);

  TemporaryFileManager& files;
  const std::string temp_directory;
  const std::string directory;
  const std::string staging_prefix;

  mutable absl::Mutex lock;
  Entries entries;
  //! The copies no block holds, least recently used first
  Entry::Node* oldest = nullptr;
  Entry::Node* newest = nullptr;
  idx_t bytes = 0;
  idx_t writes = 0;
  bool has_directory = false;
};

}  // namespace duckdb
