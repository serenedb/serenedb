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

#include "iresearch/index/segment_directory.hpp"

#include <duckdb/common/path.hpp>
#include <utility>

#include "iresearch/index/file_names.hpp"

namespace irs {

SegmentDirectory::SegmentDirectory(duckdb::DatabaseInstance& db,
                                   duckdb::FileSystem& fs, std::string root,
                                   std::shared_ptr<ReleasedSegments> released,
                                   bool pack)
  : _db{db},
    _fs{fs},
    _root{std::move(root)},
    _released{std::move(released)},
    _remote{duckdb::Path::IsRemote(_root)},
    _pack{pack} {}

SegmentFileHold::SegmentFileHold(
  std::shared_ptr<const SegmentDirectory> directory, uint64_t number,
  uint8_t kinds)
  : _directory{std::move(directory)}, _number{number}, _kinds{kinds} {
  if (const auto& released = _directory->Released()) {
    released->Acquire();
  }
}

SegmentFileHold::~SegmentFileHold() {
  if (const auto& released = _directory->Released()) {
    released->Release(FileName(_number), _kinds);
  }
}

}  // namespace irs
