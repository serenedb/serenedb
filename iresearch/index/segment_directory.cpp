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

#include <utility>

#include "iresearch/index/file_names.hpp"

namespace irs {

SegmentFileHold::SegmentFileHold(
  std::shared_ptr<const SegmentDirectory> directory, uint64_t number,
  uint8_t kinds, uint64_t owner)
  : _directory{std::move(directory)},
    _number{number},
    _owner{owner},
    _kinds{kinds} {
  if (const auto& released = _directory->Released()) {
    released->Acquire();
  }
}

SegmentFileHold::~SegmentFileHold() {
  if (const auto& released = _directory->Released()) {
    released->Release(FileName(_number), _kinds.load(std::memory_order_relaxed),
                      _owner);
  }
}

}  // namespace irs
