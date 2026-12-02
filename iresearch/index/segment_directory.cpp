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
  std::shared_ptr<const SegmentDirectory> directory, uint64_t id,
  SegmentFile file)
  : _directory{std::move(directory)}, _id{id}, _file{file} {
  if (const auto& released = _directory->Released()) {
    released->Acquire();
  }
}

SegmentFileHold::~SegmentFileHold() {
  if (const auto& released = _directory->Released()) {
    released->Release({Name()});
  }
}

void SegmentFileHold::Open() const {
  _once.Call([&] {
    const auto name = Name();
    auto input = _directory->Fs().OpenInputFile(
      _directory->Fs().JoinPath(_directory->Root(), name),
      duckdb::MappedFileAccess::RANDOM);
    _meta = format_utils::ReadSegmentFile(*input, name, _file.sizes);
    _input = std::move(input);
  });
}

const duckdb::shared_ptr<duckdb::InputFile>& SegmentFileHold::Input() const {
  Open();
  return _input;
}

const format_utils::SegmentFileMeta& SegmentFileHold::Meta() const {
  Open();
  return _meta;
}

}  // namespace irs
