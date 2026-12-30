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

#include "iresearch/io/files/map_for_reading.hpp"

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/utils/error/sql_exception.hpp"

namespace duckdb {

std::unique_ptr<MemoryMappedFile> MapForReading(ClientContext& context,
                                                const std::string& path,
                                                bool on_disk, idx_t size,
                                                idx_t tail) {
  if (!on_disk || size < MAPPED_FILE_MIN_BYTES ||
      Settings::Get<CacheLocalFilesSetting>(context)) {
    return nullptr;
  }
  MMapOptions options;
  options.tail = tail;
  std::unique_ptr<MemoryMappedFile> mapping;
  try {
    mapping = context.file_system.MemoryMapFile(
      OpenFileInfo(path), FileFlags::FILE_FLAGS_READ, options);
  } catch (const irs::SqlError&) {
    return nullptr;
  } catch (const irs::InsufficientResources&) {
    return nullptr;
  }
  if (mapping->Size() != size || mapping->Tail() < tail) {
    return nullptr;
  }
  mapping->Advise(MappedFileAccess::RANDOM);
  return mapping;
}

}  // namespace duckdb
