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

#include <memory>
#include <string>

#include "iresearch/io/files/memory_mapped_file.hpp"
#include "iresearch/runtime/client_context.hpp"

namespace duckdb {

inline constexpr idx_t MAPPED_FILE_MIN_BYTES = idx_t(1) << 21;

std::unique_ptr<MemoryMappedFile> MapForReading(ClientContext& context,
                                                const std::string& path,
                                                bool on_disk, idx_t size,
                                                idx_t tail);

}  // namespace duckdb
