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

#include "iresearch/common/file_system.hpp"
#include "iresearch/logging/logger.hpp"

#define DUCKDB_LOG_FILE_SYSTEM(HANDLE, ...)                               \
  {                                                                       \
    if ((HANDLE).logger) {                                                \
      DUCKDB_LOG((HANDLE).logger, ::duckdb::FileSystemLogType, HANDLE,    \
                 __VA_ARGS__)                                             \
    }                                                                     \
  }

#define DUCKDB_LOG_FILE_SYSTEM_READ(HANDLE, BYTES, POS) \
  DUCKDB_LOG_FILE_SYSTEM(HANDLE, "READ", BYTES, POS)
#define DUCKDB_LOG_FILE_SYSTEM_WRITE(HANDLE, BYTES, POS) \
  DUCKDB_LOG_FILE_SYSTEM(HANDLE, "WRITE", BYTES, POS)
#define DUCKDB_LOG_FILE_SYSTEM_OPEN(HANDLE) \
  DUCKDB_LOG_FILE_SYSTEM(HANDLE, "OPEN")
#define DUCKDB_LOG_FILE_SYSTEM_CLOSE(HANDLE) \
  DUCKDB_LOG_FILE_SYSTEM(HANDLE, "CLOSE")
