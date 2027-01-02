////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/utils/constants.hpp"

namespace duckdb {

enum class FileGlobOptions : uint8_t {
  DISALLOW_EMPTY = 0,
  ALLOW_EMPTY = 1,
  FALLBACK_GLOB = 2,
};

struct FileGlobInput {
  FileGlobInput(FileGlobOptions options)  // NOLINT: allow implicit conversion
                                          // from FileGlobOptions
    : behavior(options), allow_empty(options == FileGlobOptions::ALLOW_EMPTY) {}
  FileGlobInput(FileGlobOptions options, std::string extension_p,
                bool streams = false)
    : behavior(options),
      allow_empty(options == FileGlobOptions::ALLOW_EMPTY),
      extension(std::move(extension_p)),
      accepts_streams(streams) {}

  bool AllowsEmpty() const {
    return allow_empty || behavior == FileGlobOptions::ALLOW_EMPTY;
  }

  FileGlobOptions behavior;
  bool allow_empty;
  std::string extension;
  bool accepts_streams = false;
};

}  // namespace duckdb
