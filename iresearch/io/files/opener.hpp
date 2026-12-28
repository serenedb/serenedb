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

#include <string>

#include "iresearch/runtime/setting_info.hpp"

namespace duckdb {

class ClientContext;
class Value;
class Logger;

//! Abstract type that provide client-specific context to FileSystem.
class FileOpener {
 public:
  FileOpener() {}
  virtual ~FileOpener() = default;

  virtual SettingLookupResult TryGetCurrentSetting(const Identifier& key,
                                                   Value& result) = 0;
  virtual optional_ptr<ClientContext> TryGetClientContext() = 0;

  virtual Logger& GetLogger() const = 0;
  static optional_ptr<ClientContext> TryGetClientContext(
    optional_ptr<FileOpener> opener);
  static SettingLookupResult TryGetCurrentSetting(
    optional_ptr<FileOpener> opener, const Identifier& key, Value& result);
};

}  // namespace duckdb
