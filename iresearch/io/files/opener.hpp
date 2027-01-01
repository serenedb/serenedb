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

#include <cstdint>
#include <string>

#include "iresearch/runtime/setting_info.hpp"

namespace duckdb {

class ClientContext;
class Value;
class Logger;

enum class FileUse : uint8_t {
  Read,
  Write,
  Find,
};

//! Abstract type that provide client-specific context to FileSystem.
class FileOpener {
 public:
  virtual ~FileOpener() = default;

  virtual void CheckAccess(const std::string& path, FileUse use) = 0;

  virtual SettingLookupResult TryGetCurrentSetting(const Identifier& key,
                                                   Value& result) = 0;
  virtual optional_ptr<ClientContext> TryGetClientContext() = 0;

  virtual Logger& GetLogger() const = 0;
  static optional_ptr<ClientContext> TryGetClientContext(
    optional_ptr<FileOpener> opener) {
    return opener ? opener->TryGetClientContext() : nullptr;
  }
  static SettingLookupResult TryGetCurrentSetting(
    optional_ptr<FileOpener> opener, const Identifier& key, Value& result) {
    return opener ? opener->TryGetCurrentSetting(key, result)
                  : SettingLookupResult{};
  }
};

}  // namespace duckdb
