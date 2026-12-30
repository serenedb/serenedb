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

#include <absl/synchronization/mutex.h>

#include <optional>
#include <string>
#include <vector>

namespace duckdb {

class ClientContext;

enum class CopyOutputOwnership : uint8_t {
  //! Preserve the path because this query cannot prove that it created it.
  PRESERVE,
  //! Remove the path if the query fails.
  REMOVE_ON_FAILURE,
};

class CopyOutputLifecycle {
 public:
  CopyOutputLifecycle(ClientContext& context, std::string target,
                      std::optional<bool> use_tmp_file);
  ~CopyOutputLifecycle();

 public:
  const std::string& Path() const noexcept { return path; }
  const std::string& FinalPath(const std::string& written) const noexcept {
    return written == path ? target : written;
  }
  void RegisterFile(std::string path) ABSL_LOCKS_EXCLUDED(lock);
  void RegisterCreatedDirectory(std::string path) ABSL_LOCKS_EXCLUDED(lock);
  void MoveIntoPlace() ABSL_LOCKS_EXCLUDED(lock);
  void MarkSuccessful() noexcept ABSL_LOCKS_EXCLUDED(lock);

 private:
  struct FileEntry {
    std::string path;
    CopyOutputOwnership ownership = CopyOutputOwnership::PRESERVE;
  };

 private:
  CopyOutputOwnership GetOwnership(const std::string& path) const
    ABSL_LOCKS_EXCLUDED(lock);
  void Cleanup() ABSL_LOCKS_EXCLUDED(lock);

 private:
  ClientContext& context;
  const std::string target;
  std::string path;
  absl::Mutex lock;
  std::vector<FileEntry> files ABSL_GUARDED_BY(lock);
  std::vector<std::string> created_directories ABSL_GUARDED_BY(lock);
  bool successful ABSL_GUARDED_BY(lock) = false;
};

}  // namespace duckdb
