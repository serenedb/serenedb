////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/execution/operator/persistent/copy_output_lifecycle.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>

#include "iresearch/common/file_system.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/task_scheduler.hpp"

namespace duckdb {

CopyOutputLifecycle::CopyOutputLifecycle(ClientContext& context_p)
  : context(context_p) {}

CopyOutputLifecycle::~CopyOutputLifecycle() {
  try {
    Cleanup();
  } catch (...) {  // NOLINT
  }
}

CopyOutputOwnership CopyOutputLifecycle::GetOwnership(
  const std::string& path) const {
  auto& fs = FileSystem::GetFileSystem(context);
  if (fs.TryFileExists(path) != FileExistence::MISSING ||
      (!FileSystem::IsRemoteFile(path) &&
       fs.TryDirectoryExists(path) != FileExistence::MISSING) ||
      fs.IsPipe(path)) {
    return CopyOutputOwnership::PRESERVE;
  }
  return CopyOutputOwnership::REMOVE_ON_FAILURE;
}

void CopyOutputLifecycle::Cleanup() {
  irs::TrackedVector<std::string> files_to_remove;
  irs::TrackedVector<std::string> directories_to_remove;
  {
    absl::MutexLock guard(lock);
    if (successful) {
      return;
    }
    for (auto& file : files) {
      if (file.ownership == CopyOutputOwnership::REMOVE_ON_FAILURE) {
        files_to_remove.push_back(std::move(file.path));
      }
    }
    directories_to_remove = std::move(created_directories);
  }

  TaskScheduler::InterruptScope held;
  auto& fs = FileSystem::GetFileSystem(context);
  if (!files_to_remove.empty()) {
    try {
      fs.RemoveFiles(files_to_remove);
    } catch (...) {  // NOLINT
      for (auto& file : files_to_remove) {
        try {
          fs.TryRemoveFile(file);
        } catch (...) {  // NOLINT
        }
      }
    }
  }

  absl::c_sort(directories_to_remove,
               [](const std::string& left, const std::string& right) {
                 if (left.size() != right.size()) {
                   return left.size() > right.size();
                 }
                 return left < right;
               });
  directories_to_remove.erase(
    std::ranges::unique(directories_to_remove).begin(),
    directories_to_remove.end());
  for (auto& directory : directories_to_remove) {
    try {
      fs.RemoveDirectoryExtended(directory, {RemoveDirectoryMode::SINGLE});
    } catch (...) {  // NOLINT
    }
  }
}

void CopyOutputLifecycle::RegisterFile(std::string path) {
  auto ownership = GetOwnership(path);
  absl::MutexLock guard(lock);
  files.push_back({std::move(path), ownership});
}

void CopyOutputLifecycle::RegisterCreatedDirectory(std::string path) {
  absl::MutexLock guard(lock);
  created_directories.push_back(std::move(path));
}

void CopyOutputLifecycle::MarkSuccessful() noexcept {
  absl::MutexLock guard(lock);
  successful = true;
}

}  // namespace duckdb
