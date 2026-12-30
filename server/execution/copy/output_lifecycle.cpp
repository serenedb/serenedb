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

#include "server/execution/copy/output_lifecycle.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

CopyOutputLifecycle::CopyOutputLifecycle(ClientContext& context_p,
                                         std::string target_p,
                                         std::optional<bool> use_tmp_file)
  : context(context_p), target(std::move(target_p)), path(target) {
  auto& fs = FileSystem::GetFileSystem(context);
  if (use_tmp_file ? *use_tmp_file : fs.FileExists(target)) {
    path = fs.JoinPath(StringUtil::GetFilePath(target),
                       absl::StrCat("tmp_", StringUtil::GetFileName(target)));
  }
}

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
  std::vector<std::string> files_to_remove;
  std::vector<std::string> directories_to_remove;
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

void CopyOutputLifecycle::MoveIntoPlace() {
  {
    absl::MutexLock guard(lock);
    if (path == target || files.empty()) {
      return;
    }
  }
  FileSystem::GetFileSystem(context).MoveFile(path, target);
}

void CopyOutputLifecycle::MarkSuccessful() noexcept {
  absl::MutexLock guard(lock);
  successful = true;
}

}  // namespace duckdb
