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

#include "server/formats/multi_file/glob_list.hpp"

#include <absl/algorithm/container.h>

#include <ranges>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

static irs::TrackedVector<OpenFileInfo> PathsToFiles(
  std::vector<std::string> paths) {
  return {std::from_range, std::views::as_rvalue(paths)};
}

GlobMultiFileList::GlobMultiFileList(ClientContext& context_p,
                                     std::vector<std::string> globs_p,
                                     FileGlobInput glob_input_p)
  : GlobMultiFileList(context_p, PathsToFiles(std::move(globs_p)),
                      std::move(glob_input_p)) {}

GlobMultiFileList::GlobMultiFileList(ClientContext& context_p,
                                     irs::TrackedVector<OpenFileInfo> globs_p,
                                     FileGlobInput glob_input_p)
  : LazyMultiFileList(&context_p),
    context(context_p),
    globs(std::move(globs_p)),
    glob_input(std::move(glob_input_p)),
    current_glob(0) {
  for (auto& glob : globs) {
    sdb::ConnectionContext::Get(context).CheckFileAccess(
      glob.path, RoleCapability::ReadServerFiles);
  }
}

irs::TrackedVector<OpenFileInfo> GlobMultiFileList::GetDisplayFileList(
  optional_idx max_files) const {
  // for globs we display the actual globs in the ToString() - instead of
  // expanding to the files read
  irs::TrackedVector<OpenFileInfo> result;
  for (auto& glob : globs) {
    if (max_files.IsValid() && result.size() >= max_files.GetIndex()) {
      break;
    }
    result.emplace_back(glob);
  }
  return result;
}

double GlobMultiFileList::ListedShare() const {
  auto listed = static_cast<double>(current_glob);
  if (file_list) {
    listed += file_list->ListedShare();
  }
  return listed / static_cast<double>(globs.size());
}

bool GlobMultiFileList::ExpandNextPath(
  irs::TrackedVector<OpenFileInfo>& files) const {
  if (current_glob >= globs.size()) {
    return false;
  }
  auto& current_entry = globs[current_glob];
  if (current_entry.extended_info) {
    // the file was specified together with the options to open it with - use it
    // as-is
    files.push_back(current_entry);
    current_glob++;
    return true;
  }
  if (!file_list) {
    // glob is not yet started for this file - start it and initiate the scan
    // over this file
    auto& fs = FileSystem::GetFileSystem(context);
    file_list = fs.GlobFileList(current_entry.path, glob_input);
    file_list->InitializeScan(scan_state);
  }
  if (!file_list->TakeFiles(scan_state, files)) {
    // no more files available in this glob - move to the next glob
    file_list.reset();
    current_glob++;
  }
  absl::c_sort(files);
  return true;
}

}  // namespace duckdb
