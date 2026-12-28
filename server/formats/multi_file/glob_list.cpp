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

#include "iresearch/io/files/file_system.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

static std::vector<OpenFileInfo> PathsToFiles(std::vector<std::string> paths) {
  std::vector<OpenFileInfo> result;
  result.reserve(paths.size());
  for (auto& path : paths) {
    result.emplace_back(std::move(path));
  }
  return result;
}

GlobMultiFileList::GlobMultiFileList(ClientContext& context_p,
                                     std::vector<std::string> globs_p,
                                     FileGlobInput glob_input_p)
  : GlobMultiFileList(context_p, PathsToFiles(std::move(globs_p)),
                      std::move(glob_input_p)) {}

GlobMultiFileList::GlobMultiFileList(ClientContext& context_p,
                                     std::vector<OpenFileInfo> globs_p,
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

std::vector<OpenFileInfo> GlobMultiFileList::GetDisplayFileList(
  optional_idx max_files) const {
  // for globs we display the actual globs in the ToString() - instead of
  // expanding to the files read
  std::vector<OpenFileInfo> result;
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
  if (current_glob < file_lists.size() && file_lists[current_glob]) {
    listed += file_lists[current_glob]->GetFileCount().listed_share;
  }
  return listed / static_cast<double>(globs.size());
}

bool GlobMultiFileList::ExpandNextPath() const {
  if (current_glob >= globs.size()) {
    return false;
  }
  auto& current_entry = globs[current_glob];
  if (current_entry.extended_info) {
    // the file was specified together with the options to open it with - use it
    // as-is
    expanded_files.push_back(current_entry);
    current_glob++;
    return true;
  }
  if (current_glob >= file_lists.size()) {
    file_lists.resize(current_glob + 1);
  }
  if (!file_lists[current_glob]) {
    // glob is not yet started for this file - start it and initiate the scan
    // over this file
    auto& fs = FileSystem::GetFileSystem(context);
    auto glob_result = fs.GlobFileList(current_entry.path, glob_input);
    scan_state = MultiFileListScanData();
    glob_result->InitializeScan(scan_state);
    file_lists[current_glob] = std::move(glob_result);
  }
  // get the next batch of files we can fetch through the glob
  auto& glob_list = *file_lists[current_glob];
  scan_state.scan_type = MultiFileListScanType::ALWAYS_FETCH;
  OpenFileInfo file;
  if (!glob_list.Scan(scan_state, file)) {
    // no more files available in this glob - move to the next glob
    current_glob++;
    return true;
  }
  // we found a file as part of this glob - add it to the result
  std::vector<OpenFileInfo> glob_files;
  glob_files.push_back(std::move(file));

  // now continue scanning files that are already available (i.e. that don't
  // require extra I/O operations to fetch)
  scan_state.scan_type = MultiFileListScanType::FETCH_IF_AVAILABLE;
  while (glob_list.Scan(scan_state, file)) {
    glob_files.push_back(std::move(file));
  }

  // sort the files and add them to the list of files
  absl::c_sort(glob_files);
  expanded_files.insert(expanded_files.end(),
                        std::make_move_iterator(glob_files.begin()),
                        std::make_move_iterator(glob_files.end()));

  return true;
}

}  // namespace duckdb
