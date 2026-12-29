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

#include "iresearch/io/files/file_list.hpp"
#include "iresearch/io/files/glob_options.hpp"

namespace duckdb {

//! MultiFileList that takes a list of globs and resolves all of the globs
//! lazily into files
class GlobMultiFileList : public LazyMultiFileList {
 public:
  GlobMultiFileList(ClientContext& context, std::vector<std::string> globs,
                    FileGlobInput input);
  //! Entries that carry explicit open options (i.e. an ExtendedOpenFileInfo)
  //! are emitted as-is instead of being glob-expanded - they refer to a file
  //! the caller already knows the exact identity of
  GlobMultiFileList(ClientContext& context, std::vector<OpenFileInfo> globs,
                    FileGlobInput input);

  std::vector<OpenFileInfo> GetDisplayFileList(
    optional_idx max_files = optional_idx()) const override;

 protected:
  bool ExpandNextPath(std::vector<OpenFileInfo>& files) const override;
  double ListedShare() const override;

 protected:
  //! The ClientContext for globbing
  ClientContext& context;
  //! The list of globs to expand
  const std::vector<OpenFileInfo> globs;
  //! Glob input
  const FileGlobInput glob_input;
  //! The current glob to expand
  mutable idx_t current_glob;
  //! File list for the current glob
  mutable std::unique_ptr<MultiFileList> file_list;
  //! Current scan state
  mutable MultiFileListScanData scan_state;
};

}  // namespace duckdb
