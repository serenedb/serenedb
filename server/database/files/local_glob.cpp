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

#include "server/database/files/local_glob.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <queue>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/io/files/opener.hpp"
#include "iresearch/io/files/path.hpp"
#include "server/function/scalar/string/string_common.hpp"

namespace duckdb {
namespace {

std::vector<OpenFileInfo> FetchFileWithoutGlob(LocalFileSystem &fs, const std::string &path,
                                               optional_ptr<FileOpener> opener, bool absolute_path) {
	std::vector<OpenFileInfo> result;
	const auto add = [&](std::string candidate) {
		OpenFileInfo file(std::move(candidate));
		const auto type = fs.DescribeFile(file, opener);
		if (type != FileType::FILE_TYPE_REGULAR && type != FileType::FILE_TYPE_FIFO &&
		    type != FileType::FILE_TYPE_CHARDEV) {
			return false;
		}
		result.push_back(std::move(file));
		return true;
	};
	if (!add(path) && !absolute_path) {
		Value value;
		if (opener && opener->TryGetCurrentSetting("file_search_path", value)) {
			auto search_paths_str = value.ToString();
			std::vector<std::string_view> search_paths = absl::StrSplit(search_paths_str, ',');
			if (search_paths.back().empty()) {
				search_paths.pop_back();
			}
			for (auto search_path : search_paths) {
				add(fs.JoinPath(search_path, path));
			}
		}
	}
	return result;
}

struct PathSplit {
	explicit PathSplit(std::string path_p) : path(std::move(path_p)), has_glob(FileSystem::HasGlob(path)) {
	}

	bool IsCrawl() const {
		return path == "**";
	}

	std::string path;
	bool has_glob;
};

bool HasMultipleCrawl(const std::vector<PathSplit> &splits) {
	idx_t crawl_count = 0;
	for (auto &split : splits) {
		if (split.IsCrawl()) {
			crawl_count++;
		}
	}
	return crawl_count > 1;
}

struct ExpandDirectory {
	ExpandDirectory(std::string path_p, idx_t split_index, bool is_empty = false)
	    : path(std::move(path_p)), split_index(split_index), is_empty(is_empty) {
	}

	std::string path;
	idx_t split_index;
	bool is_empty = false;

	bool operator<(const ExpandDirectory &other) const {
		return path > other.path;
	}
};

void CrawlDirectoryLevel(FileSystem &fs, const std::string &path, optional_ptr<std::vector<OpenFileInfo>> files,
                         std::priority_queue<ExpandDirectory> &directories, idx_t split_index) {
	fs.ListFiles(path, [&](OpenFileInfo &info) {
		info.path = fs.JoinPath(path, info.path);
		if (LocalFileSystem::IsSymbolicLink(info.path)) {
			return;
		}
		bool is_directory = FileSystem::IsDirectory(info);
		if (is_directory) {
			directories.emplace(std::move(info.path), split_index);
		} else if (files) {
			files->push_back(std::move(info));
		}
	});
}

void GlobFilesInternal(FileSystem &fs, const std::string &path, const std::string &glob, bool match_directory,
                       std::vector<OpenFileInfo> &result) {
	fs.ListFiles(path, [&](OpenFileInfo &info) {
		bool is_directory = FileSystem::IsDirectory(info);
		if (is_directory != match_directory) {
			return;
		}
		if (Glob(info.path.c_str(), info.path.size(), glob.c_str(), glob.size())) {
			info.path = fs.JoinPath(path, info.path);
			result.push_back(std::move(info));
		}
	});
}

struct LocalGlobResult : public LazyMultiFileList {
public:
	LocalGlobResult(LocalFileSystem &fs, const std::string &path, optional_ptr<FileOpener> opener);

protected:
	bool ExpandNextPath() const override;

private:
	LocalFileSystem &fs;
	std::string path;
	optional_ptr<FileOpener> opener;
	std::vector<PathSplit> splits;
	bool absolute_path = false;
	mutable std::priority_queue<ExpandDirectory> expand_directories;
	mutable bool finished = false;
};

LocalGlobResult::LocalGlobResult(LocalFileSystem &fs, const std::string &path_p, optional_ptr<FileOpener> opener)
    : LazyMultiFileList(FileOpener::TryGetClientContext(opener)), fs(fs), path(fs.ExpandPath(path_p, opener)),
      opener(opener) {
	if (path.empty()) {
		finished = true;
		return;
	}
	// Split path into base (= scheme+authority+anchor) + individual segments.
	auto parsed = Path::FromString(path);
	std::string base = parsed.GetBase();
	if (!base.empty()) {
		splits.emplace_back(base);
	}
	for (auto &seg : parsed.GetPathSegments()) {
		splits.emplace_back(seg);
	}
	absolute_path = parsed.IsAbsolute();
	// Preserve trailing separator semantics: glob("dir/*/") matches directories,
	// not files. Add empty trailing split to enforce this and make preceding splits
	// non-final.
	if (parsed.HasTrailingSeparator()) {
		splits.emplace_back(std::string());
	}
	if (!splits.empty() && splits[0].path == "~") {
		// starts with home directory
		auto home_directory = fs.GetHomeDirectory(opener);
		if (!home_directory.empty()) {
			absolute_path = true;
			splits[0].path = home_directory;
			D_ASSERT(path[0] == '~');
			if (!FileSystem::HasGlob(path)) {
				expanded_files = FetchFileWithoutGlob(
				    fs, absl::StrCat(home_directory, std::string_view(path).substr(1)), opener, absolute_path);
				finished = true;
				return;
			}
		}
	}
	// Check if the path has a glob at all
	if (!FileSystem::HasGlob(path)) {
		// no glob: return only the file (if it exists or is a pipe)
		expanded_files = FetchFileWithoutGlob(fs, path, opener, absolute_path);
		finished = true;
		return;
	}
	if (absolute_path) {
		// for absolute paths, we don't start by scanning the current directory
		// FIXME: we don't support /[GLOB]/.. - i.e. globs in the first level of an absolute path
		if (splits.size() > 1) {
			expand_directories.emplace(splits[0].path, 1);
		}
	} else {
		// If file_search_path is set, use those paths as the first glob elements
		Value value;
		if (opener && opener->TryGetCurrentSetting("file_search_path", value)) {
			const auto search_paths = value.ToString();
			if (!search_paths.empty()) {
				for (const auto search_path : absl::StrSplit(absl::StripSuffix(search_paths, ","), ',')) {
					expand_directories.emplace(std::string {search_path}, 0);
				}
			}
		}
		if (expand_directories.empty()) {
			expand_directories.emplace(".", 0, true);
		}
	}

	if (HasMultipleCrawl(splits)) {
		throw IOException("Cannot use multiple \'**\' in one path");
	}
}

bool LocalGlobResult::ExpandNextPath() const {
	if (finished) {
		return false;
	}
	if (expand_directories.empty()) {
		if (expanded_files.empty()) {
			// no result found that matches the glob
			// last ditch effort: search the path as a string literal
			expanded_files = FetchFileWithoutGlob(fs, path, opener, absolute_path);
		}
		finished = true;
		return false;
	}

	auto next_dir = expand_directories.top();
	auto is_empty = next_dir.is_empty;
	auto split_index = next_dir.split_index;
	auto &current_path = next_dir.path;
	expand_directories.pop();

	auto &next_split = splits[split_index];
	bool is_last_component = split_index + 1 == splits.size();
	auto &next_component = next_split.path;
	bool has_glob = next_split.has_glob;
	// if it's the last chunk we need to find files, otherwise we find directories
	// not the last chunk: gather a list of all directories that match the glob pattern
	if (!has_glob) {
		// no glob, just append as-is
		if (is_empty) {
			if (is_last_component) {
				throw InternalException("No glob in only component - but entire split has globs?");
			}
			// no path yet - just append
			expand_directories.emplace(next_component, split_index + 1);
		} else {
			if (is_last_component) {
				// last component - we are emitting a result here
				OpenFileInfo file(fs.JoinPath(current_path, next_component));
				const auto type = fs.DescribeFile(file, opener);
				if (type == FileType::FILE_TYPE_REGULAR || type == FileType::FILE_TYPE_DIR) {
					expanded_files.push_back(std::move(file));
				}
			} else {
				// not the last component - add the next directory as "to-be-expanded"
				expand_directories.emplace(fs.JoinPath(current_path, next_component), split_index + 1);
			}
		}
	} else {
		// glob - need to resolve the glob
		if (next_split.IsCrawl()) {
			if (is_last_component) {
				// the crawl is the last component - we are looking for files in this directory
				// any directories we encounter are added to the expand directories
				CrawlDirectoryLevel(fs, current_path, expanded_files, expand_directories, split_index);
			} else {
				// not the last crawl
				// ** also matches the current directory (i.e. dir/**/file.parquet also matches dir/file.parquet)
				expand_directories.emplace(current_path, split_index + 1);
				// now crawl the contents of this directory - but don't add any files we find
				CrawlDirectoryLevel(fs, current_path, nullptr, expand_directories, split_index);
			}
		} else {
			// glob this directory according to the next component
			if (is_last_component) {
				// last component - match files and place them in the result
				GlobFilesInternal(fs, current_path, next_component, false, expanded_files);
			} else {
				// not the last component - match directories and add to expansion list
				std::vector<OpenFileInfo> child_directories;
				GlobFilesInternal(fs, current_path, next_component, true, child_directories);
				for (auto &file : child_directories) {
					expand_directories.emplace(std::move(file.path), split_index + 1);
				}
			}
		}
	}
	return true;
}

} // namespace

std::unique_ptr<MultiFileList> GlobLocalFiles(LocalFileSystem &fs, const std::string &path,
                                              optional_ptr<FileOpener> opener) {
	return std::make_unique<LocalGlobResult>(fs, path, opener);
}

} // namespace duckdb
