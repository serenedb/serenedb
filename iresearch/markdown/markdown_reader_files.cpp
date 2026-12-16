#include "iresearch/markdown/markdown_reader.hpp"
#include "iresearch/markdown/markdown_copy.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/formats/row_input.hpp"
#include "iresearch/function/replacement_scan.hpp"
#include "iresearch/main/error_manager.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <algorithm>

namespace duckdb {

//===--------------------------------------------------------------------===//
// Markdown File Name Recognition
//===--------------------------------------------------------------------===//

//! The final component of a path, i.e. everything after the last separator.
static std::string PathFileName(const std::string &path) {
	auto sep_pos = path.find_last_of("/\\");
	return sep_pos == std::string::npos ? path : path.substr(sep_pos + 1);
}

//! Lowercased extension of a file name ("" when it has none), before a gzip or zstd suffix.
static std::string LowerExtension(const std::string &file_name) {
	// ASCII-only: a path byte >= 0x80 is negative as a signed char, which ::tolower
	// is not defined for.
	auto name = absl::AsciiStrToLower(file_name);
	for (auto &compression : {FileCompressionType::GZIP, FileCompressionType::ZSTD}) {
		if (IsFileCompressed(name, compression)) {
			name.resize(name.size() - CompressionExtensionFromType(compression).size());
			break;
		}
	}
	auto dot_pos = name.find_last_of('.');
	if (dot_pos == std::string::npos) {
		return {};
	}
	return name.substr(dot_pos + 1);
}

static bool IsMarkdownExtension(const std::string &extension) {
	return extension == "md" || extension == "markdown";
}

//! Does this path name a markdown file?
//!
//! Virtual filesystems supplied by other extensions decorate the path with a
//! revision, query or fragment (`git://docs/SCHEMAS.md@HEAD`, `...md?version=2`,
//! `...md#frag`), so the raw suffix is not `.md` even though the file behind it is
//! markdown (issue #31). Two spellings of the file name are therefore accepted:
//! the literal one, and the one with VFS decoration removed. Testing the literal
//! name first means this check can only ever accept more than the plain suffix
//! test did -- a local file that genuinely contains '@', '?' or '#' in its name,
//! such as `my@file.md`, is still matched on its literal name and is never newly
//! rejected.
static bool IsMarkdownFileName(const std::string &path) {
	// 1. The literal file name.
	if (IsMarkdownExtension(LowerExtension(PathFileName(path)))) {
		return true;
	}

	// 2. The same name with VFS decoration stripped. A query or fragment terminates
	//    the path (RFC 3986) so it is cut from the whole string, while a '@revision'
	//    suffix is cut from the final component only -- that way the '@' of a URI
	//    authority such as `sftp://user@host/doc.md` is never mistaken for
	//    decoration. Only this recognition test sees the stripped name -- the file is
	//    always opened under the original, fully decorated path.
	auto query_pos = path.find_first_of("?#");
	auto undecorated = PathFileName(query_pos == std::string::npos ? path : path.substr(0, query_pos));
	auto revision_pos = undecorated.find_last_of('@');
	if (revision_pos != std::string::npos) {
		undecorated = undecorated.substr(0, revision_pos);
	}
	return IsMarkdownExtension(LowerExtension(undecorated));
}

//===--------------------------------------------------------------------===//
// File Path Resolution
//===--------------------------------------------------------------------===//

static std::string ListedType(const OpenFileInfo &file) {
	std::string type;
	if (file.extended_info) {
		file.extended_info->TryGetOption("type", type);
	}
	return type;
}

std::vector<OpenFileInfo> MarkdownReader::GetFiles(ClientContext &context, const Value &path_value, bool ignore_errors) {
	auto &fs = FileSystem::GetFileSystem(context);
	std::vector<OpenFileInfo> result;

	// Helper lambda to handle individual file paths
	auto addDirectory = [&](const std::string &directory) {
		auto files = GetGlobFiles(context, fs.JoinPath(directory, "*.md"));
		auto markdown_files = GetGlobFiles(context, fs.JoinPath(directory, "*.markdown"));
		files.insert(files.end(), markdown_files.begin(), markdown_files.end());
		absl::c_sort(files);
		result.insert(result.end(), files.begin(), files.end());
	};
	auto processPath = [&](const std::string &markdown_path) {
		// First: check if we're dealing with just a single file that exists
		if (fs.FileExists(markdown_path)) {
			OpenFileInfo file(markdown_path);
			file.extended_info = std::make_shared<ExtendedOpenFileInfo>();
			file.extended_info->options.emplace("type", Value("file"));
			result.push_back(std::move(file));
			return;
		}

		// Second: attempt to use the path as a glob
		auto glob_files = GetGlobFiles(context, markdown_path);
		if (glob_files.size() > 0) {
			result.insert(result.end(), glob_files.begin(), glob_files.end());
			return;
		}

		// Third: if it looks like a directory, try to glob out all of the markdown children
		if (absl::EndsWith(markdown_path, "/")) {
			addDirectory(markdown_path);
			return;
		}

		// Fourth: check if it's a directory (without trailing slash)
		try {
			if (fs.DirectoryExists(markdown_path)) {
				addDirectory(markdown_path);
				return;
			}
		} catch (const irs::SqlException &ex) {
			if (ex.Error().errcode != ERRCODE_FEATURE_NOT_SUPPORTED) {
				throw;
			}
		}

		if (ignore_errors) {
			context.WarnUser(absl::StrCat("Skipped ", markdown_path, ", it does not exist"));
			return;
		} else if (markdown_path.find("://") != std::string::npos && markdown_path.find("file://") != 0) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FILE),
			                ERR_MSG("Remote file does not exist or is not accessible: ", markdown_path));
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FILE),
			                ERR_MSG("File or directory does not exist: ", markdown_path));
		}
	};

	for (auto &file : MultiFileReader::CreateDefault("read_markdown")->ParseFileList(path_value)) {
		if (file.extended_info) {
			result.push_back(std::move(file));
		} else {
			processPath(file.path);
		}
	}

	std::vector<OpenFileInfo> markdown_files;

	for (auto &file : result) {
		file.file_index = optional_idx();
		// Check if the file names a markdown file (tolerating VFS decoration)
		if (!IsMarkdownFileName(file.path)) {
			if (!ignore_errors) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG("File is not a markdown file: ", file.path));
			}
			context.WarnUser(absl::StrCat("Skipped ", file.path, ", it is not a markdown file"));
			continue;
		}
		if (!ListedType(file).empty()) {
			markdown_files.push_back(std::move(file));
			continue;
		}
		try {
			if (fs.FileExists(file.path)) {
				markdown_files.push_back(std::move(file));
			} else if (!ignore_errors) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FILE), ERR_MSG("File does not exist: ", file.path));
			} else {
				context.WarnUser(absl::StrCat("Skipped ", file.path, ", it does not exist"));
			}
		} catch (const irs::SqlException &ex) {
			if (ex.Error().errcode != ERRCODE_FEATURE_NOT_SUPPORTED) {
				throw;
			}
			markdown_files.push_back(std::move(file));
		}
	}
	return markdown_files;
}

//===--------------------------------------------------------------------===//
// Glob File Handling
//===--------------------------------------------------------------------===//

std::vector<OpenFileInfo> MarkdownReader::GetGlobFiles(ClientContext &context, const std::string &pattern) {
	auto &fs = FileSystem::GetFileSystem(context);
	std::vector<OpenFileInfo> result;

	// Don't bother if we can't identify a glob pattern
	try {
		if (!fs.HasGlob(pattern)) {
			return result;
		}
	} catch (const irs::SqlException &ex) {
		if (ex.Error().errcode != ERRCODE_FEATURE_NOT_SUPPORTED) {
			throw;
		}
		return result;
	}

	// Given a glob path, add any file results (ignoring directories)
	bool supports_directory_exists = true;
	try {
		for (auto &file : fs.Glob(pattern)) {
			auto type = ListedType(file);
			if (type.empty() && supports_directory_exists) {
				try {
					type = fs.DirectoryExists(file.path) ? "directory" : "";
				} catch (const irs::SqlException &ex) {
					if (ex.Error().errcode != ERRCODE_FEATURE_NOT_SUPPORTED) {
						throw;
					}
					supports_directory_exists = false;
				}
			}
			if (type != "directory") {
				result.push_back(std::move(file));
			}
		}
	} catch (const irs::SqlException &ex) {
		if (ex.Error().errcode != ERRCODE_FEATURE_NOT_SUPPORTED) {
			throw;
		}
	}
	absl::c_sort(result);
	return result;
}

//===--------------------------------------------------------------------===//
// File Reading
//===--------------------------------------------------------------------===//

MarkdownReader::MarkdownText MarkdownReader::ReadMarkdownFile(ClientContext &context, const std::string &file_path,
                                                              const MarkdownReadOptions &options) {
	auto &fs = FileSystem::GetFileSystem(context);

	auto file_handle = fs.OpenFile(file_path, FileFlags::FILE_FLAGS_READ | FileCompressionType::AUTO_DETECT);
	auto file = ReadWholeFile(context, *file_handle, file_path);
	const idx_t size = file->End().GetIndex();
	file->Want(0, size);
	file->ReadInPlace(0, size);
	auto memory = file->Memory();
	const std::string_view content(memory.data, size);
	if (!Value::StringIsValid(content.data(), content.size())) {
		THROW_SQL_ERROR_FROM_DATA(ErrorManager::InvalidUnicodeError(content, "markdown file"));
	}

	// Normalize content if requested
	if (options.normalize_content && content.find('\r') != std::string_view::npos) {
		auto normalized = std::make_shared<HeldRowBuffer<std::string>>(markdown_utils::NormalizeMarkdown(content));
		const std::string_view text = normalized->held;
		return {std::move(normalized), text};
	}

	return {std::move(memory.buffer), content};
}

//===--------------------------------------------------------------------===//
// Section Processing
//===--------------------------------------------------------------------===//

std::vector<markdown_utils::MarkdownSection>
MarkdownReader::ProcessSections(std::string_view content, const MarkdownReadOptions &options, bool include_content) {
	// Calculate effective max_level based on max_depth
	// max_depth is relative to min_level (depth 1 = only min_level headings)
	int32_t effective_max_level = std::min(options.max_level, options.min_level + options.max_depth - 1);

	return markdown_utils::ParseSections(content, options.min_level, effective_max_level, include_content,
	                                     options.content_mode, options.max_content_length);
}

//===--------------------------------------------------------------------===//
// Replacement Scan Support
//===--------------------------------------------------------------------===//

std::unique_ptr<TableRef> MarkdownReader::ReadMarkdownReplacement(ClientContext &context, ReplacementScanInput &input,
                                                             optional_ptr<ReplacementScanData> data) {
	auto &table_name = input.table_name;
	if (!IsMarkdownFileName(table_name)) {
		return nullptr;
	}
	auto &fs = FileSystem::GetFileSystem(context);
	bool is_glob_pattern = false;
	try {
		is_glob_pattern = fs.HasGlob(table_name);
	} catch (const irs::SqlException &ex) {
		if (ex.Error().errcode != ERRCODE_FEATURE_NOT_SUPPORTED) {
			throw;
		}
	}

	std::vector<std::unique_ptr<ParsedExpression>> children;
	children.push_back(ConstantExpression::FromValue(Value(table_name)));
	auto result = std::make_unique<TableFunctionRef>();
	result->function = std::make_unique<FunctionExpression>("read_markdown", std::move(children));
	if (!is_glob_pattern) {
		result->alias = Identifier(fs.ExtractBaseName(table_name));
	}
	return std::move(result);
}

//===--------------------------------------------------------------------===//
// Copy Support
//===--------------------------------------------------------------------===//

void RegisterMarkdownCopyFunctions(ExtensionLoader &loader) {
	MarkdownCopyFunction::Register(loader);
}

} // namespace duckdb
