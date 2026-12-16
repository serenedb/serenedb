#include "iresearch/httpfs/hffs.hpp"

#include "iresearch/common/exception/http_exception.hpp"
#include "iresearch/common/file_opener.hpp"
#include "iresearch/common/path.hpp"
#include "iresearch/main/secret/secret_manager.hpp"
#include "iresearch/function/scalar/string_common.hpp"

#include <absl/base/attributes.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <string>

namespace duckdb {

static std::string JoinHFPath(std::string_view base, std::string_view path) {
	return Path::FromString(base).Join(Path::FromString(path)).ToString();
}

HuggingFaceFileSystem::~HuggingFaceFileSystem() = default;

static std::string_view ParseNextUrlFromLinkHeader(std::string_view link_header_content ABSL_ATTRIBUTE_LIFETIME_BOUND) {
	for (const auto split : absl::StrSplit(absl::StripSuffix(link_header_content, ","), ',')) {
		const std::vector<std::string_view> split_inner = absl::StrSplit(absl::StripSuffix(split, ";"), ';');
		if (split_inner.size() != 2) {
			throw IOException("Unexpected link header for huggingface pagination: %s", link_header_content);
		}

		if (absl::StripAsciiWhitespace(split_inner[1]) == "rel=\"next\"") {
			const auto link = absl::StripAsciiWhitespace(split_inner[0]);

			if (!link.starts_with('<') || !link.ends_with('>')) {
				throw IOException("Unexpected link header for huggingface pagination: %s", link_header_content);
			}

			return link.substr(1, link.size() - 2);
		}
	}

	throw IOException("Failed to parse Link header for paginated response, pagination support");
}

HFFileHandle::~HFFileHandle() = default;

std::string HuggingFaceFileSystem::ListHFRequest(const ParsedHFUrl &url, HTTPRequestSession &session,
                                            std::string &next_page_url) {
	std::string link_header_result;
	auto captured = session.Capture();
	auto session_request = captured.snapshot->CreateRequest();
	auto &http_params = *session_request.params;

	std::string response_body;
	std::string_view fragment_next_page_url = next_page_url;
	if (fragment_next_page_url.starts_with(url.endpoint)) {
		fragment_next_page_url.remove_prefix(url.endpoint.size());
	}
	const std::string_view fragment_separator = fragment_next_page_url.starts_with('/') ? "" : "/";
	GetRequestInfo get_request(
	    absl::StrCat(url.endpoint, fragment_separator, fragment_next_page_url), session_request.headers, http_params,
	    [&](const HTTPResponse &response) {
		    if (static_cast<int>(response.status) >= 400) {
			    throw HTTPFSUtil::GetHTTPStatusError(response, RequestType::GET_REQUEST, "listing", next_page_url);
		    }
		    if (response.HasHeader("Link")) {
			    link_header_result = response.GetHeaderValue("Link");
		    }
		    return true;
	    },
	    [&](const_data_ptr_t data, idx_t data_length) {
		    response_body.append(const_char_ptr_cast(data), data_length);
		    return true;
	    });
	auto res = session.Request(get_request);
	if (res->HasRequestError()) {
		throw IOException(absl::StrCat(res->GetRequestError(), " error for HTTP GET to '", next_page_url, "'"));
	}
	if (res->status != HTTPStatusCode::OK_200) {
		throw HTTPFSUtil::GetHTTPStatusError(*res, RequestType::GET_REQUEST, "listing", next_page_url);
	}

	if (!link_header_result.empty()) {
		next_page_url = ParseNextUrlFromLinkHeader(link_header_result);
	} else {
		next_page_url.clear();
	}

	return response_body;
}

static bool Match(std::vector<std::string_view>::const_iterator key, std::vector<std::string_view>::const_iterator key_end,
                  std::vector<std::string_view>::const_iterator pattern,
                  std::vector<std::string_view>::const_iterator pattern_end) {

	while (key != key_end && pattern != pattern_end) {
		if (*pattern == "**") {
			if (std::next(pattern) == pattern_end) {
				return true;
			}
			while (key != key_end) {
				if (Match(key, key_end, std::next(pattern), pattern_end)) {
					return true;
				}
				key++;
			}
			return false;
		}
		if (!Glob(key->data(), key->length(), pattern->data(), pattern->length())) {
			return false;
		}
		key++;
		pattern++;
	}
	return key == key_end && pattern == pattern_end;
}

struct HFListResultParser {
public:
	enum class EntryType : uint8_t { FILE, DIRECTORY, UNKNOWN };

public:
	HFListResultParser(const std::string &input_p, std::vector<std::string> &files_p, std::vector<std::string> &directories_p)
	    : input(input_p), files(files_p), directories(directories_p) {
	}

public:
	static void Parse(const std::string &input, std::vector<std::string> &files, std::vector<std::string> &directories) {
		HFListResultParser(input, files, directories).ParseEntries();
	}

private:
	void ParseEntries() {
		while (SeekEntry()) {
			ParseEntry();
		}
	}

	bool SeekEntry() {
		position = input.find('{', position);
		if (position == std::string::npos) {
			return false;
		}
		position++;
		return true;
	}

	void ParseEntry() {
		idx_t nested = 0;
		EntryType type = EntryType::UNKNOWN;
		optional_idx path_position;
		std::string path;
		while (position < input.size()) {
			if (input[position] == '}') {
				position++;
				if (nested > 0) {
					nested--;
					continue;
				}
				AppendEntry(type, path_position, path);
				return;
			}
			if (input[position] == '{') {
				nested++;
				position++;
			} else if (Consume("\"type\":\"directory\"")) {
				type = EntryType::DIRECTORY;
			} else if (Consume("\"type\":\"file\"")) {
				type = EntryType::FILE;
			} else if (Consume("\"path\":\"")) {
				path_position = position;
				path = ParseString();
			} else {
				position++;
			}
		}
	}

	bool Consume(std::string_view token) {
		if (input.compare(position, token.size(), token) != 0) {
			return false;
		}
		position += token.size();
		return true;
	}

	std::string ParseString() {
		std::string result;
		while (position < input.size()) {
			if (input[position] == '"') {
				position++;
				return result;
			}
			if (input[position] == '\\' && position + 1 < input.size() &&
			    (input[position + 1] == '"' || input[position + 1] == '\\')) {
				result += input[position + 1];
				position += 2;
				continue;
			}
			result += input[position++];
		}
		return result;
	}

	void AppendEntry(EntryType type, optional_idx path_position, const std::string &path) {
		if (!path_position.IsValid() || type == EntryType::UNKNOWN) {
			throw IOException("Failed to parse list result");
		}
		if (type == EntryType::FILE) {
			files.push_back(absl::StrCat("/", path));
		} else {
			directories.push_back(absl::StrCat("/", path));
		}
	}

private:
	const std::string &input;
	std::vector<std::string> &files;
	std::vector<std::string> &directories;
	idx_t position = 0;
};

void HuggingFaceFileSystem::ParseListResult(const std::string &input, std::vector<std::string> &files, std::vector<std::string> &directories) {
	HFListResultParser::Parse(input, files, directories);
}

// Some valid example Urls:
// - hf://datasets/lhoestq/demo1/default/train/0000.parquet
// - hf://datasets/lhoestq/demo1/default/train/*.parquet
// - hf://datasets/lhoestq/demo1/*/train/file_[abc].parquet
// - hf://datasets/lhoestq/demo1/**/train/*.parquet
// - hf://buckets/my-user/my-bucket/train-00000-of-00002.parquet
// - hf://buckets/my-user/my-bucket/train-*.parquet
std::vector<OpenFileInfo> HuggingFaceFileSystem::Glob(const std::string &path, FileOpener *opener) {
	// Ensure the glob pattern is a valid HF url
	auto parsed_glob_url = HFUrlParse(path);
	auto first_wildcard_pos = parsed_glob_url.path.find_first_of("*[\\");

	if (first_wildcard_pos == std::string::npos) {
		return {path};
	}

	const auto last_path_slash = parsed_glob_url.path.find_last_of('/', first_wildcard_pos);

	FileOpenerInfo info;
	info.file_path = path;
	auto request_session = HTTPRequestSession::Create(opener, info);
	auto captured = request_session->Capture();
	auto http_params = captured.snapshot->Params();
	SetParams(http_params, path, opener);
	request_session->TryPublish(captured.snapshot, std::make_shared<HTTPRequestSnapshot>(http_params));
	ParsedHFUrl curr_hf_path = parsed_glob_url;

	std::vector<std::string> files;
	std::vector<std::string> dirs;
	dirs.push_back(last_path_slash == std::string::npos ? std::string() : parsed_glob_url.path.substr(0, last_path_slash));
	std::string next_page_url;

	// Loop over the paths and paginated responses for each path
	while (true) {
		if (next_page_url.empty() && !dirs.empty()) {
			// Done with previous dir, load the next one
			curr_hf_path.path = std::move(dirs.back());
			dirs.pop_back();
			next_page_url = HuggingFaceFileSystem::GetTreeUrl(curr_hf_path, http_params.hf_max_per_page);
		} else if (next_page_url.empty()) {
			// No more pages to read, also no more dirs
			break;
		}

		auto response_str = ListHFRequest(curr_hf_path, *request_session, next_page_url);
		ParseListResult(response_str, files, dirs);
	}

	const std::vector<std::string_view> pattern_splits = absl::StrSplit(parsed_glob_url.path, '/', absl::SkipEmpty());
	std::vector<OpenFileInfo> result;
	for (const auto &file : files) {

		std::vector<std::string_view> file_splits = absl::StrSplit(file, '/', absl::SkipEmpty());
		if (file_splits.empty()) {
			file_splits.emplace_back(file);
		}
		bool is_match = Match(file_splits.begin(), file_splits.end(), pattern_splits.begin(), pattern_splits.end());

		if (is_match) {
			curr_hf_path.path = file;
			result.push_back(GetHFUrl(curr_hf_path));
		}
	}

	// Prune files using match
	return result;
}

std::unique_ptr<HTTPResponse> HuggingFaceFileSystem::HeadRequest(FileHandle &handle, const std::string &hf_url,
                                                            HTTPHeaders header_map) {
	auto &hf_handle = handle.Cast<HFFileHandle>();
	auto http_url = HuggingFaceFileSystem::GetFileUrl(hf_handle.parsed_url);
	return HTTPFileSystem::HeadRequest(handle, http_url, header_map);
}

std::unique_ptr<HTTPResponse> HuggingFaceFileSystem::GetRequest(FileHandle &handle, std::string s3_url, HTTPHeaders header_map,
                                                           const HTTPReadConfig &read_config,
                                                           CachedFileDownload &download) {
	auto &hf_handle = handle.Cast<HFFileHandle>();
	auto http_url = HuggingFaceFileSystem::GetFileUrl(hf_handle.parsed_url);
	return HTTPFileSystem::GetRequest(handle, http_url, header_map, read_config, download);
}

std::unique_ptr<HTTPResponse> HuggingFaceFileSystem::GetRangeRequest(FileHandle &handle, std::string s3_url,
                                                                HTTPHeaders header_map,
                                                                const HTTPReadConfig &read_config, idx_t file_offset,
                                                                std::span<const FileReadTarget> targets) {
	auto &hf_handle = handle.Cast<HFFileHandle>();
	auto http_url = HuggingFaceFileSystem::GetFileUrl(hf_handle.parsed_url);
	return HTTPFileSystem::GetRangeRequest(handle, http_url, header_map, read_config, file_offset, targets);
}

std::unique_ptr<HTTPFileHandle> HuggingFaceFileSystem::CreateHandle(const OpenFileInfo &file, FileOpenFlags flags,
                                                               optional_ptr<FileOpener> opener) {
	D_ASSERT(flags.Compression() == FileCompressionType::UNCOMPRESSED);

	auto parsed_url = HFUrlParse(file.path);

	FileOpenerInfo info;
	info.file_path = file.path;

	auto request_session = HTTPRequestSession::Create(opener, info);
	auto captured = request_session->Capture();
	auto params = captured.snapshot->Params();
	SetParams(params, file.path, opener);
	request_session->TryPublish(captured.snapshot, std::make_shared<HTTPRequestSnapshot>(params));

	return std::make_unique<HFFileHandle>(*this, std::move(parsed_url), file, flags, std::move(request_session));
}

void HuggingFaceFileSystem::SetParams(HTTPFSParams &params, const std::string &path, optional_ptr<FileOpener> opener) {
	auto secret_manager = FileOpener::TryGetSecretManager(opener);
	auto transaction = FileOpener::TryGetCatalogTransaction(opener);
	if (secret_manager && transaction) {
		auto secret_match = secret_manager->LookupSecret(*transaction, path, "huggingface");

		if (secret_match.HasMatch()) {
			const auto &kv_secret = secret_match.secret_entry->secret->Cast<KeyValueSecret>();
			params.bearer_token = kv_secret.TryGetValue("token", true).ToString();
		}
	}
}

static void ThrowParseError(const std::string &url) {
	throw IOException(
	    "Failed to parse '%s'. Please format url like: 'hf://datasets/my-username/my-dataset/path/to/file.parquet'",
	    url);
}

ParsedHFUrl HuggingFaceFileSystem::HFUrlParse(const std::string &url) {
	ParsedHFUrl result;

	if (!absl::StartsWith(url, "hf://")) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Not an hf url"));
	}

	idx_t last_delim = 5;
	idx_t curr_delim;

	// Parse Repository type
	curr_delim = url.find('/', last_delim);
	if (curr_delim == std::string::npos) {
		ThrowParseError(url);
	}
	result.repo_type = url.substr(last_delim, curr_delim - last_delim);
	if (result.repo_type != "datasets" && result.repo_type != "spaces" && !result.IsBucket()) {
		throw IOException(
		    "Failed to parse: '%s'. Only Hugging Face datasets, spaces, or buckets are supported, so the url should "
		    "start with 'hf://datasets', 'hf://spaces', or 'hf://buckets'",
		    url);
	}

	last_delim = curr_delim;

	// Parse repository and revision
	auto repo_delim = url.find('/', last_delim + 1);
	if (repo_delim == std::string::npos) {
		ThrowParseError(url);
	}

	auto next_at = url.find('@', repo_delim + 1);
	auto next_slash = url.find('/', repo_delim + 1);

	if (next_slash == std::string::npos) {
		ThrowParseError(url);
	}

	if (next_at != std::string::npos && next_at < next_slash) {
		if (result.IsBucket()) {
			throw IOException("Hugging Face buckets do not support revisions: '%s'", url);
		}
		result.repository = url.substr(last_delim + 1, next_at - last_delim - 1);
		result.revision = url.substr(next_at + 1, next_slash - next_at - 1);
	} else {
		result.repository = url.substr(last_delim + 1, next_slash - last_delim - 1);
	}
	if (result.IsBucket()) {
		result.revision.clear();
	}
	last_delim = next_slash;

	// The remainder is the path
	result.path = url.substr(last_delim);

	return result;
}

std::string HuggingFaceFileSystem::GetHFUrl(const ParsedHFUrl &url) {
	if (url.IsBucket() || url.revision == "main") {
		return absl::StrCat("hf://", url.repo_type, "/", url.repository, url.path);
	} else {
		return absl::StrCat("hf://", url.repo_type, "/", url.repository, "@", url.revision, url.path);
	}
}

std::string HuggingFaceFileSystem::GetTreeUrl(const ParsedHFUrl &url, idx_t limit) {
	//! Url format {endpoint}/api/{repo_type}/{repository}/tree/{revision}{encoded_path_in_repo}
	std::string http_url = JoinHFPath(url.endpoint, "api");
	http_url = JoinHFPath(http_url, url.repo_type);
	http_url = JoinHFPath(http_url, url.repository);
	http_url = JoinHFPath(http_url, "tree");
	if (!url.IsBucket()) {
		http_url = JoinHFPath(http_url, url.revision);
	}
	// Bucket /tree defaults to recursive listings; force directory listings for glob traversal.
	const std::string_view limit_key = url.IsBucket() ? "&limit=" : "?limit=";
	absl::StrAppend(&http_url, url.path, url.IsBucket() ? "?recursive=false" : "", limit > 0 ? limit_key : "",
	                limit > 0 ? absl::StrCat(limit) : std::string_view());
	return http_url;
}

std::string HuggingFaceFileSystem::GetFileUrl(const ParsedHFUrl &url) {
	//! Url format {endpoint}/{repo_type}/{repository}/resolve/{revision}{encoded_path_in_repo}
	std::string http_url = JoinHFPath(url.endpoint, url.repo_type);
	http_url = JoinHFPath(http_url, url.repository);
	http_url = JoinHFPath(http_url, "resolve");
	if (!url.IsBucket()) {
		http_url = JoinHFPath(http_url, url.revision);
	}
	http_url += url.path;
	return http_url;
}

} // namespace duckdb
