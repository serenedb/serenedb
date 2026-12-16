#include "iresearch/httpfs/s3/s3_list.hpp"

#include "iresearch/httpfs/s3/s3_settings.hpp"
#include "iresearch/httpfs/s3/s3fs.hpp"

#include "iresearch/common/algorithm.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/multi_file/multi_file_list.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/logging/file_system_logger.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/attributes.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

#include <exception>
#include <span>

namespace duckdb {

enum class S3GlobMatchMode : uint8_t { PREFIX, COMPLETE };

static std::vector<std::string_view> SplitPath(std::string_view path ABSL_ATTRIBUTE_LIFETIME_BOUND) {
	std::vector<std::string_view> result = absl::StrSplit(path, '/', absl::SkipEmpty());
	if (result.empty()) {
		result.push_back(path);
	}
	return result;
}

static bool Match(std::vector<std::string_view>::const_iterator key, std::vector<std::string_view>::const_iterator key_end,
                  std::vector<std::string_view>::const_iterator pattern,
                  std::vector<std::string_view>::const_iterator pattern_end, S3GlobMatchMode mode) {

	if (key == key_end && mode == S3GlobMatchMode::PREFIX) {
		return true;
	}

	while (key != key_end && pattern != pattern_end) {
		if (*pattern == "**") {
			if (std::next(pattern) == pattern_end) {
				return true;
			}
			pattern++;
			while (key != key_end) {
				if (Match(key, key_end, pattern, pattern_end, mode)) {
					return true;
				}
				key++;
			}
			if (mode == S3GlobMatchMode::PREFIX) {
				return true;
			}
			return false;
		}
		if (!Glob(key->data(), key->length(), pattern->data(), pattern->length())) {
			return false;
		}
		key++;
		pattern++;
	}
	if (pattern != pattern_end && mode == S3GlobMatchMode::PREFIX) {
		return true;
	}
	return key == key_end && pattern == pattern_end;
}

enum GlobType { HIERARCHICAL, LISTING, UNKNOWN };

struct S3GlobResult : public LazyMultiFileList {
public:
	S3GlobResult(S3FileSystem &fs_p, const std::string &path, optional_ptr<FileOpener> opener);

protected:
	bool ExpandNextPath() const override;

private:
	struct PrefixResult {
		S3ListObjectsV2Result response;
		std::exception_ptr error;
	};
	struct Prefix {
		std::string continuation_token;
		std::optional<PrefixResult> result;
		//! A throttled prefix is re-issued once, alone, before its failure is reported.
		bool reissued = false;
	};
	struct Entry {
		OpenFileInfo file;
		std::unique_ptr<Prefix> prefix;
	};
	class ListPrefixTask;

	idx_t GetConcurrency() const;
	void PrefetchPrefixes(idx_t limit) const;
	void AdaptListWindow(const std::vector<PrefixResult> &results) const;
	static bool IsThrottledError(const std::exception_ptr &error);
	void ScanPrefix() const;
	S3ListObjectsV2Result ListPrefix(const Entry &entry) const;
	S3ListObjectsV2Result Request(const std::string &path, const std::string &continuation_token, S3ListMode mode,
	                              optional_ptr<const std::string> prefix = nullptr) const;
	void AppendPage(const S3ListObjectsV2Result &response) const;
	void ScanTopLevel() const;
	bool ShouldInvestigateRecursiveGlob() const;
	void SelectGlobType(S3ListObjectsV2Result &response, std::string &continuation_token) const;
	bool ContainsDenseDirectories(const std::vector<OpenFileInfo> &s3_keys) const;
	void AppendMatchingFiles(std::vector<OpenFileInfo> &s3_keys) const;

private:
	S3FileSystem &fs;
	std::string glob_pattern;
	optional_ptr<FileOpener> opener;
	mutable bool finished = false;
	std::shared_ptr<HTTPRequestSession> request_session;
	std::string shared_path;
	std::optional<ParsedS3Url> parsed_s3_url;
	mutable std::string main_continuation_token;
	mutable std::vector<Entry> entries;
	mutable idx_t prefetched_count = 0;
	idx_t max_list_concurrency = S3Settings::DEFAULT_LIST_CONCURRENCY;
	//! Additive-increase/multiplicative-decrease bound on concurrent prefix listings, driven by throttling.
	mutable idx_t list_window = 0;
	mutable GlobType glob_type {UNKNOWN};
};

class S3GlobResult::ListPrefixTask : public BaseExecutorTask {
public:
	ListPrefixTask(TaskExecutor &executor, const S3GlobResult &glob_p, const Entry &entry_p, PrefixResult &result_p)
	    : BaseExecutorTask(executor), glob(glob_p), entry(entry_p), result(result_p) {
	}

	void ExecuteTask() override {
		try {
			result.response = glob.ListPrefix(entry);
		} catch (...) {
			// Report prefetched failures when their prefix is consumed.
			result.error = std::current_exception();
		}
	}

private:
	const S3GlobResult &glob;
	const Entry &entry;
	PrefixResult &result;
};

S3GlobResult::S3GlobResult(S3FileSystem &fs_p, const std::string &glob_pattern_p, optional_ptr<FileOpener> opener)
    : LazyMultiFileList(FileOpener::TryGetClientContext(opener)), fs(fs_p), glob_pattern(glob_pattern_p),
      opener(opener) {
	if (!opener) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Cannot S3 Glob without FileOpener"));
	}
	Value list_concurrency;
	if (FileOpener::TryGetCurrentSetting(opener, "s3_list_concurrency", list_concurrency)) {
		max_list_concurrency = MaxValue<idx_t>(list_concurrency.GetValue<idx_t>(), 1);
	}
	FileOpenerInfo info = {glob_pattern};

	// Trim any query parameters from the string
	auto s3_auth_params = S3AuthResolver::Resolve(opener, info);

	// In url compatibility mode, we ignore globs allowing users to query files with the glob chars
	if (s3_auth_params.GetURLParams().compatibility_mode) {
		expanded_files.emplace_back(glob_pattern);
		finished = true;
		return;
	}

	parsed_s3_url = S3Url::Parse(glob_pattern, s3_auth_params);
	auto parsed_glob_url = S3Url::GetDisplayUrl(glob_pattern, s3_auth_params);

	// AWS matches on prefix, not glob pattern, so we take a substring until the first wildcard char for the aws calls
	auto first_wildcard_pos = parsed_glob_url.find_first_of("*[\\");
	if (first_wildcard_pos == std::string::npos) {
		expanded_files.emplace_back(glob_pattern);
		finished = true;
		return;
	}
	if (parsed_s3_url->GetObjectVersion().IsSet()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("The ",
		                        S3Provider::GetVersionParameterName(parsed_s3_url->GetObjectVersion().GetType()),
		                        " parameter cannot be used with glob patterns"));
	}

	shared_path = parsed_glob_url.substr(0, first_wildcard_pos);

	request_session = S3RequestExecutor::CreateSession(opener, glob_pattern, s3_auth_params);
}

bool S3GlobResult::ExpandNextPath() const {
	if (finished) {
		return false;
	}

	if (entries.empty()) {
		ScanTopLevel();
	} else if (entries.back().prefix) {
		ScanPrefix();
	}

	std::vector<OpenFileInfo> s3_keys;
	while (!entries.empty() && !entries.back().prefix) {
		s3_keys.push_back(std::move(entries.back().file));
		entries.pop_back();
	}
	if (main_continuation_token.empty() && entries.empty()) {
		finished = true;
	}
	AppendMatchingFiles(s3_keys);
	return true;
}

S3ListObjectsV2Result S3GlobResult::Request(const std::string &path, const std::string &continuation_token, S3ListMode mode,
                                            optional_ptr<const std::string> prefix) const {
	if (context && context->IsInterrupted()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_QUERY_CANCELED), ERR_MSG("canceling statement due to user request"));
	}
	return AWSListObjectV2::Request(fs.GetEncryptionUtil(), *request_session, path, continuation_token, mode, {},
	                                prefix);
}

S3ListObjectsV2Result S3GlobResult::ListPrefix(const Entry &entry) const {
	auto path = absl::StrCat(parsed_s3_url->GetPrefix(), parsed_s3_url->GetBucket(), "/");
	return Request(path, entry.prefix->continuation_token, S3ListMode::HIERARCHICAL, &entry.file.path);
}

void S3GlobResult::AppendPage(const S3ListObjectsV2Result &response) const {
	const auto start = entries.size();
	std::vector<OpenFileInfo> files;
	AWSListObjectV2::AppendFileList(response, files);
	for (auto &file : files) {
		entries.push_back({std::move(file), nullptr});
	}
	const auto pattern_splits = SplitPath(parsed_s3_url->GetKey());
	for (const auto &prefix : response.common_prefixes) {
		auto path = S3Url::Decode(prefix);
		const auto key_splits = SplitPath(path);
		if (Match(key_splits.begin(), key_splits.end(), pattern_splits.begin(), pattern_splits.end(),
		          S3GlobMatchMode::PREFIX)) {
			entries.push_back({OpenFileInfo(std::move(path)), std::make_unique<Prefix>()});
		}
	}
	// Merge files and prefixes by decoded key before descending into subdirectories.
	absl::c_sort(std::span {entries}.subspan(start),
	             [](const Entry &left, const Entry &right) { return left.file.path > right.file.path; });
}

idx_t S3GlobResult::GetConcurrency() const {
	auto client_context = context;
	const auto threads = client_context ? TaskScheduler::QueryAsyncThreads(*client_context) + 1 : 1;
	return MinValue<idx_t>(threads, max_list_concurrency);
}

bool S3GlobResult::IsThrottledError(const std::exception_ptr &error) {
	try {
		std::rethrow_exception(error);
	} catch (std::exception &ex) {
		return S3RequestUtil::IsThrottledError(ErrorData(ex));
	} catch (...) {
		return false;
	}
}

void S3GlobResult::AdaptListWindow(const std::vector<PrefixResult> &results) const {
	bool throttled = false;
	for (const auto &result : results) {
		throttled |= result.error ? IsThrottledError(result.error) : result.response.throttled_retries > 0;
	}
	const auto previous_window = list_window;
	if (throttled) {
		list_window = MaxValue<idx_t>(list_window / 2, 1);
	} else {
		list_window = MinValue<idx_t>(list_window + 1, GetConcurrency());
	}
	if (list_window < previous_window && context) {
		DUCKDB_LOG_WARNING(*context,
		                   "S3 throttled listing requests for glob \"%s\" - reducing concurrent list requests from "
		                   "%llu to %llu",
		                   glob_pattern, static_cast<unsigned long long>(previous_window),
		                   static_cast<unsigned long long>(list_window));
	}
}

void S3GlobResult::PrefetchPrefixes(idx_t limit) const {
	if (list_window == 0) {
		list_window = GetConcurrency();
	}
	const auto window = MinValue<idx_t>(list_window, limit);
	const auto available = window > prefetched_count ? window - prefetched_count : 1;
	std::vector<idx_t> pending;
	for (idx_t i = entries.size(); i > 0 && pending.size() < available; --i) {
		const auto &prefix = entries[i - 1].prefix;
		if (prefix && !prefix->result) {
			pending.push_back(i - 1);
		}
	}
	const auto count = pending.size();
	D_ASSERT(count > 0);
	std::vector<PrefixResult> results(count);
	if (count == 1) {
		results[0].response = ListPrefix(entries[pending[0]]);
	} else {
		auto client_context = context;
		TaskExecutor executor(*client_context, TaskSchedulerType::ASYNC);
		for (idx_t i = 0; i < count; i++) {
			executor.ScheduleTask(std::make_unique<ListPrefixTask>(executor, *this, entries[pending[i]], results[i]));
		}
		executor.WorkOnTasks();
	}
	AdaptListWindow(results);
	for (idx_t i = 0; i < count; i++) {
		entries[pending[i]].prefix->result = std::move(results[i]);
	}
	prefetched_count += count;
}

void S3GlobResult::ScanPrefix() const {
	auto &prefix = *entries.back().prefix;
	if (!prefix.result) {
		PrefetchPrefixes(GetConcurrency());
	}
	if (prefix.result->error && !prefix.reissued && IsThrottledError(prefix.result->error)) {
		// The request exhausted its retry budget while competing with the rest of its wave.
		// Give it one sequential attempt with a fresh budget before failing the glob.
		prefix.reissued = true;
		prefix.result.reset();
		D_ASSERT(prefetched_count > 0);
		--prefetched_count;
		PrefetchPrefixes(1);
	}
	if (prefix.result->error) {
		std::rethrow_exception(prefix.result->error);
	}
	auto entry = std::move(entries.back());
	entries.pop_back();
	D_ASSERT(prefetched_count > 0);
	--prefetched_count;
	auto response = std::move(entry.prefix->result->response);
	if (!response.continuation_token.empty()) {
		entry.prefix->continuation_token = std::move(response.continuation_token);
		entry.prefix->result.reset();
		entries.push_back(std::move(entry));
	}
	AppendPage(response);
}

void S3GlobResult::ScanTopLevel() const {
	if (!entries.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Cannot perform a top-level S3 list request with pending entries"));
	}
	const auto list_mode = glob_type == GlobType::HIERARCHICAL ? S3ListMode::HIERARCHICAL : S3ListMode::FLAT;
	auto response = Request(shared_path, main_continuation_token, list_mode);
	auto continuation_token = response.continuation_token;
	if (ShouldInvestigateRecursiveGlob() && !continuation_token.empty()) {
		SelectGlobType(response, continuation_token);
	}
	main_continuation_token = continuation_token;
	AppendPage(response);
}

bool S3GlobResult::ShouldInvestigateRecursiveGlob() const {
	if (glob_type != GlobType::UNKNOWN) {
		return false;
	}
	Value value;
	if (!FileOpener::TryGetCurrentSetting(opener, "s3_allow_recursive_globbing", value)) {
		return true;
	}
	return value.GetValue<bool>();
}

void S3GlobResult::SelectGlobType(S3ListObjectsV2Result &response, std::string &continuation_token) const {
	std::vector<OpenFileInfo> s3_keys;
	AWSListObjectV2::AppendFileList(response, s3_keys);
	if (!ContainsDenseDirectories(s3_keys)) {
		glob_type = GlobType::LISTING;
		return;
	}
	response = Request(shared_path, main_continuation_token, S3ListMode::HIERARCHICAL);
	continuation_token = response.continuation_token;
	glob_type = GlobType::HIERARCHICAL;
}

bool S3GlobResult::ContainsDenseDirectories(const std::vector<OpenFileInfo> &s3_keys) const {
	irs::containers::FlatHashSet<std::string_view> directories;
	for (const auto &s3_key : s3_keys) {
		auto slash = s3_key.path.find_last_of('/');
		directories.insert(slash == std::string::npos ? std::string_view {}
		                                         : std::string_view {s3_key.path}.substr(0, slash + 1));
	}
	if (directories.size() * 100 < s3_keys.size()) {
		return true;
	}
	return !s3_keys.empty() && directories.size() * 1000 <= s3_keys.size() * GetConcurrency();
}

void S3GlobResult::AppendMatchingFiles(std::vector<OpenFileInfo> &s3_keys) const {
	const auto pattern_splits = SplitPath(parsed_s3_url->GetKey());
	for (auto &s3_key : s3_keys) {
		const auto key_splits = SplitPath(s3_key.path);
		if (Match(key_splits.begin(), key_splits.end(), pattern_splits.begin(), pattern_splits.end(),
		          S3GlobMatchMode::COMPLETE)) {
			const auto &query_string = parsed_s3_url->GetQueryString();
			s3_key.path = absl::StrCat(parsed_s3_url->GetPrefix(), parsed_s3_url->GetBucket(), "/", s3_key.path,
			                           query_string.empty() ? "" : "?", query_string);
			auto captured = request_session->Capture();
			auto &snapshot = captured.snapshot->Cast<S3RequestSnapshot>();
			if (snapshot.region_redirected) {
				D_ASSERT(!snapshot.auth_params.GetCredentials().region.empty());
				s3_key.extended_info->options["s3_region"] = snapshot.auth_params.GetCredentials().region;
			}
			expanded_files.push_back(std::move(s3_key));
		}
	}
}

std::unique_ptr<MultiFileList> S3FileSystem::GlobFilesExtended(const std::string &path, const FileGlobInput &input,
                                                          optional_ptr<FileOpener> opener) {
	return std::make_unique<S3GlobResult>(*this, path, opener);
}

bool S3FileSystem::ListFilesExtended(const std::string &directory, const std::function<void(OpenFileInfo &info)> &callback,
                                     optional_ptr<FileOpener> opener, const ListFilesOptions &options) {
	return ListDirectory(directory, callback, opener, options, false);
}

bool S3FileSystem::ListDirectory(const std::string &directory, const std::function<void(OpenFileInfo &info)> &callback,
                                 optional_ptr<FileOpener> opener, const ListFilesOptions &options, bool markers) {
	const auto mode = options.recursive ? S3ListMode::FLAT : S3ListMode::HIERARCHICAL;
	auto path = GetDirectoryPath(directory);
	auto sep = PathSeparator(path);
	FileOpenerInfo info = {path};
	auto auth_params = S3AuthResolver::Resolve(opener, info);
	const auto prefix = S3Url::Parse(path, auth_params).GetKey();
	auto session = S3RequestExecutor::CreateSession(opener, path, auth_params);
	auto context = FileOpener::TryGetClientContext(opener);
	auto child_name = [&](const std::string &key) {
		if (!absl::StartsWith(key, prefix)) {
			throw IOException("Malformed S3 list response for \"%s\": \"%s\" is not below it", directory, key);
		}
		return key.substr(prefix.size());
	};

	bool listed = false;
	std::string continuation_token;
	do {
		if (context && context->IsInterrupted()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_QUERY_CANCELED), ERR_MSG("canceling statement due to user request"));
		}
		auto response = AWSListObjectV2::Request(GetEncryptionUtil(), *session, path, continuation_token, mode);
		std::vector<OpenFileInfo> files;
		AWSListObjectV2::AppendFileList(response, files, markers);
		auto captured = session->Capture();
		auto &snapshot = captured.snapshot->Cast<S3RequestSnapshot>();
		for (auto &file : files) {
			file.path = child_name(file.path);
			if (snapshot.region_redirected) {
				file.extended_info->options["s3_region"] = snapshot.auth_params.GetCredentials().region;
			}
			listed = true;
			callback(file);
		}
		for (const auto &common_prefix : response.common_prefixes) {
			OpenFileInfo subdirectory(child_name(S3Url::Decode(common_prefix)));
			StringUtil::RTrim(subdirectory.path, sep);
			if (subdirectory.path.empty()) {
				continue;
			}
			subdirectory.extended_info = std::make_shared<ExtendedOpenFileInfo>();
			subdirectory.extended_info->directory = true;
			listed = true;
			callback(subdirectory);
		}
		continuation_token = std::move(response.continuation_token);
	} while (!continuation_token.empty());
	return listed;
}

struct S3ListRequest {
	static S3ListObjectsV2Result Finish(const S3RequestContext &request_context, std::unique_ptr<HTTPResponse> response,
	                                    std::optional<S3ListObjectsV2Result> result) {
		if (response->HasRequestError() || response->status != HTTPStatusCode::OK_200) {
			auto display_url = request_context.display_url;
			StringUtil::RTrim(display_url, "/");
			if (response->HasRequestError()) {
				throw IOException("%s error for HTTP GET to '%s'", response->GetRequestError(), display_url);
			}
			throw S3RequestUtil::GetRequestError(request_context, *response);
		}
		if (!result) {
			throw IOException("Malformed S3 list response for \"%s\"", request_context.display_url);
		}
		result->throttled_retries = request_context.throttled_retries;
		return std::move(*result);
	}

	static S3RequestQuery BuildQuery(const std::string &prefix, const std::string &continuation_token, S3ListMode mode,
	                                 optional_idx max_keys) {
		std::vector<std::pair<std::string, std::string>> request_params;
		if (!continuation_token.empty()) {
			request_params.emplace_back("continuation-token", continuation_token);
		}
		if (mode == S3ListMode::HIERARCHICAL) {
			request_params.emplace_back("delimiter", "/");
		}
		request_params.emplace_back("encoding-type", "url");
		request_params.emplace_back("list-type", "2");
		if (max_keys.IsValid()) {
			request_params.emplace_back("max-keys", absl::StrCat(max_keys.GetIndex()));
		}
		request_params.emplace_back("prefix", prefix);
		return S3RequestQuery(std::move(request_params));
	}
};

S3ListObjectsV2Result AWSListObjectV2::Request(EncryptionUtil &encryption_util, HTTPRequestSession &session,
                                               const std::string &path, const std::string &continuation_token, S3ListMode mode,
                                               optional_idx max_keys, optional_ptr<const std::string> prefix) {
	std::optional<S3ListObjectsV2Result> parsed_result;
	auto request_result = S3RequestExecutor::RunSession(
	    encryption_util, session,
	    S3RequestSpec {path, S3RequestOperation::LIST_OBJECTS,
	                   [&](const ParsedS3Url &parsed_url) {
		                   return S3ListRequest::BuildQuery(prefix ? *prefix : parsed_url.GetKey(), continuation_token,
		                                                    mode, max_keys);
	                   },
	                   "", "", ""},
	    [&](S3RequestData &request_data) {
		    auto &params = request_data.http_params->Cast<HTTPFSParams>();
		    GetRequestInfo get_request(request_data.http_url, request_data.headers, params, nullptr, nullptr);
		    return S3RequestExecutor::SendSessionRequest(session, request_data, get_request);
	    },
	    [&](const S3RequestData &request_data, const std::string &previous_region, const std::string &correct_region) {
		    auto &params = request_data.http_params->Cast<HTTPFSParams>();
		    DUCKDB_LOG_WARNING(
		        params.logger,
		        "Ran S3 glob \"%s\" from incorrect region \"%s\" - retrying with updated region \"%s\".\n"
		        "Consider setting the S3 region to this explicitly to avoid extra round-trips.",
		        request_data.display_url, previous_region, correct_region);
	    },
	    [&](const S3RequestData &, const HTTPResponse &response) {
		    parsed_result.reset();
		    if (response.HasRequestError() || response.status != HTTPStatusCode::OK_200) {
			    return S3ReceivedResponseAction::ACCEPT;
		    }
		    S3ListObjectsV2Result attempt_result;
		    if (!S3XMLResponseParser::TryParseListObjectsV2(response.body, attempt_result)) {
			    return S3ReceivedResponseAction::RETRY_FRESH_CONNECTION;
		    }
		    parsed_result = std::move(attempt_result);
		    return S3ReceivedResponseAction::ACCEPT;
	    });
	return S3ListRequest::Finish(request_result.context, std::move(request_result.response), std::move(parsed_result));
}

void AWSListObjectV2::AppendFileList(const S3ListObjectsV2Result &response, std::vector<OpenFileInfo> &result,
                                     bool markers) {
	for (const auto &object : response.objects) {
		try {
			auto parsed_path = S3Url::Decode(object.key);
			if (!markers && parsed_path.back() == '/') {
				continue;
			}
			OpenFileInfo result_file(parsed_path);
			auto extra_info = std::make_shared<ExtendedOpenFileInfo>();
			extra_info->directory = parsed_path.back() == '/';
			if (!object.last_modified.empty()) {
				extra_info->last_modified =
				    TimestampValue::Get(Value(object.last_modified).DefaultCastAs(LogicalType::TIMESTAMP));
			}
			if (!object.etag.empty()) {
				extra_info->etag = object.etag;
			}
			if (!object.size.empty()) {
				extra_info->file_size = UBigIntValue::Get(Value(object.size).DefaultCastAs(LogicalType::UBIGINT));
			}
			result_file.extended_info = std::move(extra_info);
			result.push_back(std::move(result_file));
		} catch (const irs::SqlException &exception) {
			if (!Exception::IsExecutionError(exception.Error().errcode)) {
				throw;
			}
			throw IOException("Malformed S3 list response for key \"%s\": %s", object.key, exception.what());
		}
	}
}

} // namespace duckdb
