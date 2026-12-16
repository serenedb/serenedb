#include "iresearch/httpfs/http/httpfs.hpp"

#include "iresearch/common/exception/http_exception.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/types/time.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <fast_float/fast_float.h>

namespace duckdb {

constexpr fast_float::parse_options STRTO_SYNTAX {fast_float::chars_format::allow_leading_plus |
                                                  fast_float::chars_format::skip_white_space};

static std::string StripETagQuotes(const std::string &etag) {
	if (etag.size() >= 2 && etag.front() == '"' && etag.back() == '"') {
		return etag.substr(1, etag.size() - 2);
	}
	return etag;
}

static void ApplyReadCondition(HTTPHeaders &headers, const HTTPReadConfig &read_config) {
	if (read_config.condition.type == HTTPReadConditionType::ETAG) {
		headers["If-Match"] = read_config.condition.value;
	}
}

static HTTPHeaders RemoveRangeHeader(const HTTPHeaders &headers) {
	HTTPHeaders result;
	for (const auto &header : headers) {
		if (!absl::EqualsIgnoreCase(header.first, "Range")) {
			result[header.first] = header.second;
		}
	}
	return result;
}

static HTTPHeaders PrepareFullGetHeaders(const HTTPHeaders &headers, const HTTPReadConfig &read_config) {
	auto result = RemoveRangeHeader(headers);
	ApplyReadCondition(result, read_config);
	return result;
}

std::unique_ptr<HTTPResponse> HTTPFileSystem::RunHeadRequest(const std::string &url, const HTTPHeaders &header_map,
                                                        HTTPFSParams &http_params,
                                                        const HTTPSendCallback &send_request) {
	auto request_headers = RemoveRangeHeader(header_map);
	http_params.extra_headers.erase("Range");
	HeadRequestInfo head_request(url, request_headers, http_params);
	return send_request(head_request);
}

std::unique_ptr<HTTPResponse> HTTPFileSystem::RunDeleteRequest(const std::string &url, const HTTPHeaders &header_map,
                                                          HTTPFSParams &http_params,
                                                          const HTTPSendCallback &send_request) {
	DeleteRequestInfo delete_request(url, header_map, http_params);
	return send_request(delete_request);
}

std::unique_ptr<HTTPResponse> HTTPFileSystem::RunPostRequest(const std::string &url, const HTTPHeaders &header_map,
                                                        HTTPFSParams &http_params, std::string &buffer_out,
                                                        const_data_ptr_t buffer_in, idx_t buffer_in_len,
                                                        const HTTPSendCallback &send_request) {
	PostRequestInfo post_request(url, header_map, http_params, buffer_in, buffer_in_len);
	auto result = send_request(post_request);
	buffer_out = std::move(post_request.buffer_out);
	return result;
}

std::unique_ptr<HTTPResponse> HTTPFileSystem::RunPutRequest(const std::string &url, const HTTPHeaders &header_map,
                                                       HTTPFSParams &http_params, std::span<const HTTPBodyPiece> body,
                                                       const std::string &content_type,
                                                       const HTTPSendCallback &send_request) {
	PutRequestInfo put_request(url, header_map, http_params, body, content_type);
	return send_request(put_request);
}

std::unique_ptr<HTTPResponse> HTTPFileSystem::RunGetRequest(HTTPFileHandle &hfh, const std::string &url,
                                                       const HTTPHeaders &header_map, HTTPFSParams &http_params,
                                                       const HTTPReadConfig &read_config, CachedFileDownload &download,
                                                       const HTTPErrorCallback &get_error,
                                                       const HTTPSendCallback &send_request) {
	auto request_headers = PrepareFullGetHeaders(header_map, read_config);
	http_params.extra_headers.erase("Range");
	const auto request_time = Timestamp::GetCurrentTimestamp();
	GetRequestInfo get_request(
	    url, request_headers, http_params,
	    [&](const HTTPResponse &response) {
		    if (response.status == HTTPStatusCode::PreconditionFailed_412 &&
		        read_config.condition.type != HTTPReadConditionType::NONE) {
			    return false;
		    }
		    if (response.status == HTTPStatusCode::NotFound_404 && !hfh.initialized &&
		        hfh.flags.ReturnNullIfNotExists()) {
			    // Let FullDownload report the missing file while opening
			    return false;
		    }
		    if (static_cast<int>(response.status) >= 400) {
			    throw get_error(response);
		    }
		    if (static_cast<int>(response.status) < 300) {
			    ValidateResponseVersion(hfh, read_config, response);
			    hfh.ApplyCachePolicy(response, request_time, Timestamp::GetCurrentTimestamp());
		    }
		    download.Reset();
		    optional_idx content_length;
		    if (response.HasHeader("Content-Length")) {
			    const auto &value = response.GetHeaderValue("Content-Length");
			    idx_t length = 0;
			    // Grow the buffer incrementally when Content-Length is not numeric.
			    if (fast_float::from_chars_advanced(value.data(), value.data() + value.size(), length, STRTO_SYNTAX).ec ==
			            std::errc {} &&
			        length != DConstants::INVALID_INDEX) {
				    content_length = length;
			    }
		    }
		    if (content_length.IsValid() && content_length.GetIndex() > 0) {
			    download.Reserve(content_length.GetIndex());
		    }
		    return true;
	    },
	    [&](const_data_ptr_t data, idx_t data_length) {
		    download.Append(data, data_length);
		    return true;
	    });

	return send_request(get_request);
}

static void SetRangeRequestNotSupported(HTTPResponse &response) {
	try {
		RangeRequestNotSupportedException::Throw();
	} catch (HTTPException &ex) {
		response.request_error = ex.what();
		response.success = false;
	}
}

struct HTTPRangeRequestContext {
public:
	HTTPRangeRequestContext(HTTPFileHandle &handle_p, const HTTPReadConfig &read_config_p, std::string url_p,
	                        std::string range_expression_p, std::span<const FileReadTarget> targets,
	                        RangeRequestState::Guard range_request_p,
	                        std::function<HTTPException(const HTTPResponse &)> get_error_p,
	                        std::function<void(const HTTPResponse &)> validate_response_p)
	    : handle(handle_p), read_config(read_config_p), url(std::move(url_p)),
	      range_expression(std::move(range_expression_p)), writer(targets, read_config_p.progress),
	      range_request(std::move(range_request_p)), get_error(std::move(get_error_p)),
	      validate_response(std::move(validate_response_p)) {
		for (auto &target : targets) {
			buffer_out = buffer_out || target.data;
		}
	}

public:
	bool HandleResponse(const HTTPResponse &response) {
		writer.Reset();
		if (response.status == HTTPStatusCode::PreconditionFailed_412 &&
		    read_config.condition.type != HTTPReadConditionType::NONE) {
			return false;
		}
		if (static_cast<int>(response.status) >= 400) {
			throw get_error(response);
		}
		if (static_cast<int>(response.status) >= 300) {
			return true;
		}

		validate_response(response);
		if (!ValidateContentLength(response)) {
			return false;
		}
		if (response.status == HTTPStatusCode::PartialContent_206) {
			range_request.MarkSupported();
			writer.Publish();
		}
		return true;
	}

	bool HandleContent(const_data_ptr_t data, idx_t data_length) {
		if (buffer_out && !writer.Write(data, data_length)) {
			throw HTTPException("Server sent back more data than expected, `SET force_download=true` might "
			                    "help in this case");
		}
		return true;
	}

	std::unique_ptr<HTTPResponse> Finalize(std::unique_ptr<HTTPResponse> response, const GetRequestInfo &request) {
		if (range_request_not_supported) {
			D_ASSERT(response);
			SetRangeRequestNotSupported(*response);
			return response;
		}
		ValidateReadLength(response);
		if (IsSuccessfulResponse(response)) {
			range_request.MarkSupported();
			RecordNetworkSample(request);
		}
		return response;
	}

private:
	bool ValidateContentLength(const HTTPResponse &response) {
		if (!response.HasHeader("Content-Length")) {
			return true;
		}
		const auto &value = response.GetHeaderValue("Content-Length");
		idx_t content_length = 0;
		if (fast_float::from_chars_advanced(value.data(), value.data() + value.size(), content_length, STRTO_SYNTAX)
		        .ec != std::errc {}) {
			// A malformed Content-Length cannot be used to validate range support.
			return true;
		}
		if (content_length == writer.Capacity()) {
			return true;
		}
		range_request_not_supported = true;
		range_request.MarkNotSupported();
		return false;
	}

	void ValidateReadLength(const std::unique_ptr<HTTPResponse> &response) const {
		if (!response || response->HasRequestError() || !response->Success() || !buffer_out ||
		    writer.Written() == writer.Capacity()) {
			return;
		}
		throw IOException("Short read for HTTP GET to '%s': requested range %s (%llu bytes), but received %llu bytes",
		                  url, range_expression, static_cast<uint64_t>(writer.Capacity()),
		                  static_cast<uint64_t>(writer.Written()));
	}

	static bool IsSuccessfulResponse(const std::unique_ptr<HTTPResponse> &response) {
		return response && (response->Success() || response->status == HTTPStatusCode::PartialContent_206 ||
		                    response->status == HTTPStatusCode::Accepted_202);
	}

	void RecordNetworkSample(const GetRequestInfo &request) {
		const auto elapsed_nanos =
		    TimePoint::ElapsedNanos(request.request_monotonic_start, request.request_monotonic_end);
		const double total_seconds = elapsed_nanos > 0 ? static_cast<double>(elapsed_nanos) / 1e9 : 0;
		const idx_t bytes = request.bytes_received != 0 ? request.bytes_received : writer.Capacity();
		handle.RecordNetworkSample(total_seconds, bytes, request.have_time_to_fst_byte, request.time_to_fst_byte_sec);
	}

private:
	HTTPFileHandle &handle;
	const HTTPReadConfig &read_config;
	const std::string url;
	const std::string range_expression;
	//! Whether any target takes the bytes it covers rather than skipping them
	bool buffer_out = false;
	FileReadTargetWriter writer;
	RangeRequestState::Guard range_request;
	std::function<HTTPException(const HTTPResponse &)> get_error;
	std::function<void(const HTTPResponse &)> validate_response;
	bool range_request_not_supported = false;
};

std::unique_ptr<HTTPResponse> HTTPFileSystem::RunGetRangeRequest(HTTPFileHandle &hfh, const std::string &url,
                                                            const HTTPHeaders &header_map, HTTPFSParams &http_params,
                                                            const HTTPReadConfig &read_config, idx_t file_offset,
                                                            std::span<const FileReadTarget> targets,
                                                            const HTTPErrorCallback &get_error,
                                                            const HTTPSendCallback &send_request) {
	const auto buffer_out_len = FileReadTarget::TotalSize(targets);
	auto range_expr = absl::StrCat("bytes=", file_offset, "-", file_offset + buffer_out_len - 1);
	auto request_headers = header_map;
	request_headers["Range"] = range_expr;
	ApplyReadCondition(request_headers, read_config);

	D_ASSERT(hfh.file_state);
	auto range_request = hfh.file_state->BeginRangeRequest(read_config.auto_fallback_to_full_download);
	if (range_request.Support() == RangeRequestSupport::NOT_SUPPORTED && read_config.auto_fallback_to_full_download) {
		auto response = std::make_unique<HTTPResponse>(HTTPStatusCode::INVALID);
		SetRangeRequestNotSupported(*response);
		return response;
	}

	const auto request_time = Timestamp::GetCurrentTimestamp();
	HTTPRangeRequestContext context(hfh, read_config, url, std::move(range_expr), targets, std::move(range_request),
	                                get_error,
	                                [&](const HTTPResponse &response) {
		                                ValidateResponseVersion(hfh, read_config, response);
		                                hfh.ApplyCachePolicy(response, request_time, Timestamp::GetCurrentTimestamp());
	                                });
	GetRequestInfo get_request(
	    url, request_headers, http_params,
	    [&](const HTTPResponse &response) { return context.HandleResponse(response); },
	    [&](const_data_ptr_t data, idx_t data_length) { return context.HandleContent(data, data_length); });

	get_request.try_request = read_config.auto_fallback_to_full_download;
	get_request.expected_bytes = buffer_out_len;
	return context.Finalize(send_request(get_request), get_request);
}

std::unique_ptr<HTTPResponse> HTTPFileSystem::HeadRequest(FileHandle &handle, const std::string &url, HTTPHeaders header_map) {
	auto &hfh = handle.Cast<HTTPFileHandle>();
	auto captured = hfh.request_session->Capture();
	auto session_request = captured.snapshot->CreateRequest(std::move(header_map));
	return RunHeadRequest(url, session_request.headers, *session_request.params,
	                      [&](BaseRequest &request) { return hfh.request_session->Request(request); });
}

std::unique_ptr<HTTPResponse> HTTPFileSystem::DeleteRequest(FileHandle &handle, const std::string &url, HTTPHeaders header_map) {
	auto &hfh = handle.Cast<HTTPFileHandle>();
	auto captured = hfh.request_session->Capture();
	auto session_request = captured.snapshot->CreateRequest(std::move(header_map));
	return RunDeleteRequest(url, session_request.headers, *session_request.params,
	                        [&](BaseRequest &request) { return hfh.request_session->Request(request); });
}

const char *HTTPFSUtil::GetRequestMethod(RequestType request_type) {
	switch (request_type) {
	case RequestType::GET_REQUEST:
		return "GET";
	case RequestType::PUT_REQUEST:
		return "PUT";
	case RequestType::HEAD_REQUEST:
		return "HEAD";
	case RequestType::DELETE_REQUEST:
		return "DELETE";
	case RequestType::POST_REQUEST:
		return "POST";
	case RequestType::OPTIONS_REQUEST:
		return "OPTIONS";
	case RequestType::PATCH_REQUEST:
		return "PATCH";
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unsupported HTTP request type"));
}

HTTPException HTTPFSUtil::GetHTTPStatusError(const HTTPResponse &response, RequestType request_type,
                                             std::string_view operation, std::string_view display_url,
                                             std::string_view details) {
	return HTTPException(response, "HTTP %s error %s '%s' (HTTP %d %s)%s", GetRequestMethod(request_type), operation,
	                     display_url, response.status, GetStatusMessage(response.status), details);
}

HTTPException HTTPFileSystem::GetHTTPError(FileHandle &, const HTTPResponse &response, RequestType request_type,
                                           const std::string &url) {
	const std::string_view details = response.status == HTTPStatusCode::RangeNotSatisfiable_416
	                                     ? " This could mean the file was changed. Try SET "
	                                       "enable_http_metadata_cache = false if it is enabled, and confirm the server "
	                                       "supports range requests."
	                                     : "";
	return HTTPFSUtil::GetHTTPStatusError(response, request_type, "on", url, details);
}

void HTTPFileSystem::ValidateResponseVersion(HTTPFileHandle &hfh, const HTTPReadConfig &read_config,
                                             const HTTPResponse &response) {
	if (!read_config.validate_etag || read_config.etag.empty() || !response.HasHeader("ETag")) {
		return;
	}
	const auto &response_etag = response.GetHeaderValue("ETag");
	if (response_etag.empty() || StripETagQuotes(response_etag) == StripETagQuotes(read_config.etag)) {
		return;
	}
	EraseGlobalCacheEntry(hfh.path);
	throw HTTPException(
	    response,
	    "ETag on reading file \"%s\" was initially %s and now it returned %s, this likely means "
	    "the remote file has changed.\nFor parquet or similar single table sources, consider "
	    "retrying the query, for persistent FileHandles such as databases consider `DETACH` and re-`ATTACH` "
	    "\nYou can disable checking etags via `SET unsafe_disable_etag_checks = true;`",
	    hfh.path, read_config.etag, response_etag);
}

void HTTPFileSystem::ValidateCachedFile(HTTPFileHandle &hfh, const HTTPReadConfig &read_config,
                                        const CachedFileHandle &cached) {
	const auto &metadata = cached.GetMetadata();
	const auto &actual = metadata.object_version;
	const auto &selected = read_config.object_version;
	bool version_matches = true;
	if (selected.GetType() == HTTPObjectVersionType::GCS_GENERATION && actual.IsSet()) {
		version_matches = actual.GetType() == selected.GetType() && selected.GetValue() == actual.GetValue();
	} else if (read_config.condition.type == HTTPReadConditionType::GCS_GENERATION_MATCH) {
		version_matches = actual.GetType() == HTTPObjectVersionType::GCS_GENERATION &&
		                  actual.GetValue() == read_config.condition.value;
	}
	const auto etag_matches = !read_config.validate_etag || read_config.etag.empty() || metadata.etag.empty() ||
	                          metadata.etag == read_config.etag ||
	                          StripETagQuotes(metadata.etag) == StripETagQuotes(read_config.etag);
	if (!version_matches || !etag_matches) {
		EraseGlobalCacheEntry(hfh.path);
		throw HTTPException(Exception::ConstructMessage(
		    "Cached contents of file \"%s\" do not match the version captured when it was opened", hfh.path));
	}
}

void HTTPFileSystem::ThrowIfReadConditionFailed(HTTPFileHandle &hfh, const HTTPReadConfig &read_config,
                                                const HTTPResponse &response) {
	if (response.status != HTTPStatusCode::PreconditionFailed_412 ||
	    read_config.condition.type == HTTPReadConditionType::NONE) {
		return;
	}
	EraseGlobalCacheEntry(hfh.path);
	auto kind = read_config.condition.type == HTTPReadConditionType::ETAG ? "ETag" : "Object version";
	throw HTTPException(response, "%s on reading file \"%s\" changed after it was opened: the server rejected %s", kind,
	                    hfh.path, read_config.condition.value);
}

std::unique_ptr<HTTPResponse> HTTPFileSystem::GetRequest(FileHandle &handle, std::string url, HTTPHeaders header_map,
                                                    const HTTPReadConfig &read_config, CachedFileDownload &download) {
	auto &hfh = handle.Cast<HTTPFileHandle>();
	auto captured = hfh.request_session->Capture();
	auto session_request = captured.snapshot->CreateRequest(std::move(header_map));
	return RunGetRequest(
	    hfh, url, session_request.headers, *session_request.params, read_config, download,
	    [&](const HTTPResponse &response) { return GetHTTPError(handle, response, RequestType::GET_REQUEST, url); },
	    [&](BaseRequest &request) { return hfh.request_session->Request(request); });
}

std::unique_ptr<HTTPResponse> HTTPFileSystem::GetRangeRequest(FileHandle &handle, std::string url, HTTPHeaders header_map,
                                                         const HTTPReadConfig &read_config, idx_t file_offset,
                                                         std::span<const FileReadTarget> targets) {
	auto &hfh = handle.Cast<HTTPFileHandle>();
	auto captured = hfh.request_session->Capture();
	auto session_request = captured.snapshot->CreateRequest(std::move(header_map));
	return RunGetRangeRequest(
	    hfh, url, session_request.headers, *session_request.params, read_config, file_offset, targets,
	    [&](const HTTPResponse &response) { return GetHTTPError(handle, response, RequestType::GET_REQUEST, url); },
	    [&](BaseRequest &request) { return hfh.request_session->Request(request); });
}

} // namespace duckdb
