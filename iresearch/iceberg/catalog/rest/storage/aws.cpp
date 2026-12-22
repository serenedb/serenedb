#include "iresearch/iceberg/catalog/rest/storage/aws.hpp"

#include "iresearch/cloud/aws/sigv4.hpp"
#include "iresearch/http/client.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/exception/http_exception.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/client_data.hpp"

#include "iresearch/iceberg/iceberg_logging.hpp"
#include "iresearch/iceberg/catalog/rest/storage/iceberg_authorization.hpp"
#include "iresearch/iceberg/catalog/rest/api/api_utils.hpp"

#include <absl/container/inlined_vector.h>
#include <absl/time/clock.h>

#include <absl/algorithm/container.h>
#include <absl/base/attributes.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/strip.h>

namespace duckdb {

namespace {

//! Aws::Http::URI::AddPathSegment stripped leading and trailing slashes from every segment it
//! was given, and kept interior ones (which is why the canonical path needs the %2F rewrite
//! below). Segments are stored raw here, so do it on the way out.
std::string_view NormalizeSegment(std::string_view segment ABSL_ATTRIBUTE_LIFETIME_BOUND) {
	auto begin = segment.find_first_not_of('/');
	if (begin == std::string_view::npos) {
		return {};
	}
	auto end = segment.find_last_not_of('/');
	return segment.substr(begin, end - begin + 1);
}

//! The SDK's non-RFC path encoder (urlEncodeSegment with s_compliantRfc3986Encoding false).
//! Unreserved characters plus the reserved set AWS chose to leave alone for compatibility.
std::string WireEncodeSegment(std::string_view segment) {
	std::string result;
	for (auto character : segment) {
		auto ch = static_cast<unsigned char>(character);
		if ((ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9')) {
			result += character;
			continue;
		}
		switch (ch) {
		// RFC 3986 unreserved
		case '-':
		case '_':
		case '.':
		case '~':
		// Reserved, but deliberately not escaped by the SDK, to match services that never
		// escaped them either.
		case '$':
		case '&':
		case ',':
		case ':':
		case '=':
		case '@':
			result += character;
			break;
		default:
			char escape[3] = {'%'};
			absl::BytesToHexStringInternal<true>(&ch, escape + 1, 1);
			result.append(escape, sizeof(escape));
		}
	}
	return result;
}

} // namespace

std::string AWSInput::CanonicalPath() const {
	if (path_segments.empty()) {
		return "/";
	}
	std::string result;
	for (auto &segment : path_segments) {
		absl::StrAppend(&result, "/", StringUtil::URLEncode(NormalizeSegment(segment)));
	}
	return result;
}

std::string AWSInput::WirePath() const {
	// GetURIString appended no path at all when the segment list was empty, rather than "/".
	std::string result;
	for (auto &segment : path_segments) {
		absl::StrAppend(&result, "/", WireEncodeSegment(NormalizeSegment(segment)));
	}
	return result;
}

std::string AWSInput::QueryString() const {
	std::string result;
	for (auto &param : query_string_parameters) {
		absl::StrAppend(&result, result.empty() ? "?" : "&", StringUtil::URLEncode(param.first), "=",
		                StringUtil::URLEncode(param.second));
	}
	return result;
}

std::string AWSInput::URL() const {
	return absl::StrCat(use_https ? "https://" : "http://", authority, WirePath(), QueryString());
}

irs::http::Response AWSInput::Request(irs::http::Method method, ClientContext &context, irs::http::HeaderMap &headers,
                                           const std::string &data) {
	const std::span<const char> body[] = {data};
	decltype(irs::aws::PayloadHash(body)) hash;
	std::string_view payload_hash = irs::aws::kEmptyPayloadHash;
	if (!data.empty()) {
		hash = irs::aws::PayloadHash(body);
		payload_hash = std::string_view {hash};
	}
	absl::InlinedVector<irs::http::Header, 2> signed_headers;
	for (auto name : {"Content-Type", "X-Iceberg-Access-Delegation"}) {
		if (auto value = headers.Find(name); value && !value->empty()) {
			signed_headers.push_back({name, *value});
		}
	}
	// it's unclear to be why we need to transform %2F into %252F, see
	// https://en.wikipedia.org/wiki/Percent-encoding#Percent_character
	const auto path = absl::StrReplaceAll(CanonicalPath(), {{"%2F", "%252F"}});
	const auto query = QueryString();
	const auto signature = irs::aws::Sign({key_id, secret, session_token},
	                                      {.method = irs::http::MethodName(method),
	                                       .host = authority,
	                                       .path = path,
	                                       .query = std::string_view(query).substr(query.empty() ? 0 : 1),
	                                       .headers = signed_headers,
	                                       .payload_hash = payload_hash,
	                                       .region = region,
	                                       .service = service},
	                                      absl::Now(), nullptr);

	irs::http::HeaderMap res;
	res.Set("host", authority);
	for (const auto &header : signed_headers) {
		res.Set(header.name, header.value);
	}
	res.Set("x-amz-date", signature.Datetime());
	res.Set("x-amz-content-sha256", payload_hash);
	if (!session_token.empty()) {
		res.Set("x-amz-security-token", session_token);
	}
	res.Set("Authorization", signature.authorization);

	return APIUtils::Send(method, context, URL(), res, data);
}

} // namespace duckdb
