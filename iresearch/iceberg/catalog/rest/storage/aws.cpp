#include "iresearch/iceberg/catalog/rest/storage/aws.hpp"

#include "iresearch/common/http_util.hpp"
#include "iresearch/common/http_transport_manager.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/exception/http_exception.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/function/scalar/strftime_format.hpp"
#include "iresearch/main/client_data.hpp"
#include "mbedtls_wrapper.hpp"

#include "iresearch/iceberg/iceberg_logging.hpp"
#include "iresearch/iceberg/catalog/rest/storage/iceberg_authorization.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

namespace duckdb {

namespace {

typedef unsigned char hash_str[64];
typedef unsigned char hash_bytes[32];

void sha256(const char *in, size_t in_len, hash_bytes &out) {
	duckdb_mbedtls::MbedTlsWrapper::ComputeSha256Hash(in, in_len, (char *)out);
}

void hmac256(std::string_view message, const char *secret, size_t secret_len, hash_bytes &out) {
	duckdb_mbedtls::MbedTlsWrapper::Hmac256(secret, secret_len, message.data(), message.size(), (char *)out);
}

void hmac256(std::string_view message, hash_bytes secret, hash_bytes &out) {
	hmac256(message, (char *)secret, sizeof(hash_bytes), out);
}

void hex256(hash_bytes &in, hash_str &out) {
	const char *hex = "0123456789abcdef";
	unsigned char *pin = in;
	unsigned char *pout = out;
	for (; pin < in + sizeof(in); pout += 2, pin++) {
		pout[0] = hex[(*pin >> 4) & 0xF];
		pout[1] = hex[*pin & 0xF];
	}
}

//! The verb as it appears on the first line of the SigV4 canonical request.
const char *MethodName(RequestType request_type) {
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
	default:
		throw NotImplementedException("Cannot sign a request of type %s", magic_enum::enum_name(request_type));
	}
}

//! Aws::Http::URI::AddPathSegment stripped leading and trailing slashes from every segment it
//! was given, and kept interior ones (which is why the canonical path needs the %2F rewrite
//! below). Segments are stored raw here, so do it on the way out.
std::string_view NormalizeSegment(std::string_view segment) {
	auto begin = segment.find_first_not_of('/');
	if (begin == std::string_view::npos) {
		return {};
	}
	auto end = segment.find_last_not_of('/');
	return segment.substr(begin, end - begin + 1);
}

//! Unreserved characters plus the reserved set AWS chose to leave alone for compatibility.
bool IsWireUnreserved(char character) {
	auto ch = static_cast<unsigned char>(character);
	if ((ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9')) {
		return true;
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
		return true;
	default:
		return false;
	}
}

//! The SDK's non-RFC path encoder (urlEncodeSegment with s_compliantRfc3986Encoding false).
string WireEncodeSegment(std::string_view segment) {
	static const char *HEX_DIGIT = "0123456789ABCDEF";
	const auto escaped = static_cast<size_t>(absl::c_count_if(segment, [](char ch) { return !IsWireUnreserved(ch); }));
	string result;
	result.resize_and_overwrite(segment.size() + 2 * escaped, [&](char *out, size_t size) {
		for (auto character : segment) {
			if (IsWireUnreserved(character)) {
				*out++ = character;
				continue;
			}
			auto ch = static_cast<unsigned char>(character);
			*out++ = '%';
			*out++ = HEX_DIGIT[ch >> 4];
			*out++ = HEX_DIGIT[ch & 15];
		}
		return size;
	});
	return result;
}

string GetPayloadHash(const char *buffer, idx_t buffer_len) {
	if (buffer_len > 0) {
		hash_bytes payload_hash_bytes;
		hash_str payload_hash_str;
		sha256(buffer, buffer_len, payload_hash_bytes);
		hex256(payload_hash_bytes, payload_hash_str);
		return string((char *)payload_hash_str, sizeof(payload_hash_str));
	} else {
		return "";
	}
}

} // namespace

string AWSInput::CanonicalPath() const {
	if (path_segments.empty()) {
		return "/";
	}
	string result;
	for (auto &segment : path_segments) {
		absl::StrAppend(&result, "/", StringUtil::URLEncode(NormalizeSegment(segment)));
	}
	return result;
}

string AWSInput::WirePath() const {
	// GetURIString appended no path at all when the segment list was empty, rather than "/".
	string result;
	for (auto &segment : path_segments) {
		absl::StrAppend(&result, "/", WireEncodeSegment(NormalizeSegment(segment)));
	}
	return result;
}

string AWSInput::QueryString() const {
	string result;
	for (auto &param : query_string_parameters) {
		absl::StrAppend(&result, result.empty() ? "?" : "&", StringUtil::URLEncode(param.first), "=",
		                StringUtil::URLEncode(param.second));
	}
	return result;
}

string AWSInput::URL() const {
	return absl::StrCat(use_https ? "https://" : "http://", authority, WirePath(), QueryString());
}

unique_ptr<HTTPResponse> AWSInput::Request(RequestType request_type, ClientContext &context, HTTPHeaders &headers,
                                           const string &data) {
	auto &db = DatabaseInstance::GetDatabase(context);

	HTTPHeaders res(db);

	res["host"] = authority;
	// If access key is not set, we don't set the headers at all to allow accessing public files through s3 urls

	string payload_hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"; // Empty payload hash

	if (!data.empty()) {
		payload_hash = GetPayloadHash(data.c_str(), data.size());
	}

	// key_id, secret, session_token
	// we can pass date/time but this is mostly useful in testing. normally we just get the current datetime
	// here.
	auto timestamp = Timestamp::GetCurrentTimestamp();
	string date_now = StrfTimeFormat::Format(timestamp, "%Y%m%d");
	string datetime_now = StrfTimeFormat::Format(timestamp, "%Y%m%dT%H%M%SZ");

	res["x-amz-date"] = datetime_now;
	res["x-amz-content-sha256"] = payload_hash;
	if (session_token.length() > 0) {
		res["x-amz-security-token"] = session_token;
	}
	string content_type;
	if (headers.HasHeader("Content-Type")) {
		content_type = headers.GetHeaderValue("Content-Type");
	}
	if (!content_type.empty()) {
		res["Content-Type"] = content_type;
	}
	hash_bytes canonical_request_hash;
	hash_str canonical_request_hash_str;
	string access_delegation;
	if (headers.HasHeader("X-Iceberg-Access-Delegation")) {
		access_delegation = headers.GetHeaderValue("X-Iceberg-Access-Delegation");
	}
	if (!access_delegation.empty()) {
		res["X-Iceberg-Access-Delegation"] = access_delegation;
	}
	const auto signed_headers =
	    absl::StrCat(content_type.empty() ? "" : "content-type;", "host;x-amz-content-sha256;x-amz-date",
	                 session_token.empty() ? "" : ";x-amz-security-token",
	                 access_delegation.empty() ? "" : ";x-iceberg-access-delegation");

	string url_encoded_path = CanonicalPath();

	{
		// it's unclear to be why we need to transform %2F into %252F, see
		// https://en.wikipedia.org/wiki/Percent-encoding#Percent_character
		url_encoded_path = StringUtil::Replace(std::move(url_encoded_path), "%2F", "%252F");
	}

	auto query_string = QueryString();

	const auto canonical_request = absl::StrCat(
	    MethodName(request_type), "\n", url_encoded_path, "\n", absl::StripPrefix(query_string, "?"),
	    content_type.empty() ? "" : "\ncontent-type:", content_type, "\nhost:", authority,
	    "\nx-amz-content-sha256:", payload_hash, "\nx-amz-date:", datetime_now,
	    session_token.empty() ? "" : "\nx-amz-security-token:", session_token,
	    access_delegation.empty() ? "" : "\nx-iceberg-access-delegation:", access_delegation, "\n\n", signed_headers,
	    "\n", payload_hash);
	sha256(canonical_request.c_str(), canonical_request.length(), canonical_request_hash);

	hex256(canonical_request_hash, canonical_request_hash_str);
	auto string_to_sign =
	    absl::StrCat("AWS4-HMAC-SHA256\n", datetime_now, "\n", date_now, "/", region, "/", service, "/aws4_request\n",
	                 std::string_view {const_char_ptr_cast(canonical_request_hash_str), sizeof(hash_str)});

	// TODO: DUCKDB_LOGS (canonical_request + string_to_sing)

	// compute signature
	hash_bytes k_date, k_region, k_service, signing_key, signature;
	hash_str signature_str;
	auto sign_key = absl::StrCat("AWS4", secret);
	hmac256(date_now, sign_key.c_str(), sign_key.length(), k_date);
	hmac256(region, k_date, k_region);
	hmac256(service, k_region, k_service);
	hmac256("aws4_request", k_service, signing_key);
	hmac256(string_to_sign, signing_key, signature);
	hex256(signature, signature_str);

	res["Authorization"] =
	    absl::StrCat("AWS4-HMAC-SHA256 Credential=", key_id, "/", date_now, "/", region, "/", service,
	                 "/aws4_request, SignedHeaders=", signed_headers, ", Signature=",
	                 std::string_view {const_char_ptr_cast(signature_str), sizeof(hash_str)});

	string request_url = URL();
	auto session = db.config.GetHTTPTransportManager().CreateSession(context, request_url);
	auto &params = session.Parameters();

	switch (request_type) {
	case RequestType::HEAD_REQUEST: {
		HeadRequestInfo head_request(request_url, res, params);
		return session.Request(head_request);
	}
	case RequestType::DELETE_REQUEST: {
		DeleteRequestInfo delete_request(request_url, res, params);
		return session.Request(delete_request);
	}
	case RequestType::GET_REQUEST: {
		GetRequestInfo get_request(request_url, res, params, nullptr, nullptr);
		return session.Request(get_request);
	}
	case RequestType::POST_REQUEST: {
		PostRequestInfo post_request(request_url, res, params, reinterpret_cast<const_data_ptr_t>(data.c_str()),
		                             data.size());
		auto x = session.Request(post_request);
		if (x) {
			x->body = post_request.buffer_out;
		}
		return x;
	}
	default:
		throw NotImplementedException("Cannot make request of type %s", magic_enum::enum_name(request_type));
	}
}

} // namespace duckdb
