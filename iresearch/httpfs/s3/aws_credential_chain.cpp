#include "iresearch/httpfs/s3/aws_credential_chain.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include <memory>
#include <vector>
#include "iresearch/httpfs/http/httpfs_curl_client.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <curl/curl.h>
#include <fast_float/fast_float.h>

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iterator>
#include <random>
#include <string>
#include <mutex>

namespace duckdb {

namespace {

constexpr const char *CONTAINER_HOST = "http://169.254.170.2";
constexpr const char *INSTANCE_HOST = "http://169.254.169.254";
constexpr long REQUEST_TIMEOUT_MS = 10000;
constexpr long INSTANCE_PROBE_TIMEOUT_MS = 1000;

std::string Env(const char *name) {
	const char *value = std::getenv(name);
	return value ? std::string(value) : std::string();
}

std::string ReadToken(const std::string &path) {
	std::ifstream in(path, std::ios::binary);
	if (!in) {
		throw IOException("Could not read the AWS token file \"%s\"", path);
	}
	std::string token {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
	absl::StripAsciiWhitespace(&token);
	return token;
}

struct Response {
	long status = 0;
	std::string body;
};

size_t AppendBody(char *data, size_t size, size_t count, void *out) {
	static_cast<std::string *>(out)->append(data, size * count);
	return size * count;
}

Response Call(const char *method, const std::string &url, const std::vector<std::string> &headers, long timeout_ms) {
	const auto shown = std::string_view {url}.substr(0, url.find('?'));
	CURLHandle curl(true);
	if (const auto ca_file = SelectCURLCertPath(); !ca_file.empty()) {
		curl.SetOption(CURLOPT_CAINFO, ca_file.c_str());
	}
	Response response;
	curl.SetOption(CURLOPT_URL, url.c_str());
	curl.SetOption(CURLOPT_TIMEOUT_MS, timeout_ms);
	curl.SetOption(CURLOPT_CONNECTTIMEOUT_MS, timeout_ms);
	curl.SetOption(CURLOPT_WRITEFUNCTION, &AppendBody);
	curl.SetOption(CURLOPT_WRITEDATA, &response.body);
	if (std::strcmp(method, "PUT") == 0) {
		curl.SetOption(CURLOPT_CUSTOMREQUEST, method);
		curl.SetOption(CURLOPT_POSTFIELDS, "");
		curl.SetOption(CURLOPT_POSTFIELDSIZE, 0L);
	}
	curl_slist *list = nullptr;
	for (auto &header : headers) {
		list = curl_slist_append(list, header.c_str());
	}
	std::unique_ptr<curl_slist, decltype(&curl_slist_free_all)> header_list(list, &curl_slist_free_all);
	if (list) {
		curl.SetOption(CURLOPT_HTTPHEADER, list);
	}
	auto code = curl.Execute();
	if (code != CURLE_OK) {
		throw IOException("%s %s: %s", method, shown, curl_easy_strerror(code));
	}
	response.status = curl.GetResponseCode();
	if (response.status != 200) {
		throw IOException("%s %s: HTTP %d %s", method, shown, response.status,
		                  std::string_view {response.body}.substr(0, 200));
	}
	return response;
}

std::optional<std::string> JSONString(std::string_view json, std::string_view key) {
	const auto quoted = absl::StrCat("\"", key, "\"");
	auto at = json.find(quoted);
	if (at == std::string_view::npos) {
		return std::nullopt;
	}
	at += quoted.size();
	while (at < json.size() && (json[at] == ' ' || json[at] == '\t' || json[at] == '\n' || json[at] == '\r')) {
		at++;
	}
	if (at >= json.size() || json[at] != ':') {
		return std::nullopt;
	}
	at++;
	while (at < json.size() && (json[at] == ' ' || json[at] == '\t' || json[at] == '\n' || json[at] == '\r')) {
		at++;
	}
	if (at >= json.size() || json[at] != '"') {
		return std::nullopt;
	}
	std::string value;
	for (at++; at < json.size(); at++) {
		auto c = json[at];
		if (c == '"') {
			return value;
		}
		if (c != '\\') {
			value += c;
			continue;
		}
		if (++at >= json.size()) {
			return std::nullopt;
		}
		switch (json[at]) {
		case 'n':
			value += '\n';
			break;
		case 't':
			value += '\t';
			break;
		case 'r':
			value += '\r';
			break;
		case 'b':
			value += '\b';
			break;
		case 'f':
			value += '\f';
			break;
		case 'u': {
			if (at + 4 >= json.size()) {
				return std::nullopt;
			}
			const auto *digits = json.data() + at + 1;
			uint32_t code = 0;
			const auto [ptr, ec] = fast_float::from_chars(digits, digits + 4, code, 16);
			if (ec != std::errc {} || ptr != digits + 4 || code > 0x7F) {
				return std::nullopt;
			}
			value += static_cast<char>(code);
			at += 4;
			break;
		}
		default:
			value += json[at];
		}
	}
	return std::nullopt;
}

std::optional<std::string> XMLText(std::string_view xml, std::string_view tag) {
	const auto open = absl::StrCat("<", tag, ">");
	const auto close = absl::StrCat("</", tag, ">");
	auto begin = xml.find(open);
	if (begin == std::string_view::npos) {
		return std::nullopt;
	}
	begin += open.size();
	auto end = xml.find(close, begin);
	if (end == std::string_view::npos) {
		return std::nullopt;
	}
	return absl::StrReplaceAll(xml.substr(begin, end - begin),
	                           {{"&lt;", "<"}, {"&gt;", ">"}, {"&quot;", "\""}, {"&apos;", "'"}, {"&amp;", "&"}});
}

int64_t DaysFromCivil(int64_t y, int64_t m, int64_t d) {
	y -= m <= 2;
	const int64_t era = (y >= 0 ? y : y - 399) / 400;
	const int64_t yoe = y - era * 400;
	const int64_t doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
	const int64_t doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
	return era * 146097 + doe - 719468;
}

int64_t NowSeconds() {
	return Timestamp::GetEpochSeconds(Timestamp::GetCurrentTimestamp());
}

bool ScanInt(std::string_view text, size_t &position, size_t width, int32_t &out) {
	while (position < text.size() && absl::ascii_isspace(text[position])) {
		position++;
	}
	const auto *first = text.data() + position;
	const auto [ptr, ec] =
	    fast_float::from_chars_advanced(first, first + std::min(width, text.size() - position), out,
	                                    fast_float::parse_options {fast_float::chars_format::allow_leading_plus});
	if (ec != std::errc {}) {
		return false;
	}
	position = static_cast<size_t>(ptr - text.data());
	return true;
}

bool ScanChar(std::string_view text, size_t &position, char expected) {
	if (position >= text.size() || text[position] != expected) {
		return false;
	}
	position++;
	return true;
}

AWSCredentials Require(std::optional<AWSCredentials> credentials, const std::string &source) {
	if (!credentials) {
		throw IOException("The AWS credentials from %s lack AccessKeyId or SecretAccessKey", source);
	}
	return std::move(*credentials);
}

} // namespace

AWSCredentialChain &AWSCredentialChain::Get() {
	static AWSCredentialChain chain;
	return chain;
}

optional_idx AWSCredentialChain::ParseExpiration(std::string_view time) {
	int32_t year = 0, month = 0, day = 0, hour = 0, minute = 0, second = 0;
	size_t position = 0;
	if (!ScanInt(time, position, 4, year) || !ScanChar(time, position, '-') || !ScanInt(time, position, 2, month) ||
	    !ScanChar(time, position, '-') || !ScanInt(time, position, 2, day) || !ScanChar(time, position, 'T') ||
	    !ScanInt(time, position, 2, hour) || !ScanChar(time, position, ':') || !ScanInt(time, position, 2, minute) ||
	    !ScanChar(time, position, ':') || !ScanInt(time, position, 2, second)) {
		return optional_idx();
	}
	int64_t seconds = DaysFromCivil(year, month, day) * 86400 + hour * 3600 + minute * 60 + second;
	auto zone = time.find_first_of("Z+-", 19);
	if (zone != std::string_view::npos && time[zone] != 'Z') {
		int32_t offset_hours = 0, offset_minutes = 0;
		position = zone + 1;
		if (!ScanInt(time, position, 2, offset_hours) || !ScanChar(time, position, ':') ||
		    !ScanInt(time, position, 2, offset_minutes)) {
			return optional_idx();
		}
		auto offset = offset_hours * 3600 + offset_minutes * 60;
		seconds += time[zone] == '+' ? -offset : offset;
	}
	if (seconds < 0) {
		return optional_idx();
	}
	return optional_idx(static_cast<idx_t>(seconds));
}

std::optional<AWSCredentials> AWSCredentialChain::ParseJSON(std::string_view json) {
	auto key = JSONString(json, "AccessKeyId");
	auto secret = JSONString(json, "SecretAccessKey");
	if (!key || !secret || key->empty() || secret->empty()) {
		return std::nullopt;
	}
	AWSCredentials credentials {std::move(*key), std::move(*secret), JSONString(json, "Token").value_or(""), {}};
	if (auto expiration = JSONString(json, "Expiration")) {
		credentials.expiration = ParseExpiration(*expiration);
	}
	return credentials;
}

std::optional<AWSCredentials> AWSCredentialChain::ParseAssumeRoleXML(std::string_view xml) {
	auto key = XMLText(xml, "AccessKeyId");
	auto secret = XMLText(xml, "SecretAccessKey");
	if (!key || !secret || key->empty() || secret->empty()) {
		return std::nullopt;
	}
	AWSCredentials credentials {std::move(*key), std::move(*secret), XMLText(xml, "SessionToken").value_or(""), {}};
	if (auto expiration = XMLText(xml, "Expiration")) {
		credentials.expiration = ParseExpiration(*expiration);
	}
	return credentials;
}

std::optional<AWSCredentials> AWSCredentialChain::Environment() {
	auto key = Env("AWS_ACCESS_KEY_ID");
	if (key.empty()) {
		return std::nullopt;
	}
	return AWSCredentials {std::move(key), Env("AWS_SECRET_ACCESS_KEY"), Env("AWS_SESSION_TOKEN"), {}};
}

AWSCredentialChain::Source AWSCredentialChain::Detect() {
	if (Environment()) {
		return Source::STATIC;
	}
	if (!Env("AWS_WEB_IDENTITY_TOKEN_FILE").empty() && !Env("AWS_ROLE_ARN").empty()) {
		return Source::WEB_IDENTITY;
	}
	if (!Env("AWS_CONTAINER_CREDENTIALS_FULL_URI").empty() || !Env("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI").empty()) {
		return Source::CONTAINER;
	}
	if (absl::EqualsIgnoreCase(Env("AWS_EC2_METADATA_DISABLED"), "true")) {
		return Source::NONE;
	}
	return Source::INSTANCE;
}

AWSCredentials AWSCredentialChain::Fetch(Source source) {
	switch (source) {
	case Source::STATIC:
		return Environment().value_or(AWSCredentials {});
	case Source::CONTAINER: {
		auto url = Env("AWS_CONTAINER_CREDENTIALS_FULL_URI");
		if (url.empty()) {
			url = absl::StrCat(CONTAINER_HOST, Env("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"));
		}
		auto authorization = Env("AWS_CONTAINER_AUTHORIZATION_TOKEN");
		if (auto file = Env("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE"); !file.empty()) {
			authorization = ReadToken(file);
		}
		std::vector<std::string> headers;
		if (!authorization.empty()) {
			headers.push_back(absl::StrCat("Authorization: ", authorization));
		}
		return Require(ParseJSON(Call("GET", url, headers, REQUEST_TIMEOUT_MS).body), url);
	}
	case Source::WEB_IDENTITY: {
		auto region = Env("AWS_REGION");
		if (region.empty()) {
			region = Env("AWS_DEFAULT_REGION");
		}
		auto session = Env("AWS_ROLE_SESSION_NAME");
		if (session.empty()) {
			std::random_device random;
			session = absl::StrCat("serenedb-", absl::Hex(random(), absl::kZeroPad8),
			                       absl::Hex(random(), absl::kZeroPad8));
		}
		const auto host = absl::StrCat("https://sts.", region, region.empty() ? "" : ".", "amazonaws.com");
		auto url = absl::StrCat(host, "/?Action=AssumeRoleWithWebIdentity&Version=2011-06-15&RoleArn=",
		                        StringUtil::URLEncode(Env("AWS_ROLE_ARN")), "&RoleSessionName=",
		                        StringUtil::URLEncode(session), "&WebIdentityToken=",
		                        StringUtil::URLEncode(ReadToken(Env("AWS_WEB_IDENTITY_TOKEN_FILE"))));
		return Require(ParseAssumeRoleXML(Call("GET", url, {}, REQUEST_TIMEOUT_MS).body), host);
	}
	case Source::INSTANCE: {
		auto host = Env("AWS_EC2_METADATA_SERVICE_ENDPOINT");
		if (host.empty()) {
			host = INSTANCE_HOST;
		}
		while (!host.empty() && host.back() == '/') {
			host.pop_back();
		}
		auto token = Call("PUT", absl::StrCat(host, "/latest/api/token"),
		                  {"X-aws-ec2-metadata-token-ttl-seconds: 21600"}, INSTANCE_PROBE_TIMEOUT_MS)
		                 .body;
		std::vector<std::string> headers {absl::StrCat("X-aws-ec2-metadata-token: ", token)};
		auto roles_url = absl::StrCat(host, "/latest/meta-data/iam/security-credentials/");
		auto roles = Call("GET", roles_url, headers, REQUEST_TIMEOUT_MS).body;
		const auto role = absl::StripAsciiWhitespace(std::string_view {roles}.substr(0, roles.find('\n')));
		if (role.empty()) {
			throw IOException("The EC2 instance has no IAM role");
		}
		return Require(ParseJSON(Call("GET", absl::StrCat(roles_url, role), headers, REQUEST_TIMEOUT_MS).body),
		               roles_url);
	}
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("No AWS credential source to fetch from"));
	}
}

std::shared_ptr<const AWSCredentials> AWSCredentialChain::Current() {
	std::unique_lock<absl::Mutex> guard(lock);
	if (source == Source::UNKNOWN) {
		source = Detect();
	}
	if (source == Source::NONE) {
		return nullptr;
	}
	for (;;) {
		const auto now = NowSeconds();
		const auto expires_after = [&](int64_t seconds) {
			return !current->expiration.IsValid() ||
			       now + seconds < static_cast<int64_t>(current->expiration.GetIndex());
		};
		const bool valid = current && expires_after(0);
		if ((current && expires_after(REFRESH_BEFORE_SECONDS)) || (valid && (refreshing || now < retry_at))) {
			return current;
		}
		if (refreshing) {
			lock.Await(absl::Condition(
			    +[](bool *busy) { return !*busy; }, &refreshing));
			continue;
		}
		const bool probing = source == Source::INSTANCE && !current;
		if (now < retry_at) {
			if (probing) {
				return nullptr;
			}
			std::rethrow_exception(failure);
		}
		refreshing = true;
		guard.unlock();
		std::shared_ptr<const AWSCredentials> fetched;
		std::exception_ptr error;
		try {
			fetched = std::make_shared<const AWSCredentials>(Fetch(source));
		} catch (...) {
			error = std::current_exception();
		}
		guard.lock();
		refreshing = false;
		if (fetched) {
			current = std::move(fetched);
			retry_at = 0;
			retry_after = RETRY_AFTER_SECONDS;
			failure = nullptr;
			return current;
		}
		failure = error;
		retry_at = NowSeconds() + retry_after;
		if (probing) {
			retry_after = std::min(retry_after * 2, REFRESH_BEFORE_SECONDS);
			return nullptr;
		}
		if (valid) {
			return current;
		}
		std::rethrow_exception(failure);
	}
}

} // namespace duckdb
