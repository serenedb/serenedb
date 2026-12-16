#include "iresearch/httpfs/s3/s3_endpoint.hpp"

#include "iresearch/common/string_util.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <fast_float/fast_float.h>

namespace duckdb {

static bool IsValidIPv4Address(std::string_view address) {
	idx_t component_count = 0;
	idx_t position = 0;
	while (position <= address.size()) {
		auto separator = address.find('.', position);
		auto component_end = separator == std::string::npos ? address.size() : separator;
		if (component_end == position || component_end - position > 3) {
			return false;
		}
		idx_t value = 0;
		for (idx_t i = position; i < component_end; i++) {
			if (!absl::ascii_isdigit(address[i])) {
				return false;
			}
			value = value * 10 + NumericCast<idx_t>(address[i] - '0');
		}
		if (value > 255) {
			return false;
		}
		component_count++;
		if (separator == std::string::npos) {
			break;
		}
		position = separator + 1;
	}
	return component_count == 4;
}

static bool IsValidIPv6Section(std::string_view section, bool allow_ipv4, idx_t &group_count) {
	if (section.empty()) {
		return true;
	}
	idx_t position = 0;
	while (position <= section.size()) {
		auto separator = section.find(':', position);
		auto group_end = separator == std::string::npos ? section.size() : separator;
		if (group_end == position) {
			return false;
		}
		auto group = section.substr(position, group_end - position);
		if (group.find('.') != std::string::npos) {
			if (!allow_ipv4 || separator != std::string::npos || !IsValidIPv4Address(group)) {
				return false;
			}
			group_count += 2;
		} else {
			if (group.size() > 4) {
				return false;
			}
			for (const auto character : group) {
				if (!absl::ascii_isxdigit(character)) {
					return false;
				}
			}
			group_count++;
		}
		if (separator == std::string::npos) {
			break;
		}
		position = separator + 1;
	}
	return true;
}

static bool IsValidIPv6Address(std::string_view address) {
	if (address.empty() || address.find('%') != std::string::npos) {
		return false;
	}
	auto compression = address.find("::");
	if (compression != std::string::npos && address.find("::", compression + 2) != std::string::npos) {
		return false;
	}
	idx_t group_count = 0;
	if (compression == std::string::npos) {
		return IsValidIPv6Section(address, true, group_count) && group_count == 8;
	}
	auto left = address.substr(0, compression);
	auto right = address.substr(compression + 2);
	return IsValidIPv6Section(left, false, group_count) && IsValidIPv6Section(right, true, group_count) &&
	       group_count < 8;
}

static void ValidateEndpointHost(std::string_view host) {
	for (const auto character : host) {
		if (!absl::ascii_isalnum(character) && character != '-' && character != '.' &&
		    character != '_') {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Invalid S3 endpoint host"));
		}
	}
}

static void ValidateEndpointBasePath(std::string &base_path) {
	for (idx_t i = 0; i < base_path.size(); i++) {
		if (base_path[i] == '\\') {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("S3 endpoint paths cannot contain backslashes"));
		}
		if (base_path[i] == '%' && (i + 2 >= base_path.size() || !absl::ascii_isxdigit(base_path[i + 1]) ||
		                            !absl::ascii_isxdigit(base_path[i + 2]))) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("S3 endpoint paths contain an invalid percent escape"));
		}
	}

	idx_t position = 0;
	while (position <= base_path.size()) {
		auto separator = base_path.find('/', position);
		auto segment_end = separator == std::string::npos ? base_path.size() : separator;
		const auto segment = std::string_view {base_path}.substr(position, segment_end - position);
		if (segment == "." || segment == "..") {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("S3 endpoint paths cannot contain '.' or '..' segments"));
		}
		if (separator == std::string::npos) {
			break;
		}
		position = separator + 1;
	}
	while (!base_path.empty() && base_path.back() == '/') {
		base_path.pop_back();
	}
}

static optional_idx ParseEndpointPort(std::string_view port) {
	if (port.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("S3 endpoint port cannot be empty"));
	}
	uint32_t result = 0;
	const auto [ptr, ec] = fast_float::from_chars(port.data(), port.data() + port.size(), result);
	if (ec != std::errc {} || ptr != port.data() + port.size() || result == 0 || result > 65535) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Invalid S3 endpoint port '", port, "'"));
	}
	return optional_idx(result);
}

NormalizedS3Endpoint NormalizedS3Endpoint::Parse(const std::string &endpoint, bool fallback_use_ssl) {
	NormalizedS3Endpoint result;
	result.scheme = fallback_use_ssl ? Scheme::HTTPS : Scheme::HTTP;
	const auto input = absl::StripAsciiWhitespace(endpoint);
	if (input.empty()) {
		return result;
	}
	if (input.find('?') != std::string::npos || input.find('#') != std::string::npos) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("S3 endpoints cannot contain a query string or fragment"));
	}

	idx_t authority_start = 0;
	auto first_slash = input.find('/');
	auto scheme_end = input.find("://");
	if (scheme_end != std::string::npos && (first_slash == std::string::npos || scheme_end < first_slash)) {
		const auto scheme = input.substr(0, scheme_end);
		if (absl::EqualsIgnoreCase(scheme, "http")) {
			result.scheme = Scheme::HTTP;
		} else if (absl::EqualsIgnoreCase(scheme, "https")) {
			result.scheme = Scheme::HTTPS;
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Unsupported S3 endpoint scheme '", absl::AsciiStrToLower(scheme), "'"));
		}
		authority_start = scheme_end + 3;
	}

	auto path_start = input.find('/', authority_start);
	auto authority_end = path_start == std::string::npos ? input.size() : path_start;
	auto authority = input.substr(authority_start, authority_end - authority_start);
	if (authority.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("S3 endpoint authority cannot be empty"));
	}
	if (authority.find('@') != std::string::npos) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("S3 endpoints cannot contain user information"));
	}

	if (authority[0] == '[') {
		auto bracket = authority.find(']');
		if (bracket == std::string::npos || bracket == 1 || !IsValidIPv6Address(authority.substr(1, bracket - 1))) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Invalid bracketed IPv6 S3 endpoint"));
		}
		result.host = absl::AsciiStrToLower(authority.substr(1, bracket - 1));
		result.is_ipv6 = true;
		if (bracket + 1 < authority.size()) {
			if (authority[bracket + 1] != ':') {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Invalid bracketed IPv6 S3 endpoint authority"));
			}
			result.port = ParseEndpointPort(authority.substr(bracket + 2));
		}
	} else {
		auto colon = authority.find(':');
		if (colon != std::string::npos) {
			if (authority.find(':', colon + 1) != std::string::npos) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("IPv6 S3 endpoints must use brackets"));
			}
			result.host = authority.substr(0, colon);
			result.port = ParseEndpointPort(authority.substr(colon + 1));
		} else {
			result.host = authority;
		}
		if (result.host.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("S3 endpoint host cannot be empty"));
		}
		ValidateEndpointHost(result.host);
		absl::AsciiStrToLower(&result.host);
	}

	if (path_start != std::string::npos) {
		result.base_path = input.substr(path_start);
		ValidateEndpointBasePath(result.base_path);
	}
	return result;
}

bool NormalizedS3Endpoint::operator==(const NormalizedS3Endpoint &other) const {
	return scheme == other.scheme && base_path == other.base_path && GetAuthority() == other.GetAuthority();
}

bool NormalizedS3Endpoint::IsEmpty() const {
	return host.empty();
}

bool NormalizedS3Endpoint::IsIPv6() const {
	return is_ipv6;
}

bool NormalizedS3Endpoint::UsesSSL() const {
	return scheme == Scheme::HTTPS;
}

const std::string &NormalizedS3Endpoint::GetHost() const {
	return host;
}

const std::string &NormalizedS3Endpoint::GetBasePath() const {
	return base_path;
}

std::string NormalizedS3Endpoint::GetAuthority() const {
	if (!port.IsValid() || IsDefaultPort()) {
		return is_ipv6 ? absl::StrCat("[", host, "]") : host;
	}
	return absl::StrCat(is_ipv6 ? "[" : "", host, is_ipv6 ? "]:" : ":", port.GetIndex());
}

std::string_view NormalizedS3Endpoint::GetProtocol() const {
	return UsesSSL() ? "https://" : "http://";
}

std::string NormalizedS3Endpoint::GetCanonicalValue() const {
	return absl::StrCat(GetProtocol(), GetAuthority(), base_path);
}

bool NormalizedS3Endpoint::IsDefaultPort() const {
	if (!port.IsValid()) {
		return true;
	}
	return port.GetIndex() == (UsesSSL() ? 443 : 80);
}

void NormalizedS3Endpoint::SetHost(std::string host_p) {
	host = absl::AsciiStrToLower(std::move(host_p));
	is_ipv6 = false;
}

} // namespace duckdb
