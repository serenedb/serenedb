#pragma once

#include "iresearch/common/string.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/exception.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/attributes.h>
#include <absl/strings/match.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <array>
#include <optional>

namespace duckdb {

struct HostDecompositionResult {
	std::string_view authority;
	vector<std::string_view> path_components;
};

inline HostDecompositionResult DecomposeHost(std::string_view host ABSL_ATTRIBUTE_LIFETIME_BOUND) {
	HostDecompositionResult result;
	auto start_of_path = host.find('/');
	if (start_of_path != std::string_view::npos) {
		result.authority = host.substr(0, start_of_path);
		auto remainder = host.substr(start_of_path + 1);
		if (!remainder.empty()) {
			result.path_components = absl::StrSplit(absl::StripSuffix(remainder, "/"), '/');
		}
	} else {
		result.authority = host;
	}
	return result;
}

inline bool IsAwsRegion(std::string_view token) {
	static constexpr std::array<std::string_view, 9> PREFIXES = {"us-", "eu-", "ap-", "sa-", "ca-",
	                                                             "me-", "af-", "il-", "mx-"};
	return absl::c_any_of(PREFIXES, [token](std::string_view prefix) { return token.starts_with(prefix); }) &&
	       StringUtil::CharacterIsDigit(token.back());
}

inline std::string_view GetAwsRegion(std::string_view host ABSL_ATTRIBUTE_LIFETIME_BOUND) {
	for (const auto part : absl::StrSplit(host, '.')) {
		if (IsAwsRegion(part)) {
			return part;
		}
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Could not parse AWS region from host: ", host));
}

inline std::string_view GetAwsService(std::string_view host ABSL_ATTRIBUTE_LIFETIME_BOUND) {
	std::optional<std::string_view> previous;
	for (const auto part : absl::StrSplit(host, '.')) {
		if (previous && IsAwsRegion(part)) {
			return *previous;
		}
		previous = part;
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Could not parse AWS service from host: ", host));
}

//! Detect storage type from a location URL.
inline string DetectStorageType(const string &location) {
	if (StringUtil::StartsWith(location, "gs://") || StringUtil::Contains(location, "storage.googleapis.com")) {
		return "gcs";
	} else if (StringUtil::StartsWith(location, "s3://") || StringUtil::StartsWith(location, "s3a://")) {
		return "s3";
	} else if (StringUtil::StartsWith(location, "abfs://") || StringUtil::StartsWith(location, "abfss://") ||
	           StringUtil::StartsWith(location, "az://")) {
		return "azure";
	}
	// Default to s3 for backward compatibility
	return "s3";
}

//! The scheme a credential prefix refers to. A prefix is a plain string matched against file paths,
//! so catalogs write it either as a url ("s3://bucket/path") or as a bare scheme ("s3").
inline std::string_view CredentialPrefixScheme(std::string_view credential_prefix ABSL_ATTRIBUTE_LIFETIME_BOUND) {
	return credential_prefix.substr(0, credential_prefix.find("://"));
}

//! Check whether a credential prefix belongs to the given storage type.
//! This handles the mismatch between friendly storage type names (e.g. "azure", "gcs")
//! and actual URI scheme prefixes used in vended credentials (e.g. "abfs://", "gs://").
inline bool CredentialMatchesStorageType(std::string_view credential_prefix, std::string_view storage_type) {
	const auto scheme = CredentialPrefixScheme(credential_prefix);
	const auto is = [scheme](std::string_view name) {
		return absl::EqualsIgnoreCase(scheme, name);
	};
	if (storage_type == "s3") {
		return is("s3") || is("s3a") || is("s3n");
	} else if (storage_type == "gcs") {
		return is("gs") || is("gcs");
	} else if (storage_type == "azure") {
		return is("abfs") || is("abfss") || is("az");
	}
	// Unknown storage type — accept the credential to be safe
	return StringUtil::StartsWith(credential_prefix, storage_type);
}

} // namespace duckdb
