#include "iresearch/iceberg/catalog/rest/api/url_utils.hpp"
#include "iresearch/common/string_util.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>

namespace duckdb {

IRCEndpointBuilder::IRCEndpointBuilder() {
}

string AddHttpHostIfMissing(string url) {
	if (absl::StartsWithIgnoreCase(url, "http://") || absl::StartsWithIgnoreCase(url, "https://")) {
		return url;
	}
	return absl::StrCat("http://", url);
}

std::string_view StripScheme(std::string_view url) {
	if (absl::StartsWithIgnoreCase(url, "https://")) {
		return url.substr(8);
	}
	if (absl::StartsWithIgnoreCase(url, "http://")) {
		return url.substr(7);
	}
	return url;
}

void IRCEndpointBuilder::AddPathComponent(IRCPathComponent &&component) {
	if (component.raw.empty()) {
		return;
	}
	path_components.push_back(std::move(component));
}

void IRCEndpointBuilder::AddPrefixComponents(const vector<string> &components) {
	for (const auto &component : components) {
		AddPathComponent(IRCPathComponent::RegularComponent(component));
	}
}

const string &IRCEndpointBuilder::GetHost() const {
	return host;
}

void IRCEndpointBuilder::SetHost(const string &host_) {
	host = host_;
}

void IRCEndpointBuilder::SetParam(const string &key, IRCPathComponent &&param) {
	params.emplace(key, std::move(param));
}

const unordered_map<string, IRCPathComponent> &IRCEndpointBuilder::GetParams() const {
	return params;
}

string IRCEndpointBuilder::GetURLEncoded() const {
	//! {host}[/{version}][/{prefix}]/{path_component[0]}/{path_component[1]}
	const auto path = absl::StrJoin(path_components, "", [](string *out, const IRCPathComponent &component) {
		absl::StrAppend(out, "/", component.encoded);
	});
	// encode params
	const auto query = absl::StrJoin(params, "&", [](string *out, const auto &param) {
		absl::StrAppend(out, StringUtil::URLEncode(param.first), "=", param.second.encoded);
	});
	return absl::StrCat(host, path, params.empty() ? "" : "?", query);
}

IRCEndpointBuilder IRCEndpointBuilder::FromURL(const string &url) {
	auto url_with_http = AddHttpHostIfMissing(url);
	auto ret = IRCEndpointBuilder();
	size_t schemeEnd = url_with_http.find("://");
	if (schemeEnd == string::npos) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Invalid URL: missing scheme"));
	}
	// Start of host
	size_t hostStart = schemeEnd + 3;

	// Find where host ends (at first '/' after scheme)
	size_t pathStart = url_with_http.find('/', hostStart);
	ret.SetHost(url_with_http.substr(0, pathStart));

	// Extract path and split into components
	for (const auto component :
	     absl::StrSplit(std::string_view {url_with_http}.substr(pathStart + 1), '/', absl::SkipEmpty())) {
		ret.AddPathComponent(IRCPathComponent::RegularComponent(component));
	}
	return ret;
}

} // namespace duckdb
