//===----------------------------------------------------------------------===//
//                         DuckDB
//
// catalog/rest/api/url_utils.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/string.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/unordered_map.hpp"

#include <absl/base/attributes.h>
#include <absl/strings/str_join.h>

namespace duckdb {

string AddHttpHostIfMissing(string url);

//! Strip the scheme (http:// or https://) from a URL string, returning the bare host+path
std::string_view StripScheme(std::string_view url ABSL_ATTRIBUTE_LIFETIME_BOUND);

struct IRCPathComponent {
private:
	IRCPathComponent(string raw_p, string encoded_p) : raw(std::move(raw_p)), encoded(std::move(encoded_p)) {
	}

public:
	static IRCPathComponent RegularComponent(std::string_view raw) {
		return IRCPathComponent(string(raw), StringUtil::URLEncode(raw));
	}
	static IRCPathComponent NamespaceComponent(const vector<string> &items, std::string_view namespace_separator) {
		return IRCPathComponent(absl::StrJoin(items, namespace_separator),
		                        absl::StrJoin(items, StringUtil::URLEncode(namespace_separator),
		                                      [](string *out, const string &item) {
			                                      out->append(StringUtil::URLEncode(item));
		                                      }));
	}

public:
	const string raw;
	const string encoded;
};

class IRCEndpointBuilder {
public:
	IRCEndpointBuilder();
	void AddPathComponent(IRCPathComponent &&component);
	void AddPrefixComponents(const vector<string> &components);

	void SetHost(const string &host);
	const string &GetHost() const;

	void SetParam(const string &key, IRCPathComponent &&param);
	const unordered_map<string, IRCPathComponent> &GetParams() const;

	string GetURLEncoded() const;
	static IRCEndpointBuilder FromURL(const string &url);

	//! path components when querying. Like namespaces/tables etc.
	vector<IRCPathComponent> path_components;

private:
	string host;
	unordered_map<string, IRCPathComponent> params;
};

} // namespace duckdb
