//===----------------------------------------------------------------------===//
//                         DuckDB
//
// catalog/rest/api/url_utils.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <string>
#include "iresearch/common/string_util.hpp"
#include <vector>
#include "iresearch/utils/containers/node_hash_map.hpp"

#include <absl/base/attributes.h>
#include <absl/strings/str_join.h>

namespace duckdb {

std::string AddHttpHostIfMissing(std::string url);

//! Strip the scheme (http:// or https://) from a URL string, returning the bare host+path
std::string_view StripScheme(std::string_view url ABSL_ATTRIBUTE_LIFETIME_BOUND);

struct IRCPathComponent {
private:
	IRCPathComponent(std::string raw_p, std::string encoded_p) : raw(std::move(raw_p)), encoded(std::move(encoded_p)) {
	}

public:
	static IRCPathComponent RegularComponent(std::string_view raw) {
		return IRCPathComponent(std::string(raw), StringUtil::URLEncode(raw));
	}
	static IRCPathComponent NamespaceComponent(const std::vector<std::string> &items, std::string_view namespace_separator) {
		return IRCPathComponent(absl::StrJoin(items, namespace_separator),
		                        absl::StrJoin(items, StringUtil::URLEncode(namespace_separator),
		                                      [](std::string *out, const std::string &item) {
			                                      out->append(StringUtil::URLEncode(item));
		                                      }));
	}

public:
	const std::string raw;
	const std::string encoded;
};

class IRCEndpointBuilder {
public:
	IRCEndpointBuilder();
	void AddPathComponent(IRCPathComponent &&component);
	void AddPrefixComponents(const std::vector<std::string> &components);

	void SetHost(const std::string &host);
	const std::string &GetHost() const;

	void SetParam(const std::string &key, IRCPathComponent &&param);
	const irs::containers::NodeHashMap<std::string, IRCPathComponent> &GetParams() const;

	std::string GetURLEncoded() const;
	static IRCEndpointBuilder FromURL(const std::string &url);

	//! path components when querying. Like namespaces/tables etc.
	std::vector<IRCPathComponent> path_components;

private:
	std::string host;
	irs::containers::NodeHashMap<std::string, IRCPathComponent> params;
};

} // namespace duckdb
