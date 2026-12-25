#include "iresearch/parser/parsed_data/alter_subscription_info.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

AlterSubscriptionInfo::AlterSubscriptionInfo(AlterSubscriptionType alter_subscription_type_p, Identifier name)
    : AlterInfo(AlterType::ALTER_SUBSCRIPTION, QualifiedName(std::move(name)), OnEntryNotFound::THROW_EXCEPTION),
      alter_subscription_type(alter_subscription_type_p) {
}

AlterSubscriptionInfo::AlterSubscriptionInfo()
    : AlterInfo(AlterType::ALTER_SUBSCRIPTION), alter_subscription_type(AlterSubscriptionType::ENABLE) {
}

std::unique_ptr<AlterInfo> AlterSubscriptionInfo::Copy() const {
	auto result = std::make_unique<AlterSubscriptionInfo>(alter_subscription_type, GetQualifiedName().Name());
	result->SetQualifiedName(GetQualifiedName());
	result->connection = connection;
	result->publications = publications;
	result->options = options;
	result->new_name = new_name;
	return std::move(result);
}

std::string AlterSubscriptionInfo::ToString() const {
	const auto publication_list = [this] {
		return absl::StrJoin(publications, ",", [](std::string *out, const std::string &publication) {
			absl::StrAppend(out, " ", SQLIdentifier::ToString(publication));
		});
	};
	const auto [action, argument, takes_options] = [&]() -> std::tuple<std::string_view, std::string, bool> {
		switch (alter_subscription_type) {
		case AlterSubscriptionType::ENABLE:
			return {" ENABLE", "", false};
		case AlterSubscriptionType::DISABLE:
			return {" DISABLE", "", false};
		case AlterSubscriptionType::SET_CONNECTION:
			return {" CONNECTION ", SQLString::ToString(connection), false};
		case AlterSubscriptionType::SET_PUBLICATION:
			return {" SET PUBLICATION", publication_list(), true};
		case AlterSubscriptionType::ADD_PUBLICATION:
			return {" ADD PUBLICATION", publication_list(), true};
		case AlterSubscriptionType::DROP_PUBLICATION:
			return {" DROP PUBLICATION", publication_list(), true};
		case AlterSubscriptionType::REFRESH_PUBLICATION:
			return {" REFRESH PUBLICATION", "", true};
		case AlterSubscriptionType::SKIP:
			return {" SKIP ", RenderSubscriptionOptions(options), false};
		case AlterSubscriptionType::RENAME:
			return {" RENAME TO ", SQLIdentifier::ToString(new_name), false};
		case AlterSubscriptionType::SET_OPTIONS:
			return {" SET ", RenderSubscriptionOptions(options), false};
		}
	}();
	const bool with_options = takes_options && !options.empty();
	return absl::StrCat("ALTER SUBSCRIPTION ", SQLIdentifier::ToString(GetQualifiedName().Name()), action, argument,
	                    with_options ? " WITH " : "", with_options ? RenderSubscriptionOptions(options) : std::string(),
	                    ";");
}

} // namespace duckdb
