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

unique_ptr<AlterInfo> AlterSubscriptionInfo::Copy() const {
	auto result = make_uniq<AlterSubscriptionInfo>(alter_subscription_type, GetQualifiedName().Name());
	result->SetQualifiedName(GetQualifiedName());
	result->connection = connection;
	result->publications = publications;
	result->options = options;
	result->new_name = new_name;
	return std::move(result);
}

string AlterSubscriptionInfo::ToString() const {
	const auto publication_list = [this] {
		return absl::StrJoin(publications, ",", [](string *out, const string &publication) {
			absl::StrAppend(out, " ", SQLIdentifier::ToString(publication));
		});
	};
	std::string_view action;
	string argument;
	bool with_options = false;
	switch (alter_subscription_type) {
	case AlterSubscriptionType::ENABLE:
		action = " ENABLE";
		break;
	case AlterSubscriptionType::DISABLE:
		action = " DISABLE";
		break;
	case AlterSubscriptionType::SET_CONNECTION:
		action = " CONNECTION ";
		argument = SQLString::ToString(connection);
		break;
	case AlterSubscriptionType::SET_PUBLICATION:
		action = " SET PUBLICATION";
		argument = publication_list();
		with_options = true;
		break;
	case AlterSubscriptionType::ADD_PUBLICATION:
		action = " ADD PUBLICATION";
		argument = publication_list();
		with_options = true;
		break;
	case AlterSubscriptionType::DROP_PUBLICATION:
		action = " DROP PUBLICATION";
		argument = publication_list();
		with_options = true;
		break;
	case AlterSubscriptionType::REFRESH_PUBLICATION:
		action = " REFRESH PUBLICATION";
		with_options = true;
		break;
	case AlterSubscriptionType::SKIP:
		action = " SKIP ";
		argument = RenderSubscriptionOptions(options);
		break;
	case AlterSubscriptionType::RENAME:
		action = " RENAME TO ";
		argument = SQLIdentifier::ToString(new_name);
		break;
	case AlterSubscriptionType::SET_OPTIONS:
		action = " SET ";
		argument = RenderSubscriptionOptions(options);
		break;
	}
	with_options = with_options && !options.empty();
	return absl::StrCat("ALTER SUBSCRIPTION ", SQLIdentifier::ToString(GetQualifiedName().Name()), action, argument,
	                    with_options ? " WITH " : "", with_options ? RenderSubscriptionOptions(options) : string(),
	                    ";");
}

} // namespace duckdb
