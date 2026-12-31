////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/parser/info/alter.hpp"

#include <absl/functional/overload.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/strip.h>

#include <magic_enum/magic_enum.hpp>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/catalog/search_path.hpp"
#include "server/parser/info/alter_object.hpp"
#include "server/parser/info/alter_role.hpp"
#include "server/parser/info/alter_table.hpp"
#include "server/parser/info/create_subscription.hpp"
#include "server/parser/info/grant.hpp"

namespace duckdb {
namespace {

std::string Quoted(std::span<const std::string> names) {
  return absl::StrJoin(names, ", ", SQLStringFormatter{});
}

std::string Alter(const AlterTarget& target, std::string_view action) {
  return absl::StrCat("ALTER ", target.ToString(), " ", action, ";");
}

std::string Rights(const ParsedGrant& grant) {
  if (grant.all) {
    return "ALL PRIVILEGES";
  }
  std::vector<std::string> items;
  for (const auto& privilege : sdb::catalog::kAclPrivileges) {
    if ((grant.rights & privilege.mode) != sdb::catalog::AclMode::NoRights) {
      items.emplace_back(privilege.keyword);
    }
    std::vector<Identifier> columns;
    for (const auto& column : grant.columns) {
      if ((column.rights & privilege.mode) != sdb::catalog::AclMode::NoRights) {
        columns.push_back(column.column);
      }
    }
    if (!columns.empty()) {
      items.push_back(absl::StrCat(
        privilege.keyword, " (",
        absl::StrJoin(columns, ", ", SQLIdentifierFormatter{}), ")"));
    }
  }
  return absl::StrJoin(items, ", ");
}

}  // namespace

std::string AlterTarget::ToString() const {
  return absl::StrCat(magic_enum::enum_name(type),
                      if_exists ? " IF EXISTS" : "", " ", object.ToString());
}

std::string RenameInfo::ToString() const {
  return Alter(target,
               absl::StrCat("RENAME TO ", SQLIdentifier::ToString(new_name)));
}

std::string SetSchemaInfo::ToString() const {
  return Alter(target,
               absl::StrCat("SET SCHEMA ", SQLIdentifier::ToString(schema)));
}

std::string SetOwnerInfo::ToString() const {
  return Alter(target, absl::StrCat("OWNER TO ", owner.ToString()));
}

std::string CommentInfo::ToString() const {
  const auto of = target.object.ToString();
  const auto on = [&] {
    if (!column.empty()) {
      return absl::StrCat("COLUMN ", of, ".", SQLIdentifier::ToString(column));
    }
    if (!constraint.empty()) {
      return absl::StrCat(
        "CONSTRAINT ", SQLIdentifier::ToString(constraint), " ON ",
        target.type == ObjectType::Domain ? "DOMAIN " : "", of);
    }
    return table.empty()
             ? target.ToString()
             : absl::StrCat(target.ToString(), " ON ", table.ToString());
  }();
  return absl::StrCat("COMMENT ON ", on, " IS ",
                      comment.empty() ? "NULL" : SQLString::ToString(comment),
                      ";");
}

std::string AlterTableInfo::ToString(const Action& action) {
  const auto path = [](const Path& names) {
    return IdentifierPathToSQL(names);
  };
  return std::visit(
    absl::Overload{
      [&](const AddColumn& add) {
        auto sql =
          absl::StrCat("ADD COLUMN ", add.if_not_exists ? "IF NOT EXISTS " : "",
                       path(add.parent), add.parent.empty() ? "" : ".",
                       add.column.ToString());
        for (const auto& constraint : add.constraints) {
          absl::StrAppend(&sql, " ",
                          constraint.ToString(ParsedConstraint::Place::Column));
        }
        return sql;
      },
      [&](const DropColumn& drop) {
        return absl::StrCat("DROP COLUMN ", drop.if_exists ? "IF EXISTS " : "",
                            path(drop.column), drop.cascade ? " CASCADE" : "");
      },
      [&](const RenameColumn& rename) {
        return absl::StrCat("RENAME COLUMN ", path(rename.column), " TO ",
                            SQLIdentifier::ToString(rename.new_name));
      },
      [&](const SetColumnType& set) {
        return absl::StrCat(
          "ALTER COLUMN ", path(set.column), " TYPE",
          set.type ? absl::StrCat(" ", set.type->ToString()) : std::string{},
          set.expression ? " USING " : "",
          set.expression ? set.expression->ToString() : std::string{});
      },
      [&](const SetDefault& set) {
        return absl::StrCat("ALTER COLUMN ", path(set.column),
                            set.value ? " SET DEFAULT " : " DROP DEFAULT",
                            set.value ? set.value->ToString() : std::string{});
      },
      [&](const SetNotNull& set) {
        return absl::StrCat("ALTER COLUMN ", path(set.column),
                            set.not_null ? " SET" : " DROP", " NOT NULL");
      },
      [&](const AddIdentity& add) {
        return absl::StrCat("ALTER COLUMN ", path(add.column), " ADD ",
                            add.identity.ToString());
      },
      [&](const SetIdentity& set) {
        return absl::StrCat("ALTER COLUMN ", path(set.column),
                            set.kind ? " SET GENERATED " : "",
                            set.kind ? ParsedIdentity::ToString(*set.kind) : "",
                            set.change.ToString(" SET "));
      },
      [&](const DropIdentity& drop) {
        return absl::StrCat("ALTER COLUMN ", path(drop.column),
                            " DROP IDENTITY",
                            drop.if_exists ? " IF EXISTS" : "");
      },
      [&](const SetCompression& set) {
        const bool given = set.compression != CompressionType::COMPRESSION_AUTO;
        return absl::StrCat(
          "ALTER COLUMN ", SQLIdentifier::ToString(set.column),
          " SET COMPRESSION ",
          given ? CompressionTypeToString(set.compression) : "DEFAULT",
          given && set.level != 0
            ? absl::StrCat("(compression_level = ", set.level, ")")
            : std::string{});
      },
      [&](const AddConstraint& add) {
        return absl::StrCat(
          "ADD ", add.constraint.ToString(ParsedConstraint::Place::Alone));
      },
      [&](const ValidateConstraint& validate) {
        return absl::StrCat("VALIDATE CONSTRAINT ",
                            SQLIdentifier::ToString(validate.name));
      },
      [&](const DropConstraint& drop) {
        return absl::StrCat(
          "DROP CONSTRAINT ", drop.if_exists ? "IF EXISTS " : "",
          SQLIdentifier::ToString(drop.name), drop.cascade ? " CASCADE" : "");
      },
      [&](const AlterConstraint& alter) {
        return absl::StrCat("ALTER CONSTRAINT ",
                            SQLIdentifier::ToString(alter.name),
                            alter.check_mode == ConstraintCheckMode::DEFAULT
                              ? " NOT DEFERRABLE"
                              : AttributesOf(alter.check_mode));
      },
      [&](const RenameConstraint& rename) {
        return absl::StrCat("RENAME CONSTRAINT ",
                            SQLIdentifier::ToString(rename.name), " TO ",
                            SQLIdentifier::ToString(rename.new_name));
      },
      [&](const SetTriggerFiring& set) {
        const auto verb = [&] -> std::string_view {
          switch (set.firing) {
            case TriggerFiring::ORIGIN:
              return "ENABLE TRIGGER ";
            case TriggerFiring::REPLICA:
              return "ENABLE REPLICA TRIGGER ";
            case TriggerFiring::ALWAYS:
              return "ENABLE ALWAYS TRIGGER ";
            case TriggerFiring::DISABLED:
              return "DISABLE TRIGGER ";
          }
        }();
        return absl::StrCat(verb, set.trigger.empty()
                                    ? "ALL"
                                    : SQLIdentifier::ToString(set.trigger));
      },
      [&](const SetSort& set) {
        return set.sort.empty()
                 ? "RESET SORTED BY"
                 : absl::StrCat(
                     "SET SORTED BY (",
                     absl::StrJoin(set.sort, ", ", ToStringFormatter{}), ")");
      },
      [&](const SetPartition& set) {
        return set.partition.empty()
                 ? "RESET PARTITIONED BY"
                 : absl::StrCat(
                     "SET PARTITIONED BY (",
                     absl::StrJoin(set.partition, ", ", ToStringFormatter{}),
                     ")");
      },
      [&](const SetOptions& set) {
        return absl::StrCat("SET (", duckdb::ToString(set.options), ")");
      },
      [&](const ResetOptions& reset) {
        return absl::StrCat("RESET (", Quoted(reset.names), ")");
      },
    },
    action);
}

std::string AlterTableInfo::ToString() const {
  return Alter(
    target,
    absl::StrJoin(actions, ", ", [](std::string* out, const Action& action) {
      out->append(ToString(action));
    }));
}

std::string AlterRoleInfo::ToString() const {
  return absl::StrCat("ALTER ROLE ", role.ToString(), " WITH",
                      attributes.ToString(), ";");
}

std::string SettingChange::ToString() const {
  if (from_current) {
    return absl::StrCat("SET ", SQLIdentifier::ToString(name), " FROM CURRENT");
  }
  if (!value) {
    return absl::StrCat("RESET ", SQLIdentifier::ToString(name));
  }
  const auto path = name == "search_path"
                      ? sdb::catalog::ParseSearchPath(*value)
                      : sdb::catalog::SearchPath{};
  return absl::StrCat(
    "SET ", SQLIdentifier::ToString(name), " TO ",
    path.entries.empty()
      ? SQLString::ToString(*value)
      : absl::StrJoin(
          path.entries, ", ",
          [](std::string* out, const sdb::catalog::PathEntry& entry) {
            if (entry.place.empty()) {
              out->append(SQLString::ToString(entry.schema));
            } else {
              absl::StrAppend(out, SQLIdentifier::ToString(entry.place), ".",
                              SQLIdentifier::ToString(entry.schema));
            }
          }));
}

std::string AlterSettingsInfo::ToString() const {
  auto sql = std::string{"ALTER "};
  if (all_roles || !role.empty()) {
    absl::StrAppend(&sql, "ROLE ", all_roles ? "ALL" : role.ToString(),
                    database.empty() ? "" : " IN ");
  }
  if (!database.empty()) {
    absl::StrAppend(&sql, "DATABASE ", SQLIdentifier::ToString(database));
  }
  return absl::StrCat(
    sql, " ",
    reset_all ? "RESET ALL" : absl::StrJoin(changes, " ", ToStringFormatter{}),
    ";");
}

std::string MembershipInfo::ToString() const {
  if (group) {
    return absl::StrCat("ALTER GROUP ", RoleSpec::ToString(roles),
                        revoke ? " DROP USER " : " ADD USER ",
                        RoleSpec::ToString(members), ";");
  }
  std::string option_for;
  std::vector<std::string> with;
  const auto add = [&](const std::optional<bool>& option,
                       std::string_view keyword) {
    if (option && revoke) {
      option_for = absl::StrCat(keyword, " OPTION FOR ");
    } else if (option) {
      with.push_back(absl::StrCat(keyword, *option ? " TRUE" : " FALSE"));
    }
  };
  add(admin_option, "ADMIN");
  add(inherit_option, "INHERIT");
  add(set_option, "SET");
  return absl::StrCat(
    revoke ? "REVOKE " : "GRANT ", option_for, RoleSpec::ToString(roles),
    revoke ? " FROM " : " TO ", RoleSpec::ToString(members),
    with.empty() ? "" : " WITH ", absl::StrJoin(with, ", "),
    granted_by.empty() ? "" : " GRANTED BY ",
    granted_by.empty() ? std::string{} : granted_by.ToString(),
    revoke && cascade ? " CASCADE" : "", ";");
}

std::string AlterOwnedInfo::ToString() const {
  if (new_owner) {
    return absl::StrCat("REASSIGN OWNED BY ", RoleSpec::ToString(roles), " TO ",
                        new_owner->ToString(), ";");
  }
  return absl::StrCat("DROP OWNED BY ", RoleSpec::ToString(roles),
                      cascade ? " CASCADE" : "", ";");
}

std::string ParsedGrant::ToString(std::string_view on,
                                  const RoleSpec& granted_by) const {
  return absl::StrCat(
    revoke ? "REVOKE " : "GRANT ",
    revoke && grant_option ? "GRANT OPTION FOR " : "", Rights(*this), " ON ",
    on, revoke ? " FROM " : " TO ", RoleSpec::ToString(grantees),
    !revoke && grant_option ? " WITH GRANT OPTION" : "",
    granted_by.empty() ? "" : " GRANTED BY ",
    granted_by.empty() ? std::string{} : granted_by.ToString(),
    revoke && cascade ? " CASCADE" : "", ";");
}

std::string GrantInfo::ToString() const {
  return grant.ToString(
    absl::StrCat(all_in_schema ? "ALL " : "",
                 type == ObjectType::Server ? std::string_view{"FOREIGN SERVER"}
                                            : magic_enum::enum_name(type),
                 all_in_schema ? "S IN SCHEMA " : " ",
                 duckdb::ToString(objects)),
    granted_by);
}

std::string DefaultPrivilegesInfo::ToString() const {
  auto sql = std::string{"ALTER DEFAULT PRIVILEGES "};
  if (!roles.empty()) {
    absl::StrAppend(&sql, "FOR ROLE ", RoleSpec::ToString(roles), " ");
  }
  if (!schemas.empty()) {
    absl::StrAppend(&sql, "IN SCHEMA ",
                    absl::StrJoin(schemas, ", ", ToStringFormatter{}), " ");
  }
  return absl::StrCat(
    sql,
    grant.ToString(absl::StrCat(magic_enum::enum_name(type), "S"), RoleSpec{}));
}

std::string AlterIndexInfo::ToString() const {
  if (set.empty()) {
    return Alter(target, absl::StrCat("RESET (", Quoted(reset), ")"));
  }
  return Alter(target, absl::StrCat("SET (", duckdb::ToString(set), ")"));
}

std::string AlterSequenceInfo::ToString() const {
  return Alter(target, absl::StripPrefix(change.ToString(), " "));
}

std::string AlterFunctionInfo::ToString() const {
  return Alter(target, absl::StripPrefix(attributes.ToString(), " "));
}

std::string AlterDomainInfo::ToString() const {
  return Alter(
    target,
    std::visit(
      absl::Overload{
        [](const SetDefault& set) {
          return set.value ? absl::StrCat("SET DEFAULT ", set.value->ToString())
                           : "DROP DEFAULT";
        },
        [](const DropNotNull&) { return std::string{"DROP NOT NULL"}; },
        [](const AddConstraint& add) {
          return absl::StrCat(
            "ADD ", add.constraint.ToString(ParsedConstraint::Place::Alone));
        },
        [](const DropConstraint& drop) {
          return absl::StrCat("DROP CONSTRAINT ",
                              drop.if_exists ? "IF EXISTS " : "",
                              SQLIdentifier::ToString(drop.name));
        },
        [](const RenameConstraint& rename) {
          return absl::StrCat("RENAME CONSTRAINT ",
                              SQLIdentifier::ToString(rename.name), " TO ",
                              SQLIdentifier::ToString(rename.new_name));
        },
      },
      action));
}

std::string AlterEnumInfo::ToString() const {
  return Alter(
    target, std::visit(absl::Overload{
                         [](const AddValue& add) {
                           auto text = absl::StrCat(
                             "ADD VALUE ",
                             add.if_not_exists ? "IF NOT EXISTS " : "",
                             SQLString::ToString(add.value));
                           if (add.neighbor) {
                             absl::StrAppend(
                               &text,
                               add.neighbor->place == Place::Before ? " BEFORE "
                                                                    : " AFTER ",
                               SQLString::ToString(add.neighbor->value));
                           }
                           return text;
                         },
                         [](const RenameValue& rename) {
                           return absl::StrCat(
                             "RENAME VALUE ", SQLString::ToString(rename.value),
                             " TO ", SQLString::ToString(rename.new_value));
                         },
                       },
                       action));
}

std::string AlterJobInfo::ToString() const {
  if (schedule) {
    return Alter(target, absl::StrCat("SET SCHEDULE ", schedule->ToString()));
  }
  return Alter(target, suspended ? "SUSPEND" : "RESUME");
}

std::string AlterSchemaInfo::ToString() const {
  return Alter(target, set.empty()
                         ? absl::StrCat("RESET (", Quoted(reset), ")")
                         : absl::StrCat("SET (", duckdb::ToString(set), ")"));
}

std::string AlterDatabaseInfo::ToString() const {
  return Alter(target, absl::StripPrefix(options.ToString(), " "));
}

std::string AlterServerInfo::ToString() const {
  return Alter(
    target, absl::StrCat(
              "OPTIONS (",
              absl::StrJoin(options, ", ",
                            [](std::string* out, const Option& option) {
                              absl::StrAppend(
                                out,
                                option.action == Action::Add   ? "ADD "
                                : option.action == Action::Set ? "SET "
                                                               : "DROP ",
                                SQLLabel::ToString(option.name));
                              if (option.action != Action::Drop) {
                                absl::StrAppend(
                                  out, " ", SQLString::ToString(option.value));
                              }
                            }),
              ")"));
}

std::string AlterSubscriptionInfo::ToString() const {
  const auto list = [&] {
    return absl::StrJoin(publications, ", ", SQLIdentifierFormatter{});
  };
  const auto with = [&] {
    return options.empty()
             ? std::string{}
             : absl::StrCat(" WITH (", duckdb::ToString(options), ")");
  };
  return Alter(target, [&] -> std::string {
    switch (action) {
      case Action::Enable:
        return "ENABLE";
      case Action::Disable:
        return "DISABLE";
      case Action::SetConnection:
        return absl::StrCat("CONNECTION ", SQLString::ToString(connection));
      case Action::SetPublication:
        return absl::StrCat("SET PUBLICATION ", list(), with());
      case Action::AddPublication:
        return absl::StrCat("ADD PUBLICATION ", list(), with());
      case Action::DropPublication:
        return absl::StrCat("DROP PUBLICATION ", list(), with());
      case Action::RefreshPublication:
        return absl::StrCat("REFRESH PUBLICATION", with());
      case Action::Skip:
        return absl::StrCat("SKIP (", duckdb::ToString(options), ")");
      case Action::SetOptions:
        return absl::StrCat("SET (", duckdb::ToString(options), ")");
    }
  }());
}

}  // namespace duckdb
