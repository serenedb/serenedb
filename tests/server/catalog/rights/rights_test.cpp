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

#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/catalog/rights/rights.hpp"
#include "tests/server/catalog/objects.hpp"

namespace sdb::catalog {
namespace {

using test::Make;
using test::MakeColumn;
using test::MakeObject;
using test::Stored;
using Denial = PrivilegeCheck::Denial;

constexpr auto kAlice = Stored(1);
constexpr auto kBob = Stored(2);
constexpr auto kCarol = Stored(3);
constexpr auto kTeam = Stored(4);
constexpr auto kReaders = Stored(5);
constexpr auto kShop = Stored(10);
constexpr auto kOther = Stored(11);
constexpr auto kPublicSchemaOid = Stored(12);
constexpr auto kClosed = Stored(13);
constexpr auto kOrders = Stored(20);
constexpr auto kNote = Stored(21);
constexpr auto kPrice = Stored(22);
constexpr auto kIndex = Stored(23);
constexpr auto kSecretTable = Stored(24);
constexpr auto kAllStats = static_cast<Oid>(
  duckdb::PredefinedRoleOid(duckdb::RoleCapability::ReadAllStats));

ObjectPtr Role(Oid oid, std::string name, RoleOption options) {
  RoleDefinition role;
  role.options = options;
  return Make(oid, 0, std::move(name), std::move(role), 0);
}

ObjectPtr Member(Oid oid, Oid role, Oid member, bool inherit = true,
                 bool set = true, bool admin = false) {
  MembershipDefinition membership;
  membership.role = role;
  membership.member = member;
  membership.grantor = kBootstrapRole;
  membership.inherit_option = inherit;
  membership.set_option = set;
  membership.admin_option = admin;
  return Make(oid, 0, "", membership, 0);
}

ObjectPtr WithGrants(Object object, std::vector<Grant> grants) {
  object.header.grants_given = true;
  object.header.grants = std::move(grants);
  return std::make_shared<const Object>(std::move(object));
}

Object OrdersTable() {
  TableDefinition table;
  table.columns = {MakeColumn(kNote, "note"), MakeColumn(kPrice, "price")};
  auto orders =
    MakeObject(kOrders, kPublicSchemaOid, "orders", std::move(table), kAlice);
  orders.header.parts = {
    {.oid = kNote, .grants = {{.role = kBob, .rights = AclMode::Update}}}};
  return orders;
}

ObjectPtr Orders(std::vector<Grant> grants = {
                   {.role = kReaders, .rights = AclMode::Select}}) {
  grants.append_range(OwnGrants(Kind::Table, kAlice));
  return WithGrants(OrdersTable(), std::move(grants));
}

std::vector<ObjectPtr> Everything() {
  return {
    Role(kBootstrapRole, "postgres", RoleOption::Superuser),
    Role(kAlice, "alice", RoleOption::Login),
    Role(kBob, "bob", RoleOption::Login),
    Role(kCarol, "carol", RoleOption::Login | RoleOption::CreateRole),
    Role(kTeam, "team", RoleOption::None),
    Role(kReaders, "readers", RoleOption::None),
    Member(Stored(30), kReaders, kTeam),
    Member(Stored(31), kTeam, kBob),
    Member(Stored(32), kReaders, kCarol, false, true, true),
    Make<DatabaseDefinition>(kShop, 0, "shop", {}, kAlice),
    WithGrants(MakeObject<DatabaseDefinition>(kOther, 0, "other", {}, kCarol),
               {}),
    WithGrants(
      MakeObject<SchemaDefinition>(kPublicSchemaOid, kShop, "public", {},
                                   kDatabaseOwner),
      {{.role = kPublic, .rights = AclMode::Usage},
       {.role = kDatabaseOwner, .rights = AclMode::Usage | AclMode::Create}}),
    Make<SchemaDefinition>(kClosed, kShop, "closed", {}, kCarol),
    Orders(),
    Make<IndexDefinition>(kIndex, kOrders, "orders_note", {}, 0),
    Make<TableDefinition>(kSecretTable, kClosed, "secret", {}, kCarol),
  };
}

class RightsTest : public ::testing::Test {
 protected:
  static VersionPtr With(const VersionPtr& version, ObjectPtr object) {
    return version->With(Operations{Put{std::move(object)}});
  }

  CatalogView View(VersionPtr newest = nullptr) const {
    return {_stored, std::make_shared<const CatalogVersion>(),
            newest ? newest : _stored};
  }

  static const RoleAccess& RoleOf(const CatalogView& view, Oid role) {
    return *view.Role(role, kShop);
  }

  Denial Ask(Oid role, Oid object, AclMode use) const {
    const auto view = View();
    return Check(view, RoleOf(view, role), view.Get(object), use).Why();
  }

  const VersionPtr _stored = test::VersionOf(Everything());
};

TEST_F(RightsTest, RolesReachEachOtherByOptions) {
  const auto& roles = _stored->Roles();
  const auto& bob = *roles.Find(kBob);
  EXPECT_TRUE(bob.Uses(kTeam));
  EXPECT_TRUE(bob.Uses(kReaders));
  EXPECT_TRUE(bob.CanSet(kReaders));
  EXPECT_FALSE(bob.AdminOf(kReaders));
  EXPECT_FALSE(bob.Uses(kAlice));
  const auto& carol = *roles.Find(kCarol);
  EXPECT_FALSE(carol.Uses(kReaders));
  EXPECT_TRUE(carol.BelongsTo(kReaders));
  EXPECT_TRUE(carol.CanSet(kReaders));
  EXPECT_TRUE(carol.AdminOf(kReaders));
  EXPECT_TRUE(roles.Find(kBootstrapRole)->superuser);
  EXPECT_TRUE(roles.Find(kBootstrapRole)->MemberOf(kAlice));
  EXPECT_EQ(roles.Find(Stored(99)), nullptr);
}

TEST_F(RightsTest, TheOwnerOfADatabaseIsItsOwnerRole) {
  const auto& roles = _stored->Roles();
  EXPECT_TRUE(roles.Find(kAlice, kShop)->Uses(kDatabaseOwner));
  EXPECT_FALSE(roles.Find(kAlice, kOther)->Uses(kDatabaseOwner));
  EXPECT_TRUE(roles.Find(kCarol, kOther)->Uses(kDatabaseOwner));
  EXPECT_FALSE(roles.Find(kBob, kShop)->Uses(kDatabaseOwner));
  EXPECT_EQ(Ask(kAlice, kPublicSchemaOid, AclMode::Create), Denial::None);
  EXPECT_EQ(Ask(kBob, kPublicSchemaOid, AclMode::Create), Denial::Privilege);
}

TEST_F(RightsTest, AGrantToTheOwnerRoleReachesTheOwnerOfTheDatabase) {
  const auto version = With(
    _stored,
    WithGrants(MakeObject<DatabaseDefinition>(kOther, 0, "other", {}, kCarol),
               {{.role = kDatabaseOwner, .rights = AclMode::Connect}}));
  const CatalogView view{version, std::make_shared<const CatalogVersion>(),
                         version};
  const auto connects = [&](Oid role) {
    return static_cast<bool>(Check(view, *view.Role(role, kOther),
                                   view.Get(kOther), AclMode::Connect));
  };
  EXPECT_TRUE(connects(kCarol));
  EXPECT_FALSE(connects(kBob));
  EXPECT_FALSE(connects(kAlice));
}

TEST_F(RightsTest, OnlyTheOwnerOfADatabaseBecomesItsOwnerRole) {
  const auto view = View();
  const auto becomes = [&](Oid role, Oid database) {
    return static_cast<bool>(Check(view, *view.Role(role, database),
                                   view.Get(kDatabaseOwner), AclMode::SetRole));
  };
  EXPECT_TRUE(becomes(kAlice, kShop));
  EXPECT_FALSE(becomes(kAlice, kOther));
  EXPECT_TRUE(becomes(kCarol, kOther));
  EXPECT_FALSE(becomes(kBob, kShop));
}

TEST_F(RightsTest, TheOwnerRoleOfADatabaseIsNobodyInAnother) {
  constexpr auto kThird = Stored(14);
  constexpr auto kOfOther = Stored(15);
  constexpr auto kOfThird = Stored(16);
  const auto schema = [](Oid oid, Oid database) {
    return Make<SchemaDefinition>(oid, database, "public", {}, kDatabaseOwner);
  };
  const auto version = _stored->With(Operations{
    Put{Make<DatabaseDefinition>(kThird, 0, "third", {}, kAlice)},
    Put{schema(kOfOther, kOther)},
    Put{schema(kOfThird, kThird)},
  });
  const CatalogView view{version, std::make_shared<const CatalogVersion>(),
                         version};
  const auto creates = [&](Oid database, Oid in) {
    return static_cast<bool>(Check(view, *view.Role(kDatabaseOwner, database),
                                   view.Get(in), AclMode::Create));
  };
  EXPECT_TRUE(creates(kShop, kPublicSchemaOid));
  EXPECT_FALSE(creates(kShop, kOfOther));
  EXPECT_FALSE(creates(kShop, kOfThird));
  EXPECT_TRUE(creates(kOther, kOfOther));
  EXPECT_TRUE(creates(kThird, kOfThird));
  EXPECT_FALSE(creates(0, kPublicSchemaOid));

  const auto& acting = *view.Role(kDatabaseOwner, kShop);
  EXPECT_EQ(&view.Roles().In(acting, kShop), &acting);
  EXPECT_EQ(&view.Roles().In(acting, 0), &acting);
  EXPECT_TRUE(view.Roles().In(acting, kOther).IsNobody());
  EXPECT_TRUE(view.Roles().In(acting, kThird).IsNobody());
}

TEST_F(RightsTest, TheOwnerRoleStaysItselfInADatabaseOfTheSession) {
  constexpr auto kMine = test::OfSession(10);
  constexpr auto kOfMine = test::OfSession(11);
  const CatalogView view{
    _stored,
    test::VersionOf({
      Make<DatabaseDefinition>(kMine, 0, "mine", {}, kDatabaseOwner),
      Make<SchemaDefinition>(kOfMine, kMine, "public", {}, kDatabaseOwner),
    }),
    _stored};
  const auto creates = [&](Oid role, Oid login) {
    return static_cast<bool>(
      Check(view, *view.Role(role, login), view.Get(kOfMine), AclMode::Create));
  };
  EXPECT_TRUE(creates(kDatabaseOwner, kShop));
  EXPECT_TRUE(creates(kAlice, kShop));
  EXPECT_FALSE(creates(kAlice, kOther));
  EXPECT_FALSE(creates(kBob, kShop));
}

TEST_F(RightsTest, TheOwnerRoleOwnsOnlyWhatIsInADatabase) {
  const auto view = View();
  EXPECT_NO_THROW(
    RequireMayOwn(kDatabaseOwner, view.Get(kPublicSchemaOid).header));
  EXPECT_NO_THROW(RequireMayOwn(
    kDatabaseOwner, Header{.oid = test::OfSession(1), .kind = Kind::Server}));
  EXPECT_NO_THROW(RequireMayOwn(kAlice, view.Get(kShop).header));
  try {
    RequireMayOwn(kDatabaseOwner, view.Get(kShop).header);
    FAIL();
  } catch (const irs::SqlException& error) {
    EXPECT_EQ(error.error().errcode, ERRCODE_INVALID_OBJECT_DEFINITION);
    EXPECT_EQ(error.message(),
              "role \"pg_database_owner\" cannot own a database");
  }
}

TEST_F(RightsTest, ADatabaseThatChangesItsOwner) {
  const auto stored = _stored->With(Operations{
    Put{Member(Stored(33), kAlice, kBob)},
    Put{Member(Stored(34), kCarol, kBob)},
  });
  const CatalogView view{
    stored, std::make_shared<const CatalogVersion>(),
    With(stored, Make<DatabaseDefinition>(kShop, 0, "shop", {}, kCarol))};
  const auto creates = [&](Oid role) {
    return static_cast<bool>(Check(
      view, RoleOf(view, role), view.Get(kPublicSchemaOid), AclMode::Create));
  };
  EXPECT_TRUE(creates(kBob));
  EXPECT_TRUE(creates(kDatabaseOwner));
  EXPECT_FALSE(creates(kAlice));
  EXPECT_FALSE(creates(kCarol));
  EXPECT_TRUE(RoleOf(view, kBob).Uses(kDatabaseOwner));
  EXPECT_FALSE(RoleOf(view, kCarol).Uses(kDatabaseOwner));
}

TEST_F(RightsTest, OwnersGrantsAndMembershipsGiveRights) {
  EXPECT_EQ(Ask(kAlice, kOrders, AclMode::Select | AclMode::Own), Denial::None);
  EXPECT_EQ(Ask(kBob, kOrders, AclMode::Select), Denial::None);
  EXPECT_EQ(Ask(kBob, kIndex, AclMode::Select), Denial::None);
  EXPECT_EQ(Ask(kBob, kOrders, AclMode::Insert), Denial::Privilege);
  EXPECT_EQ(Ask(kBob, kOrders, AclMode::Own), Denial::NotOwner);
  EXPECT_EQ(Ask(kBob, kIndex, AclMode::Own), Denial::NotOwner);
  EXPECT_EQ(Ask(kCarol, kOrders, AclMode::Select), Denial::Privilege);
  EXPECT_EQ(Ask(kBootstrapRole, kOrders, AclMode::Delete | AclMode::Own),
            Denial::None);
  EXPECT_EQ(Ask(kBob, kShop, AclMode::Connect), Denial::None);
  EXPECT_EQ(Ask(kBob, kShop, AclMode::Create), Denial::Privilege);
  EXPECT_EQ(Ask(kBob, kReaders, AclMode::SetRole), Denial::None);
  EXPECT_EQ(Ask(kBob, kAlice, AclMode::SetRole), Denial::NoSetRole);
  EXPECT_EQ(Ask(kBob, kReaders, AclMode::Own), Denial::NoCreateRole);
  EXPECT_EQ(Ask(kCarol, kBob, AclMode::Own), Denial::NoAdminOption);
  EXPECT_EQ(Ask(kCarol, kReaders, AclMode::Own), Denial::None);
  EXPECT_EQ(Ask(kCarol, kBootstrapRole, AclMode::Own), Denial::SuperuserRole);
}

TEST_F(RightsTest, SomeOrAllOfTheRights) {
  const auto both = AclMode::Select | AclMode::Insert;
  EXPECT_EQ(Ask(kBob, kOrders, both), Denial::Privilege);
  EXPECT_EQ(Ask(kBob, kOrders, both | AclMode::Any), Denial::None);
  EXPECT_EQ(Ask(kBob, kOrders, AclMode::Select | AclMode::GrantOption),
            Denial::Privilege);
  EXPECT_EQ(Ask(kAlice, kOrders, AclMode::Select | AclMode::GrantOption),
            Denial::None);
}

TEST_F(RightsTest, ColumnsHaveRightsOfTheirOwn) {
  const auto view = View();
  const auto& orders = view.Get(kOrders);
  const auto ask = [&](Oid role, std::vector<Oid> columns, AclMode use) {
    return static_cast<bool>(
      Check(view, RoleOf(view, role), orders, columns, use));
  };
  EXPECT_TRUE(ask(kBob, {kNote}, AclMode::Update));
  EXPECT_FALSE(ask(kBob, {kNote, kPrice}, AclMode::Update));
  EXPECT_TRUE(ask(kBob, {kNote, kPrice}, AclMode::Select));
  EXPECT_TRUE(ask(kBob, {}, AclMode::Update));
  EXPECT_FALSE(ask(kCarol, {}, AclMode::Update));
}

TEST_F(RightsTest, ARightHoldsInTheSnapshotAndInTheNewestVersion) {
  const auto ask = [&](const VersionPtr& newest, AclMode use) {
    const auto view = View(newest);
    return static_cast<bool>(
      Check(view, RoleOf(view, kBob), view.Get(kOrders), use));
  };
  EXPECT_TRUE(ask(_stored, AclMode::Select));
  EXPECT_FALSE(ask(With(_stored, Orders({})), AclMode::Select));
  EXPECT_FALSE(
    ask(With(_stored, Orders({{.role = kBob, .rights = AclMode::Insert}})),
        AclMode::Insert));
  EXPECT_FALSE(
    ask(_stored->With(Operations{Drop{Stored(31)}}), AclMode::Select));
  EXPECT_TRUE(ask(_stored->With(Operations{Drop{kOrders}, Drop{kIndex}}),
                  AclMode::Select));
  EXPECT_FALSE(ask(
    _stored->With(Operations{Drop{kOrders}, Drop{kIndex}, Drop{Stored(31)}}),
    AclMode::Select));
}

TEST_F(RightsTest, AnIndexLosesTheRightsThatItsTableLoses) {
  const auto reads = [&](const VersionPtr& newest) {
    const auto view = View(newest);
    return static_cast<bool>(
      Check(view, RoleOf(view, kBob), view.Get(kIndex), AclMode::Select));
  };
  EXPECT_TRUE(reads(_stored));
  EXPECT_FALSE(reads(With(_stored, Orders({}))));
}

TEST_F(RightsTest, ObjectsOfADroppedSchemaKeepTheirRights) {
  const auto view = View(
    _stored->With(Operations{Drop{kSecretTable}, Drop{kClosed}, Drop{kIndex}}));
  const auto sees = [&](Oid role, Oid object) {
    return Sees(view, RoleOf(view, role), view.Get(object));
  };
  EXPECT_TRUE(sees(kCarol, kSecretTable));
  EXPECT_FALSE(sees(kBob, kSecretTable));
  EXPECT_TRUE(sees(kBob, kIndex));
  EXPECT_FALSE(
    Check(view, RoleOf(view, kBob), view.Get(kSecretTable), AclMode::Select));
}

TEST_F(RightsTest, ARoleHasWhatBothVersionsGiveIt) {
  const auto session = std::make_shared<const CatalogVersion>();
  const auto carol = [&](RoleOption options) {
    return With(_stored, Role(kCarol, "carol", options));
  };
  const auto creates_roles = [&](const VersionPtr& stored,
                                 const VersionPtr& newest) {
    const CatalogView view{stored, session, newest};
    return static_cast<bool>(
      Check(RoleOf(view, kCarol), StatementRule::CreateRole));
  };
  const auto none = carol(RoleOption::Login);
  EXPECT_TRUE(creates_roles(_stored, _stored));
  EXPECT_FALSE(creates_roles(_stored, none));
  EXPECT_FALSE(creates_roles(none, _stored));

  const auto superuser = carol(RoleOption::Superuser);
  const auto writes = [&](const VersionPtr& stored, const VersionPtr& newest) {
    const CatalogView view{stored, session, newest};
    return static_cast<bool>(
      Check(view, RoleOf(view, kCarol), view.Get(kOrders), AclMode::Delete));
  };
  EXPECT_TRUE(writes(superuser, superuser));
  EXPECT_FALSE(writes(superuser, _stored));
  EXPECT_FALSE(writes(_stored, superuser));

  const auto member = With(_stored, Member(Stored(33), kAllStats, kCarol));
  const auto reads_stats = [&](const VersionPtr& stored,
                               const VersionPtr& newest) {
    const CatalogView view{stored, session, newest};
    return static_cast<bool>(
      Check(RoleOf(view, kCarol), duckdb::RoleCapability::ReadAllStats));
  };
  EXPECT_TRUE(reads_stats(member, member));
  EXPECT_FALSE(reads_stats(member, _stored));
  EXPECT_FALSE(reads_stats(_stored, member));

  const auto dropped = View(
    _stored->With(Operations{Drop{kTeam}, Drop{Stored(30)}, Drop{Stored(31)}}));
  EXPECT_FALSE(RoleOf(dropped, kBob).Uses(kReaders));
  EXPECT_FALSE(RoleOf(dropped, kTeam).Uses(kReaders));
  EXPECT_TRUE(RoleOf(dropped, kAlice).Uses(kDatabaseOwner));
  EXPECT_FALSE(RoleOf(dropped, kBob).Uses(kDatabaseOwner));
  const auto given =
    View(With(_stored, Make<DatabaseDefinition>(kShop, 0, "shop", {}, kCarol)));
  EXPECT_FALSE(RoleOf(given, kAlice).Uses(kDatabaseOwner));
  EXPECT_FALSE(RoleOf(given, kCarol).Uses(kDatabaseOwner));
}

TEST_F(RightsTest, ObjectsAreSeenThroughTheirSchema) {
  const auto view = View();
  const auto sees = [&](Oid role, Oid object) {
    return Sees(view, RoleOf(view, role), view.Get(object));
  };
  EXPECT_TRUE(sees(kBob, kOrders));
  EXPECT_TRUE(sees(kBob, kIndex));
  EXPECT_FALSE(sees(kBob, kClosed));
  EXPECT_FALSE(sees(kBob, kSecretTable));
  EXPECT_TRUE(sees(kCarol, kSecretTable));
  EXPECT_TRUE(sees(kBootstrapRole, kSecretTable));
  EXPECT_TRUE(sees(kBob, kShop));
  EXPECT_FALSE(sees(kBob, kOther));
}

TEST_F(RightsTest, TheActivityOfASessionIsSeenByItsRoleAndByReadersOfStats) {
  const auto version = With(_stored, Member(Stored(33), kAllStats, kCarol));
  const CatalogView view{version, std::make_shared<const CatalogVersion>(),
                         version};
  const auto sees = [&](Oid observer, Oid role) {
    return SeesActivityOf(view, RoleOf(view, observer), role, kShop);
  };
  EXPECT_TRUE(sees(kBob, kBob));
  EXPECT_TRUE(sees(kBob, kTeam));
  EXPECT_FALSE(sees(kBob, kAlice));
  EXPECT_TRUE(sees(kCarol, kAlice));
  EXPECT_FALSE(sees(kCarol, kBootstrapRole));
  EXPECT_TRUE(sees(kBootstrapRole, kAlice));
}

TEST_F(RightsTest, ErrorsNameTheObject) {
  const auto text = [&](Oid role, Oid object, AclMode use) -> std::string {
    const auto view = View();
    try {
      Check(view, RoleOf(view, role), view.Get(object), use).Require();
    } catch (const irs::SqlException& error) {
      EXPECT_EQ(error.error().errcode, ERRCODE_INSUFFICIENT_PRIVILEGE);
      return error.message();
    }
    return {};
  };
  EXPECT_EQ(text(kBob, kOrders, AclMode::Insert),
            "permission denied for table orders");
  EXPECT_EQ(text(kBob, kOrders, AclMode::Own), "must be owner of table orders");
  EXPECT_EQ(text(kBob, kIndex, AclMode::Own),
            "must be owner of index orders_note");
  EXPECT_EQ(text(kBob, kClosed, AclMode::Usage),
            "permission denied for schema closed");
  EXPECT_EQ(text(kBob, kAlice, AclMode::SetRole),
            "must be able to SET ROLE \"alice\"");
}

TEST_F(RightsTest, GrantsAreGivenAndTakenBack) {
  const auto& roles = _stored->Roles();
  auto grants = OwnGrants(Kind::Table, kAlice);
  const auto apply = [&](GrantChange change) {
    auto changed = grants;
    ApplyGrant(changed, change, kAlice, roles, kShop);
    grants = std::move(changed);
  };
  const auto rights_of = [&](Oid role) {
    auto rights = AclMode::NoRights;
    for (const auto& grant : grants) {
      if (grant.role == role) {
        rights |= grant.rights;
      }
    }
    return rights;
  };
  apply({
    .grantee = kBob,
    .grantor = kAlice,
    .rights = AclMode::Select | AclMode::Insert,
    .grant_option = true,
  });
  apply({.grantee = kCarol, .grantor = kBob, .rights = AclMode::Select});
  EXPECT_EQ(rights_of(kCarol), AclMode::Select);

  const GrantChange revoke{
    .grantee = kBob,
    .grantor = kAlice,
    .rights = AclMode::Select,
    .revoke = true,
  };
  try {
    apply(revoke);
    FAIL();
  } catch (const irs::SqlException& error) {
    EXPECT_EQ(error.error().errcode, ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST);
  }
  auto cascade = revoke;
  cascade.cascade = true;
  apply(cascade);
  EXPECT_EQ(rights_of(kBob), AclMode::Insert);
  EXPECT_EQ(rights_of(kCarol), AclMode::NoRights);

  apply({
    .grantee = kCarol,
    .grantor = kBob,
    .rights = AclMode::Insert,
    .grant_option = true,
  });
  try {
    apply({
      .grantee = kBob,
      .grantor = kCarol,
      .rights = AclMode::Insert,
      .grant_option = true,
    });
    FAIL();
  } catch (const irs::SqlException& error) {
    EXPECT_EQ(error.error().errcode, ERRCODE_INVALID_GRANT_OPERATION);
  }

  ReplaceOwner(grants, kAlice, kCarol);
  EXPECT_EQ(rights_of(kAlice), AclMode::NoRights);
  EXPECT_NE(rights_of(kCarol) & AclMode::Delete, AclMode::NoRights);
}

TEST_F(RightsTest, KeywordsOfPrivileges) {
  EXPECT_EQ(ParsePrivilege("select", Kind::Table), AclMode::Select);
  EXPECT_EQ(ParsePrivilege("TEMP", Kind::Database), AclMode::CreateTemp);
  EXPECT_EQ(ParsePrivilege("all", Kind::Schema),
            AclMode::Usage | AclMode::Create);
  EXPECT_EQ(ParsePrivilege("usage", Kind::Table), std::nullopt);
  EXPECT_EQ(ParsePrivilege("nothing", Kind::Table), std::nullopt);
}

TEST_F(RightsTest, DefaultPrivilegesOfANewObject) {
  DefaultPrivilegesDefinition privileges;
  privileges.role = kAlice;
  privileges.schema = kPublicSchemaOid;
  privileges.objects = Kind::Table;
  const auto version = With(
    _stored,
    WithGrants(MakeObject(Stored(40), kShop, "", privileges, 0),
               {{.role = kBob, .grantor = kAlice, .rights = AclMode::Select}}));
  const CatalogView view{version, std::make_shared<const CatalogVersion>(),
                         version};
  EXPECT_EQ(DefaultGrants(view, Kind::Table, kBob, kPublicSchemaOid),
            std::nullopt);
  EXPECT_EQ(DefaultGrants(view, Kind::Sequence, kAlice, kPublicSchemaOid),
            std::nullopt);
  const auto grants =
    DefaultGrants(view, Kind::Table, kAlice, kPublicSchemaOid);
  ASSERT_TRUE(grants);
  EXPECT_EQ(grants->size(), OwnGrants(Kind::Table, kAlice).size() + 1);
  EXPECT_EQ(grants->back().role, kBob);
}

}  // namespace
}  // namespace sdb::catalog
