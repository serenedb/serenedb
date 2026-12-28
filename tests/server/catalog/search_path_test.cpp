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

#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/catalog/search_path.hpp"

namespace sdb::catalog {
namespace {

using Type = PathEntry::Type;
using Entries = std::vector<PathEntry>;

TEST(SearchPathTest, ReadsEntriesLikePostgres) {
  const auto entries = [](std::string_view text) {
    return ParseSearchPath(text).entries;
  };
  EXPECT_EQ(entries(""), Entries{});
  EXPECT_EQ(entries("  "), Entries{});
  EXPECT_EQ(entries("a, B ,\"C d\""), (Entries{
                                        {.schema = "a"},
                                        {.schema = "b"},
                                        {.schema = "C d"},
                                      }));
  EXPECT_EQ(entries("\"$user\", public"),
            (Entries{
              {.schema = "$user", .type = Type::User},
              {.schema = "public"},
            }));
  EXPECT_EQ(entries("pg_temp, lake.sales"),
            (Entries{
              {.schema = "pg_temp", .type = Type::Temporary},
              {.place = "lake", .schema = "sales"},
            }));
  EXPECT_EQ(entries("\"a,b\", \"x\"\"y\".\"z.w\""),
            (Entries{
              {.schema = "a,b"},
              {.place = "x\"y", .schema = "z.w"},
            }));
}

TEST(SearchPathTest, RefusesWhatIsNoList) {
  for (const auto* text : {"a,,b", "a,", ",a", "\"open", "a b", "a.b.c", "."}) {
    try {
      ParseSearchPath(text);
      ADD_FAILURE() << text;
    } catch (const irs::SqlException& error) {
      EXPECT_EQ(error.error().errcode, ERRCODE_INVALID_PARAMETER_VALUE);
      EXPECT_EQ(error.error().errdetail, "List syntax is invalid.");
    }
  }
}

TEST(SearchPathTest, PrintsWhatItReads) {
  for (const auto* text :
       {"", "public", "\"$user\", public", "pg_temp, lake.sales",
        "\"Upper\", \"with space\", \"a.b\".\"c,d\"", "42, _x9, \"9x\"",
        "\"quote\"\"d\"", "\"user\", \"table\".data"}) {
    EXPECT_EQ(ToString(ParseSearchPath(text)), text);
  }
}

TEST(SearchPathTest, SessionObjectsComeFirstUnlessNamedLater) {
  const auto first = [](std::string_view text) {
    return SessionObjectsFirst(ParseSearchPath(text));
  };
  EXPECT_TRUE(first(""));
  EXPECT_TRUE(first("public"));
  EXPECT_TRUE(first("pg_temp, public"));
  EXPECT_TRUE(first("pg_temp, public, pg_temp"));
  EXPECT_FALSE(first("public, pg_temp"));
}

}  // namespace
}  // namespace sdb::catalog
