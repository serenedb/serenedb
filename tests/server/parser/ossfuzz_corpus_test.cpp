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
#include <string_view>

#include "iresearch/utils/error/exception.hpp"
#include "server/session/connection.hpp"

namespace duckdb::tests {
namespace {

using std::literals::string_view_literals::operator""sv;

struct Seed {
  int number;
  std::string_view sql;
};

void CheckQuery(std::string_view sql) {
  Connection connection;
  auto result = connection.Query(sql);
  result->Complete();
  if (result->HasError()) {
    EXPECT_NE(result->GetErrorType(), ExceptionType::INTERNAL)
      << result->GetError();
    EXPECT_FALSE(result->GetError().contains("INTERNAL")) << result->GetError();
    EXPECT_FALSE(result->GetError().contains(
      "Unoptimized Result differs from original result!"))
      << result->GetError();
  }
  connection.Query("SELECT 1")->ThrowIfError();
}

TEST(OssFuzzCorpusTest, queries_do_not_report_internal_errors) {
  constexpr Seed kSeeds[] = {
    {2, "SElECT-+-170141183460469231731687303715884105728"},
    {3, "select-8e-8004"},
    {4, "seLect+inteRval''minute+pct+inte"},
    {12, "SElECT list''"},
    {13, "SELECT?[5e6]"},
    {16, "SELECT?GROUP BY 0,'          0E'"},
    {18, "SElECT?G"},
    {20, "sElecT round(.3333333333333333,~2)"},
    {26, "summarize select 6E844%1"},
    {28, "SElECT?GROUP BY'9223372036854775807.5',5555555555"},
    {34, "select''from currEnt_time"},
    {37, "SELECT list''"},
    {44, "SElECT-9223372036854775808/-1"},
    {45,
     "SELECT?GROUP By'-2e-9223372036854775808',gu1,e(),-6956900987455,0.,e"},
    {46, "SElECT?GROUP BY 1.,'2e-2147483648'"},
    {50, "select struct''"},
    {51, "Summarize select-170141183460469231731687303715884105728"},
    {52, "select(select(current_catalog(a)))"},
    {58, "SElect~170141183460469231731687303715884105727"},
    {59, "SELECT?46000000000066300137,?"},
  };
  for (const auto& [number, sql] : kSeeds) {
    SCOPED_TRACE(number);
    CheckQuery(sql);
  }
}

TEST(OssFuzzCorpusTest, malformed_commands_fail_before_execution) {
  constexpr Seed kSeeds[] = {{14, "copy''from''"},
                             {17, "checkpoint l"},
                             {48, "install''"},
                             {57, "install'.'"}};
  for (const auto& [number, sql] : kSeeds) {
    SCOPED_TRACE(number);
    Connection connection;
    auto command = connection.Prepare(sql);
    ASSERT_TRUE(command->HasError());
    EXPECT_NE(command->GetErrorObject().Type(), ExceptionType::INTERNAL)
      << command->GetError();
  }
}

void CheckEncodingError(std::string_view sql) {
  Connection connection;
  auto result = connection.Query(sql);
  ASSERT_TRUE(result->HasError());
  EXPECT_EQ(result->GetErrorType(), ExceptionType::PARSER)
    << result->GetError();
  EXPECT_TRUE(result->GetError().contains("Invalid UTF-8 in query"))
    << result->GetError();
}

TEST(OssFuzzCorpusTest, invalid_utf8_is_rejected_before_tokenization) {
  constexpr Seed kSeeds[] = {
    {1, "coPY \xff To stdin"},
    {5, "select\rct-et\runion\rselect-PPPP\xc2PPPPP"},
    {6, "pragma\n\n\n\xdcw(W1+2201"},
    {7, "reset \xff"},
    {8, "\n\npragma\n\xdc\x86(054000%%%%%%%%%%%*%%\x91\x8a\x93"},
    {9, "coPY                    \xff\xff\xff . \xff\xff\xff .\xff(\xff)To''"},
    {10, "SELECT(row()->\xff)"},
    {11, "CREATE TABLe \xff AS eXecute \xff;eXecute \xff"},
    {15, "pragma\ts(\x8ett(\x81).s.m.m.u.s.m.m.u."},
    {19, "\fcall\fn(\xff\x86\x86==\x9bg"},
    {21, "set\nt=-.18407697918642;set\nt=-5.00008888888888888\xda\xda"},
    {22, "select@F2052864ay[:]-as\xf9\xfd\xfd"},
    {23, ";deallocate\nall;deallocate\nal\xb0;deallocate\nall"},
    {25, "select\r\xee\xe5\xe5\xe5+\xea++++++++++++++"},
    {27, "SELECT 3\xec\xff\xff\xec\xff\xffn77"},
    {29, " execute S\xf7(B[:].l.u\xe2\x80\x8d.l.l.l.l.l[:]"},
    {30, "set \xff=?=?"},
    {31, "SELeCT?GROUP BY(\xbf\xbf\xbf\xbf=\xbf),(),ube(c),(),()"},
    {32, "select map(0,\xff)''"},
    {33, "\tcreate\n\n\nschema\n\xf1\xf8\xffop\x8f\x8f"},
    {35, "SELECT?GROUP BY(c0850705917true,twithrue,tr,E,\xfe\xff\xff"},
    {36,
     "SELECT?GROUP BY(ius\x99"
     "e/s\x95\x95\x95\x95ll)"},
    {38,
     "\n\n\n\nupdate\n\n\nset\nd\xf3"
     "et\n\nset"},
    {39, "SELECT?GROUP BY?,?043,42,9000,900000000000099999,3===\xfb,'"},
    {40, "pragma \xff=2,a"},
    {41, "Select \xff^alL(\xff)"},
    {42, "pragma\nF(@B::utinyint&&m\xbe&&rE&"},
    {43, "CREATE view \xff AS SelECT?"},
    {47, ":::::::::::::::::\xd8\x83\xed\xa3\x83"},
    {53, "SElECT(SELECT(\xff->\xff))"},
    {54, "seLect+-0\x9b\xf5\xff;deallocate\tprepare\rall\0\0"sv},
    {55, "SELECT(sElect''rl)\x97\x97\x97\x97list\xd9mad"},
    {56, "select+P\xce+*''from \xffti\xca,currEnt_time"},
    {60,
     "select*<=-0+>-2802001607176210611e-88000,0000000000000016484\xd0"
     "4\xd0\xcf"
     "e"},
    {62, "CREATE TABLE \xff AS execUte \xff(\xff>\xff~\xff~\xff)"},
    {64, "CREATE TABLE \xff(\xff \xff(7,7,7,7,7,7,7,7,7,7,\xff))"},
    {66, "pragma \xff=3,\xff=\xff"},
  };
  for (const auto& [number, sql] : kSeeds) {
    SCOPED_TRACE(number);
    CheckEncodingError(sql);
  }
}

TEST(OssFuzzCorpusTest,
     repeated_array_suffixes_field_access_and_set_operations) {
  std::string array =
    "CReATE TABLE n(\xe0\xb9\x84z\xff"
    "e\xe2\nar";
  std::string fields = "pragma\ts(\xef\xbf\xbdtt(\xef\xbf\xbd)";
  std::string except = "selecT-32768,120-0";
  for (int i = 0; i < 128; ++i) {
    array += "[][][][][][][][]";
    fields += ".s.m.m.u.s.m.m.u.s.m.m.m.u.s.s.m.m.u.x";
    except += " EXCEPT selecT-1,510 EXCEPT selecT-14623,2";
  }
  CheckEncodingError(array);
  CheckQuery(fields + ".xml&\xef\xbf\xbdx.truncx\xef\xbf\xbd)");
  CheckQuery(except + " EXCEPT selecT-1,18446744073709551870 E");
}

}  // namespace
}  // namespace duckdb::tests
