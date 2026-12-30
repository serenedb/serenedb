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

#include "iresearch/utils/error/sql_exception.hpp"
#include "server/session/connection.hpp"
#include "server/session/parse_iterator.hpp"

namespace duckdb::tests {
namespace {

using std::literals::string_view_literals::operator""sv;

struct Seed {
  int number;
  std::string_view sql;
};

void CheckEncodingError(std::string_view sql) {
  Connection connection;
  try {
    ParseIterator iterator{*connection.context, sql};
    FAIL() << "Invalid UTF-8 reached tokenization";
  } catch (const irs::CharacterNotInRepertoire& error) {
    EXPECT_TRUE(
      std::string_view{error.what()}.contains("Invalid UTF-8 in query"))
      << error.what();
  }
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

TEST(OssFuzzCorpusTest, invalid_utf8_precedes_repeated_array_suffixes) {
  std::string array =
    "CReATE TABLE n(\xe0\xb9\x84z\xff"
    "e\xe2\nar";
  for (int i = 0; i < 128; ++i) {
    array += "[][][][][][][][]";
  }
  CheckEncodingError(array);
}

}  // namespace
}  // namespace duckdb::tests
