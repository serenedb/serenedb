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

#include <array>
#include <iresearch/common/vector_operations/unary_executor.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/utf8_utils.hpp>
#include <string>
#include <string_view>

#include "connector/functions/es_common.hpp"

namespace sdb::connector {
namespace {

struct Folding {
  std::string_view to;
  std::u32string_view from;
};

// What Elasticsearch's `asciifolding` filter makes of every character that it
// changes.
constexpr auto kFoldings = std::to_array<Folding>({
  {"!", U"\uFF01"},
  {"!!", U"\u203C"},
  {"!?", U"\u2049"},
  {"\"",
   U"\u00AB\u00BB\u201C\u201D\u201E\u2033\u2036\u275D\u275E\u276E\u276F\uFF02"},
  {"#", U"\uFF03"},
  {"$", U"\uFF04"},
  {"%", U"\u2052\uFF05"},
  {"&", U"\uFF06"},
  {"'", U"\u2018\u2019\u201A\u201B\u2032\u2035\u2039\u203A\u275B\u275C\uFF07"},
  {"(", U"\u207D\u208D\u2768\u276A\uFF08"},
  {"((", U"\u2E28"},
  {"(1)", U"\u2474"},
  {"(10)", U"\u247D"},
  {"(11)", U"\u247E"},
  {"(12)", U"\u247F"},
  {"(13)", U"\u2480"},
  {"(14)", U"\u2481"},
  {"(15)", U"\u2482"},
  {"(16)", U"\u2483"},
  {"(17)", U"\u2484"},
  {"(18)", U"\u2485"},
  {"(19)", U"\u2486"},
  {"(2)", U"\u2475"},
  {"(20)", U"\u2487"},
  {"(3)", U"\u2476"},
  {"(4)", U"\u2477"},
  {"(5)", U"\u2478"},
  {"(6)", U"\u2479"},
  {"(7)", U"\u247A"},
  {"(8)", U"\u247B"},
  {"(9)", U"\u247C"},
  {"(a)", U"\u249C"},
  {"(b)", U"\u249D"},
  {"(c)", U"\u249E"},
  {"(d)", U"\u249F"},
  {"(e)", U"\u24A0"},
  {"(f)", U"\u24A1"},
  {"(g)", U"\u24A2"},
  {"(h)", U"\u24A3"},
  {"(i)", U"\u24A4"},
  {"(j)", U"\u24A5"},
  {"(k)", U"\u24A6"},
  {"(l)", U"\u24A7"},
  {"(m)", U"\u24A8"},
  {"(n)", U"\u24A9"},
  {"(o)", U"\u24AA"},
  {"(p)", U"\u24AB"},
  {"(q)", U"\u24AC"},
  {"(r)", U"\u24AD"},
  {"(s)", U"\u24AE"},
  {"(t)", U"\u24AF"},
  {"(u)", U"\u24B0"},
  {"(v)", U"\u24B1"},
  {"(w)", U"\u24B2"},
  {"(x)", U"\u24B3"},
  {"(y)", U"\u24B4"},
  {"(z)", U"\u24B5"},
  {")", U"\u207E\u208E\u2769\u276B\uFF09"},
  {"))", U"\u2E29"},
  {"*", U"\u204E\uFF0A"},
  {"+", U"\u207A\u208A\uFF0B"},
  {",", U"\uFF0C"},
  {"-", U"\u2010\u2011\u2012\u2013\u2014\u207B\u208B\uFF0D"},
  {".", U"\uFF0E"},
  {"/", U"\u2044\uFF0F"},
  {"0", U"\u2070\u2080\u24EA\u24FF\uFF10"},
  {"1", U"\u00B9\u2081\u2460\u24F5\u2776\u2780\u278A\uFF11"},
  {"1.", U"\u2488"},
  {"10", U"\u2469\u24FE\u277F\u2789\u2793"},
  {"10.", U"\u2491"},
  {"11", U"\u246A\u24EB"},
  {"11.", U"\u2492"},
  {"12", U"\u246B\u24EC"},
  {"12.", U"\u2493"},
  {"13", U"\u246C\u24ED"},
  {"13.", U"\u2494"},
  {"14", U"\u246D\u24EE"},
  {"14.", U"\u2495"},
  {"15", U"\u246E\u24EF"},
  {"15.", U"\u2496"},
  {"16", U"\u246F\u24F0"},
  {"16.", U"\u2497"},
  {"17", U"\u2470\u24F1"},
  {"17.", U"\u2498"},
  {"18", U"\u2471\u24F2"},
  {"18.", U"\u2499"},
  {"19", U"\u2472\u24F3"},
  {"19.", U"\u249A"},
  {"2", U"\u00B2\u2082\u2461\u24F6\u2777\u2781\u278B\uFF12"},
  {"2.", U"\u2489"},
  {"20", U"\u2473\u24F4"},
  {"20.", U"\u249B"},
  {"3", U"\u00B3\u2083\u2462\u24F7\u2778\u2782\u278C\uFF13"},
  {"3.", U"\u248A"},
  {"4", U"\u2074\u2084\u2463\u24F8\u2779\u2783\u278D\uFF14"},
  {"4.", U"\u248B"},
  {"5", U"\u2075\u2085\u2464\u24F9\u277A\u2784\u278E\uFF15"},
  {"5.", U"\u248C"},
  {"6", U"\u2076\u2086\u2465\u24FA\u277B\u2785\u278F\uFF16"},
  {"6.", U"\u248D"},
  {"7", U"\u2077\u2087\u2466\u24FB\u277C\u2786\u2790\uFF17"},
  {"7.", U"\u248E"},
  {"8", U"\u2078\u2088\u2467\u24FC\u277D\u2787\u2791\uFF18"},
  {"8.", U"\u248F"},
  {"9", U"\u2079\u2089\u2468\u24FD\u277E\u2788\u2792\uFF19"},
  {"9.", U"\u2490"},
  {":", U"\uFF1A"},
  {";", U"\u204F\uFF1B"},
  {"<", U"\u276C\u2770\uFF1C"},
  {"=", U"\u207C\u208C\uFF1D"},
  {">", U"\u276D\u2771\uFF1E"},
  {"?", U"\uFF1F"},
  {"?!", U"\u2048"},
  {"??", U"\u2047"},
  {"@", U"\uFF20"},
  {"A",
   U"\u00C0\u00C1\u00C2\u00C3\u00C4\u00C5\u0100\u0102\u0104\u018F\u01CD\u01DE"
   U"\u01E0\u01FA\u0200\u0202\u0226\u023A\u1D00\u1E00\u1EA0\u1EA2\u1EA4\u1EA6"
   U"\u1EA8\u1EAA\u1EAC\u1EAE\u1EB0\u1EB2\u1EB4\u1EB6\u24B6\uFF21"},
  {"AA", U"\uA732"},
  {"AE", U"\u00C6\u01E2\u01FC\u1D01"},
  {"AO", U"\uA734"},
  {"AU", U"\uA736"},
  {"AV", U"\uA738\uA73A"},
  {"AY", U"\uA73C"},
  {"B", U"\u0181\u0182\u0243\u0299\u1D03\u1E02\u1E04\u1E06\u24B7\uFF22"},
  {"C",
   U"\u00C7\u0106\u0108\u010A\u010C\u0187\u023B\u0297\u1D04\u1E08\u24B8\uFF23"},
  {"D",
   U"\u00D0\u010E\u0110\u0189\u018A\u018B\u1D05\u1D06\u1E0A\u1E0C\u1E0E\u1E10"
   U"\u1E12\u24B9\uA779\uFF24"},
  {"DZ", U"\u01C4\u01F1"},
  {"Dz", U"\u01C5\u01F2"},
  {"E",
   U"\u00C8\u00C9\u00CA\u00CB\u0112\u0114\u0116\u0118\u011A\u018E\u0190\u0204"
   U"\u0206\u0228\u0246\u1D07\u1E14\u1E16\u1E18\u1E1A\u1E1C\u1EB8\u1EBA\u1EBC"
   U"\u1EBE\u1EC0\u1EC2\u1EC4\u1EC6\u24BA\u2C7B\uFF25"},
  {"F", U"\u0191\u1E1E\u24BB\uA730\uA77B\uA7FB\uFF26"},
  {"G",
   U"\u011C\u011E\u0120\u0122\u0193\u01E4\u01E5\u01E6\u01E7\u01F4\u0262\u029B"
   U"\u1E20\u24BC\uA77D\uA77E\uFF27"},
  {"H",
   U"\u0124\u0126\u021E\u029C\u1E22\u1E24\u1E26\u1E28\u1E2A\u24BD\u2C67\u2C75"
   U"\uFF28"},
  {"HV", U"\u01F6"},
  {"I",
   U"\u00CC\u00CD\u00CE\u00CF\u0128\u012A\u012C\u012E\u0130\u0196\u0197\u01CF"
   U"\u0208\u020A\u026A\u1D7B\u1E2C\u1E2E\u1EC8\u1ECA\u24BE\uA7FE\uFF29"},
  {"IJ", U"\u0132"},
  {"J", U"\u0134\u0248\u1D0A\u24BF\uFF2A"},
  {"K",
   U"\u0136\u0198\u01E8\u1D0B\u1E30\u1E32\u1E34\u24C0\u2C69\uA740\uA742\uA744"
   U"\uFF2B"},
  {"L",
   U"\u0139\u013B\u013D\u013F\u0141\u023D\u029F\u1D0C\u1E36\u1E38\u1E3A\u1E3C"
   U"\u24C1\u2C60\u2C62\uA746\uA748\uA780\uFF2C"},
  {"LJ", U"\u01C7"},
  {"LL", U"\u1EFA"},
  {"Lj", U"\u01C8"},
  {"M", U"\u019C\u1D0D\u1E3E\u1E40\u1E42\u24C2\u2C6E\uA7FD\uA7FF\uFF2D"},
  {"N",
   U"\u00D1\u0143\u0145\u0147\u014A\u019D\u01F8\u0220\u0274\u1D0E\u1E44\u1E46"
   U"\u1E48\u1E4A\u24C3\uFF2E"},
  {"NJ", U"\u01CA"},
  {"Nj", U"\u01CB"},
  {"O",
   U"\u00D2\u00D3\u00D4\u00D5\u00D6\u00D8\u014C\u014E\u0150\u0186\u019F\u01A0"
   U"\u01D1\u01EA\u01EC\u01FE\u020C\u020E\u022A\u022C\u022E\u0230\u1D0F\u1D10"
   U"\u1E4C\u1E4E\u1E50\u1E52\u1ECC\u1ECE\u1ED0\u1ED2\u1ED4\u1ED6\u1ED8\u1EDA"
   U"\u1EDC\u1EDE\u1EE0\u1EE2\u24C4\uA74A\uA74C\uFF2F"},
  {"OE", U"\u0152\u0276"},
  {"OO", U"\uA74E"},
  {"OU", U"\u0222\u1D15"},
  {"P", U"\u01A4\u1D18\u1E54\u1E56\u24C5\u2C63\uA750\uA752\uA754\uFF30"},
  {"Q", U"\u024A\u24C6\uA756\uA758\uFF31"},
  {"R",
   U"\u0154\u0156\u0158\u0210\u0212\u024C\u0280\u0281\u1D19\u1D1A\u1E58\u1E5A"
   U"\u1E5C\u1E5E\u24C7\u2C64\uA75A\uA782\uFF32"},
  {"S",
   U"\u015A\u015C\u015E\u0160\u0218\u1E60\u1E62\u1E64\u1E66\u1E68\u24C8\uA731"
   U"\uA785\uFF33"},
  {"SS", U"\u1E9E"},
  {"T",
   U"\u0162\u0164\u0166\u01AC\u01AE\u021A\u023E\u1D1B\u1E6A\u1E6C\u1E6E\u1E70"
   U"\u24C9\uA786\uFF34"},
  {"TH", U"\u00DE\uA766"},
  {"TZ", U"\uA728"},
  {"U",
   U"\u00D9\u00DA\u00DB\u00DC\u0168\u016A\u016C\u016E\u0170\u0172\u01AF\u01D3"
   U"\u01D5\u01D7\u01D9\u01DB\u0214\u0216\u0244\u1D1C\u1D7E\u1E72\u1E74\u1E76"
   U"\u1E78\u1E7A\u1EE4\u1EE6\u1EE8\u1EEA\u1EEC\u1EEE\u1EF0\u24CA\uFF35"},
  {"V", U"\u01B2\u0245\u1D20\u1E7C\u1E7E\u1EFC\u24CB\uA75E\uA768\uFF36"},
  {"VY", U"\uA760"},
  {"W", U"\u0174\u01F7\u1D21\u1E80\u1E82\u1E84\u1E86\u1E88\u24CC\u2C72\uFF37"},
  {"X", U"\u1E8A\u1E8C\u24CD\uFF38"},
  {"Y",
   U"\u00DD\u0176\u0178\u01B3\u0232\u024E\u028F\u1E8E\u1EF2\u1EF4\u1EF6\u1EF8"
   U"\u1EFE\u24CE\uFF39"},
  {"Z",
   U"\u0179\u017B\u017D\u01B5\u021C\u0224\u1D22\u1E90\u1E92\u1E94\u24CF\u2C6B"
   U"\uA762\uFF3A"},
  {"[", U"\u2045\u2772\uFF3B"},
  {"\\", U"\uFF3C"},
  {"]", U"\u2046\u2773\uFF3D"},
  {"^", U"\u2038\uFF3E"},
  {"_", U"\uFF3F"},
  {"a",
   U"\u00E0\u00E1\u00E2\u00E3\u00E4\u00E5\u0101\u0103\u0105\u01CE\u01DF\u01E1"
   U"\u01FB\u0201\u0203\u0227\u0250\u0259\u025A\u1D8F\u1D95\u1E01\u1E9A\u1EA1"
   U"\u1EA3\u1EA5\u1EA7\u1EA9\u1EAB\u1EAD\u1EAF\u1EB1\u1EB3\u1EB5\u1EB7\u2090"
   U"\u2094\u24D0\u2C65\u2C6F\uFF41"},
  {"aa", U"\uA733"},
  {"ae", U"\u00E6\u01E3\u01FD\u1D02"},
  {"ao", U"\uA735"},
  {"au", U"\uA737"},
  {"av", U"\uA739\uA73B"},
  {"ay", U"\uA73D"},
  {"b", U"\u0180\u0183\u0253\u1D6C\u1D80\u1E03\u1E05\u1E07\u24D1\uFF42"},
  {"c",
   U"\u00E7\u0107\u0109\u010B\u010D\u0188\u023C\u0255\u1E09\u2184\u24D2\uA73E"
   U"\uA73F\uFF43"},
  {"d",
   U"\u00F0\u010F\u0111\u018C\u0221\u0256\u0257\u1D6D\u1D81\u1D91\u1E0B\u1E0D"
   U"\u1E0F\u1E11\u1E13\u24D3\uA77A\uFF44"},
  {"db", U"\u0238"},
  {"dz", U"\u01C6\u01F3\u02A3\u02A5"},
  {"e",
   U"\u00E8\u00E9\u00EA\u00EB\u0113\u0115\u0117\u0119\u011B\u01DD\u0205\u0207"
   U"\u0229\u0247\u0258\u025B\u025C\u025D\u025E\u029A\u1D08\u1D92\u1D93\u1D94"
   U"\u1E15\u1E17\u1E19\u1E1B\u1E1D\u1EB9\u1EBB\u1EBD\u1EBF\u1EC1\u1EC3\u1EC5"
   U"\u1EC7\u2091\u24D4\u2C78\uFF45"},
  {"f", U"\u0192\u1D6E\u1D82\u1E1F\u1E9B\u24D5\uA77C\uFF46"},
  {"ff", U"\uFB00"},
  {"ffi", U"\uFB03"},
  {"ffl", U"\uFB04"},
  {"fi", U"\uFB01"},
  {"fl", U"\uFB02"},
  {"g",
   U"\u011D\u011F\u0121\u0123\u01F5\u0260\u0261\u1D77\u1D79\u1D83\u1E21\u24D6"
   U"\uA77F\uFF47"},
  {"h",
   U"\u0125\u0127\u021F\u0265\u0266\u02AE\u02AF\u1E23\u1E25\u1E27\u1E29\u1E2B"
   U"\u1E96\u24D7\u2C68\u2C76\uFF48"},
  {"hv", U"\u0195"},
  {"i",
   U"\u00EC\u00ED\u00EE\u00EF\u0129\u012B\u012D\u012F\u0131\u01D0\u0209\u020B"
   U"\u0268\u1D09\u1D62\u1D7C\u1D96\u1E2D\u1E2F\u1EC9\u1ECB\u2071\u24D8\uFF49"},
  {"ij", U"\u0133"},
  {"j", U"\u0135\u01F0\u0237\u0249\u025F\u0284\u029D\u24D9\u2C7C\uFF4A"},
  {"k",
   U"\u0137\u0199\u01E9\u029E\u1D84\u1E31\u1E33\u1E35\u24DA\u2C6A\uA741\uA743"
   U"\uA745\uFF4B"},
  {"l",
   U"\u013A\u013C\u013E\u0140\u0142\u019A\u0234\u026B\u026C\u026D\u1D85\u1E37"
   U"\u1E39\u1E3B\u1E3D\u24DB\u2C61\uA747\uA749\uA781\uFF4C"},
  {"lj", U"\u01C9"},
  {"ll", U"\u1EFB"},
  {"ls", U"\u02AA"},
  {"lz", U"\u02AB"},
  {"m", U"\u026F\u0270\u0271\u1D6F\u1D86\u1E3F\u1E41\u1E43\u24DC\uFF4D"},
  {"n",
   U"\u00F1\u0144\u0146\u0148\u0149\u014B\u019E\u01F9\u0235\u0272\u0273\u1D70"
   U"\u1D87\u1E45\u1E47\u1E49\u1E4B\u207F\u24DD\uFF4E"},
  {"nj", U"\u01CC"},
  {"o",
   U"\u00F2\u00F3\u00F4\u00F5\u00F6\u00F8\u014D\u014F\u0151\u01A1\u01D2\u01EB"
   U"\u01ED\u01FF\u020D\u020F\u022B\u022D\u022F\u0231\u0254\u0275\u1D16\u1D17"
   U"\u1D97\u1E4D\u1E4F\u1E51\u1E53\u1ECD\u1ECF\u1ED1\u1ED3\u1ED5\u1ED7\u1ED9"
   U"\u1EDB\u1EDD\u1EDF\u1EE1\u1EE3\u2092\u24DE\u2C7A\uA74B\uA74D\uFF4F"},
  {"oe", U"\u0153\u1D14"},
  {"oo", U"\uA74F"},
  {"ou", U"\u0223"},
  {"p",
   U"\u01A5\u1D71\u1D7D\u1D88\u1E55\u1E57\u24DF\uA751\uA753\uA755\uA7FC\uFF50"},
  {"q", U"\u0138\u024B\u02A0\u24E0\uA757\uA759\uFF51"},
  {"qp", U"\u0239"},
  {"r",
   U"\u0155\u0157\u0159\u0211\u0213\u024D\u027C\u027D\u027E\u027F\u1D63\u1D72"
   U"\u1D73\u1D89\u1E59\u1E5B\u1E5D\u1E5F\u24E1\uA75B\uA783\uFF52"},
  {"s",
   U"\u015B\u015D\u015F\u0161\u017F\u0219\u023F\u0282\u1D74\u1D8A\u1E61\u1E63"
   U"\u1E65\u1E67\u1E69\u1E9C\u1E9D\u24E2\uA784\uFF53"},
  {"ss", U"\u00DF"},
  {"st", U"\uFB06"},
  {"t",
   U"\u0163\u0165\u0167\u01AB\u01AD\u021B\u0236\u0287\u0288\u1D75\u1E6B\u1E6D"
   U"\u1E6F\u1E71\u1E97\u24E3\u2C66\uFF54"},
  {"tc", U"\u02A8"},
  {"th", U"\u00FE\u1D7A\uA767"},
  {"ts", U"\u02A6"},
  {"tz", U"\uA729"},
  {"u",
   U"\u00F9\u00FA\u00FB\u00FC\u0169\u016B\u016D\u016F\u0171\u0173\u01B0\u01D4"
   U"\u01D6\u01D8\u01DA\u01DC\u0215\u0217\u0289\u1D64\u1D99\u1E73\u1E75\u1E77"
   U"\u1E79\u1E7B\u1EE5\u1EE7\u1EE9\u1EEB\u1EED\u1EEF\u1EF1\u24E4\uFF55"},
  {"ue", U"\u1D6B"},
  {"v", U"\u028B\u028C\u1D65\u1D8C\u1E7D\u1E7F\u24E5\u2C71\u2C74\uA75F\uFF56"},
  {"vy", U"\uA761"},
  {"w",
   U"\u0175\u01BF\u028D\u1E81\u1E83\u1E85\u1E87\u1E89\u1E98\u24E6\u2C73\uFF57"},
  {"x", U"\u1D8D\u1E8B\u1E8D\u2093\u24E7\uFF58"},
  {"y",
   U"\u00FD\u00FF\u0177\u01B4\u0233\u024F\u028E\u1E8F\u1E99\u1EF3\u1EF5\u1EF7"
   U"\u1EF9\u1EFF\u24E8\uFF59"},
  {"z",
   U"\u017A\u017C\u017E\u01B6\u021D\u0225\u0240\u0290\u0291\u1D76\u1D8E\u1E91"
   U"\u1E93\u1E95\u24E9\u2C6C\uA763\uFF5A"},
  {"{", U"\u2774\uFF5B"},
  {"}", U"\u2775\uFF5D"},
  {"~", U"\u2053\uFF5E"},
});

const auto& FoldingTable() {
  static const auto kTable = [] {
    irs::containers::FlatHashMap<char32_t, std::string_view> table;
    for (const auto& [to, from] : kFoldings) {
      for (const auto c : from) {
        table.emplace(c, to);
      }
    }
    return table;
  }();
  return kTable;
}

void Fold(std::string_view text, std::string& out) {
  const auto& table = FoldingTable();
  const auto* it = reinterpret_cast<const irs::byte_type*>(text.data());
  const auto* const end = it + text.size();
  out.clear();
  while (it != end) {
    const auto* const start = it;
    const auto c = irs::utf8_utils::ToChar32(it, end);
    if (const auto to = table.find(static_cast<char32_t>(c));
        to != table.end()) {
      out.append(to->second);
    } else {
      out.append(reinterpret_cast<const char*>(start), it - start);
    }
  }
}

void EsAsciiFold(duckdb::DataChunk& args, duckdb::ExpressionState&,
                 duckdb::Vector& result) {
  duckdb::StringVector::AddHeapReference(result, args.data[0]);
  std::string folded;
  duckdb::UnaryExecutor::Execute<duckdb::string_t, duckdb::string_t>(
    args.data[0], result, args.size(), [&](duckdb::string_t text) {
      if (irs::utf8_utils::IsAscii(text.GetData(), text.GetSize())) [[likely]] {
        return text;
      }
      Fold(text.AsView(), folded);
      return duckdb::StringVector::AddString(result, folded);
    });
}

}  // namespace

std::string EsAsciiFolded(std::string_view text) {
  std::string out;
  Fold(text, out);
  return out;
}

void RegisterEsAsciiFold(duckdb::BuiltinFunctions& loader) {
  loader.AddFunction(duckdb::ScalarFunction{"sdb_es_ascii_fold",
                                            {duckdb::LogicalType::VARCHAR},
                                            duckdb::LogicalType::VARCHAR,
                                            EsAsciiFold});
}

}  // namespace sdb::connector
