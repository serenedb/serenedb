////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "server/optimizer/rule/arithmetic_simplification.hpp"
#include "server/optimizer/rule/case_simplification.hpp"
#include "server/optimizer/rule/comparison_simplification.hpp"
#include "server/optimizer/rule/concat_flattening.hpp"
#include "server/optimizer/rule/conjunction_simplification.hpp"
#include "server/optimizer/rule/constant_folding.hpp"
#include "server/optimizer/rule/date_part_simplification.hpp"
#include "server/optimizer/rule/distributivity.hpp"
#include "server/optimizer/rule/empty_needle_removal.hpp"
#include "server/optimizer/rule/enum_comparison.hpp"
#include "server/optimizer/rule/invoke_inlining.hpp"
#include "server/optimizer/rule/least_greatest_simplification.hpp"
#include "server/optimizer/rule/like_optimizations.hpp"
#include "server/optimizer/rule/list_comprehension_rewrite.hpp"
#include "server/optimizer/rule/list_extract_list_value_folding.hpp"
#include "server/optimizer/rule/list_transform_unrolling.hpp"
#include "server/optimizer/rule/monotone_predicate.hpp"
#include "server/optimizer/rule/move_constants.hpp"
#include "server/optimizer/rule/not_comparison_simplification.hpp"
#include "server/optimizer/rule/not_conjunction_simplification.hpp"
#include "server/optimizer/rule/ordered_aggregate.hpp"
#include "server/optimizer/rule/regex_optimizations.hpp"
#include "server/optimizer/rule/string_prefix.hpp"
#include "server/optimizer/rule/struct_extract_struct_pack_folding.hpp"
#include "server/optimizer/rule/timestamp_comparison.hpp"
