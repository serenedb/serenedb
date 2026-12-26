////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/optimizer/rule/arithmetic_simplification.hpp"
#include "iresearch/optimizer/rule/case_simplification.hpp"
#include "iresearch/optimizer/rule/concat_flattening.hpp"
#include "iresearch/optimizer/rule/comparison_simplification.hpp"
#include "iresearch/optimizer/rule/conjunction_simplification.hpp"
#include "iresearch/optimizer/rule/constant_folding.hpp"
#include "iresearch/optimizer/rule/date_part_simplification.hpp"
#include "iresearch/optimizer/rule/date_trunc_simplification.hpp"
#include "iresearch/optimizer/rule/distributivity.hpp"
#include "iresearch/optimizer/rule/empty_needle_removal.hpp"
#include "iresearch/optimizer/rule/string_prefix.hpp"
#include "iresearch/optimizer/rule/like_optimizations.hpp"
#include "iresearch/optimizer/rule/least_greatest_simplification.hpp"
#include "iresearch/optimizer/rule/list_comprehension_rewrite.hpp"
#include "iresearch/optimizer/rule/monotone_predicate.hpp"
#include "iresearch/optimizer/rule/move_constants.hpp"
#include "iresearch/optimizer/rule/not_comparison_simplification.hpp"
#include "iresearch/optimizer/rule/not_conjunction_simplification.hpp"
#include "iresearch/optimizer/rule/enum_comparison.hpp"
#include "iresearch/optimizer/rule/regex_optimizations.hpp"
#include "iresearch/optimizer/rule/struct_extract_struct_pack_folding.hpp"
#include "iresearch/optimizer/rule/list_extract_list_value_folding.hpp"
#include "iresearch/optimizer/rule/invoke_inlining.hpp"
#include "iresearch/optimizer/rule/list_transform_unrolling.hpp"
#include "iresearch/optimizer/rule/ordered_aggregate_optimizer.hpp"
#include "iresearch/optimizer/rule/timestamp_comparison.hpp"
