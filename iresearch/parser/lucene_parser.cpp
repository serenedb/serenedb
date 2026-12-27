/* clang-format off */
/* A Bison parser, made by GNU Bison 3.8.2.  */

/* Bison implementation for Yacc-like parsers in C

   Copyright (C) 1984, 1989-1990, 2000-2015, 2018-2021 Free Software Foundation,
   Inc.

   This program is free software: you can redistribute it and/or modify
   it under the terms of the GNU General Public License as published by
   the Free Software Foundation, either version 3 of the License, or
   (at your option) any later version.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU General Public License for more details.

   You should have received a copy of the GNU General Public License
   along with this program.  If not, see <https://www.gnu.org/licenses/>.  */

/* As a special exception, you may create a larger work that contains
   part or all of the Bison parser skeleton and distribute that work
   under terms of your choice, so long as that work isn't itself a
   parser generator using the skeleton or a modified version thereof
   as a parser skeleton.  Alternatively, if you modify or redistribute
   the parser skeleton itself, you may (at your option) remove this
   special exception, which will cause the skeleton and the resulting
   Bison output files to be licensed under the GNU General Public
   License without this special exception.

   This special exception was added by the Free Software Foundation in
   version 2.2 of Bison.  */

/* C LALR(1) parser skeleton written by Richard Stallman, by
   simplifying the original so-called "semantic" parser.  */

/* DO NOT RELY ON FEATURES THAT ARE NOT DOCUMENTED in the manual,
   especially those whose name start with YY_ or yy_.  They are
   private implementation details that can be changed or removed.  */

/* All symbols defined below should begin with yy or YY, to avoid
   infringing on user name space.  This should be done even for local
   variables, as they might otherwise be expanded by user macros.
   There are some unavoidable exceptions within include files to
   define necessary library symbols; they are noted "INFRINGES ON
   USER NAME SPACE" below.  */

/* Identify Bison output, and Bison version.  */
#define YYBISON 30802

/* Bison version string.  */
#define YYBISON_VERSION "3.8.2"

/* Skeleton name.  */
#define YYSKELETON_NAME "yacc.c"

/* Pure parsers.  */
#define YYPURE 2

/* Push parsers.  */
#define YYPUSH 0

/* Pull parsers.  */
#define YYPULL 1




/* First part of user prologue.  */
#line 70 "iresearch/parser/lucene_parser.y"

#include "iresearch/parser/query_parser.hpp"

#pragma clang diagnostic ignored "-Wunused-but-set-variable"

#line 77 "iresearch/parser/lucene_parser.cpp"

# ifndef YY_CAST
#  ifdef __cplusplus
#   define YY_CAST(Type, Val) static_cast<Type> (Val)
#   define YY_REINTERPRET_CAST(Type, Val) reinterpret_cast<Type> (Val)
#  else
#   define YY_CAST(Type, Val) ((Type) (Val))
#   define YY_REINTERPRET_CAST(Type, Val) ((Type) (Val))
#  endif
# endif
# ifndef YY_NULLPTR
#  if defined __cplusplus
#   if 201103L <= __cplusplus
#    define YY_NULLPTR nullptr
#   else
#    define YY_NULLPTR 0
#   endif
#  else
#   define YY_NULLPTR ((void*)0)
#  endif
# endif

#include "lucene_parser.hpp"
/* Symbol kind.  */
enum yysymbol_kind_t
{
  YYSYMBOL_YYEMPTY = -2,
  YYSYMBOL_YYEOF = 0,                      /* "end of file"  */
  YYSYMBOL_YYerror = 1,                    /* error  */
  YYSYMBOL_YYUNDEF = 2,                    /* "invalid token"  */
  YYSYMBOL_TERM = 3,                       /* TERM  */
  YYSYMBOL_REGEX = 4,                      /* REGEX  */
  YYSYMBOL_PREFIX = 5,                     /* PREFIX  */
  YYSYMBOL_WILDCARD = 6,                   /* WILDCARD  */
  YYSYMBOL_STAR = 7,                       /* STAR  */
  YYSYMBOL_NUMBER = 8,                     /* NUMBER  */
  YYSYMBOL_FLOAT = 9,                      /* FLOAT  */
  YYSYMBOL_GAP = 10,                       /* GAP  */
  YYSYMBOL_AND = 11,                       /* AND  */
  YYSYMBOL_OR = 12,                        /* OR  */
  YYSYMBOL_NOT = 13,                       /* NOT  */
  YYSYMBOL_TO = 14,                        /* TO  */
  YYSYMBOL_LPAREN = 15,                    /* LPAREN  */
  YYSYMBOL_RPAREN = 16,                    /* RPAREN  */
  YYSYMBOL_LBRACKET = 17,                  /* LBRACKET  */
  YYSYMBOL_RBRACKET = 18,                  /* RBRACKET  */
  YYSYMBOL_LBRACE = 19,                    /* LBRACE  */
  YYSYMBOL_RBRACE = 20,                    /* RBRACE  */
  YYSYMBOL_COLON = 21,                     /* COLON  */
  YYSYMBOL_CARET = 22,                     /* CARET  */
  YYSYMBOL_PLUS = 23,                      /* PLUS  */
  YYSYMBOL_MINUS = 24,                     /* MINUS  */
  YYSYMBOL_AT = 25,                        /* AT  */
  YYSYMBOL_QUOTE = 26,                     /* QUOTE  */
  YYSYMBOL_LT = 27,                        /* LT  */
  YYSYMBOL_LE = 28,                        /* LE  */
  YYSYMBOL_GT = 29,                        /* GT  */
  YYSYMBOL_GE = 30,                        /* GE  */
  YYSYMBOL_EQ = 31,                        /* EQ  */
  YYSYMBOL_FUZZY = 32,                     /* FUZZY  */
  YYSYMBOL_FN_NGRAM = 33,                  /* FN_NGRAM  */
  YYSYMBOL_FN_PHRASE = 34,                 /* FN_PHRASE  */
  YYSYMBOL_FN_WILDCARD = 35,               /* FN_WILDCARD  */
  YYSYMBOL_FN_FUZZY = 36,                  /* FN_FUZZY  */
  YYSYMBOL_FN_OR = 37,                     /* FN_OR  */
  YYSYMBOL_FN_UNORDERED = 38,              /* FN_UNORDERED  */
  YYSYMBOL_FN_ATLEAST = 39,                /* FN_ATLEAST  */
  YYSYMBOL_FN_ORDERED = 40,                /* FN_ORDERED  */
  YYSYMBOL_FN_MAXGAPS = 41,                /* FN_MAXGAPS  */
  YYSYMBOL_FN_MAXWIDTH = 42,               /* FN_MAXWIDTH  */
  YYSYMBOL_FN_OTHER = 43,                  /* FN_OTHER  */
  YYSYMBOL_YYACCEPT = 44,                  /* $accept  */
  YYSYMBOL_query = 45,                     /* query  */
  YYSYMBOL_clause_list = 46,               /* clause_list  */
  YYSYMBOL_mod_clause = 47,                /* mod_clause  */
  YYSYMBOL_term_expr = 48,                 /* term_expr  */
  YYSYMBOL_field_prefix = 49,              /* field_prefix  */
  YYSYMBOL_field_name = 50,                /* field_name  */
  YYSYMBOL_boosted_expr = 51,              /* boosted_expr  */
  YYSYMBOL_modified_term = 52,             /* modified_term  */
  YYSYMBOL_base_term = 53,                 /* base_term  */
  YYSYMBOL_word = 54,                      /* word  */
  YYSYMBOL_group = 55,                     /* group  */
  YYSYMBOL_56_1 = 56,                      /* @1  */
  YYSYMBOL_phrase = 57,                    /* phrase  */
  YYSYMBOL_58_2 = 58,                      /* $@2  */
  YYSYMBOL_phrase_body = 59,               /* phrase_body  */
  YYSYMBOL_60_3 = 60,                      /* $@3  */
  YYSYMBOL_phrase_part = 61,               /* phrase_part  */
  YYSYMBOL_ngram_expr = 62,                /* ngram_expr  */
  YYSYMBOL_63_4 = 63,                      /* $@4  */
  YYSYMBOL_64_5 = 64,                      /* $@5  */
  YYSYMBOL_65_6 = 65,                      /* $@6  */
  YYSYMBOL_66_7 = 66,                      /* $@7  */
  YYSYMBOL_67_8 = 67,                      /* $@8  */
  YYSYMBOL_68_9 = 68,                      /* $@9  */
  YYSYMBOL_69_10 = 69,                     /* $@10  */
  YYSYMBOL_70_11 = 70,                     /* $@11  */
  YYSYMBOL_fn_terms = 71,                  /* fn_terms  */
  YYSYMBOL_fn_source = 72,                 /* fn_source  */
  YYSYMBOL_fn_args = 73,                   /* fn_args  */
  YYSYMBOL_threshold = 74,                 /* threshold  */
  YYSYMBOL_ngram_terms = 75,               /* ngram_terms  */
  YYSYMBOL_range_expr = 76,                /* range_expr  */
  YYSYMBOL_range_bound = 77                /* range_bound  */
};
typedef enum yysymbol_kind_t yysymbol_kind_t;



/* Unqualified %code blocks.  */
#line 76 "iresearch/parser/lucene_parser.y"

int yylex(YYSTYPE* yylval, yyscan_t yyscanner);
void yyerror(irs::ParserContext& ctx, yyscan_t yyscanner, const char *s);

#line 194 "iresearch/parser/lucene_parser.cpp"

#ifdef short
# undef short
#endif

/* On compilers that do not define __PTRDIFF_MAX__ etc., make sure
   <limits.h> and (if available) <stdint.h> are included
   so that the code can choose integer types of a good width.  */

#ifndef __PTRDIFF_MAX__
# include <limits.h> /* INFRINGES ON USER NAME SPACE */
# if defined __STDC_VERSION__ && 199901 <= __STDC_VERSION__
#  include <stdint.h> /* INFRINGES ON USER NAME SPACE */
#  define YY_STDINT_H
# endif
#endif

/* Narrow types that promote to a signed type and that can represent a
   signed or unsigned integer of at least N bits.  In tables they can
   save space and decrease cache pressure.  Promoting to a signed type
   helps avoid bugs in integer arithmetic.  */

#ifdef __INT_LEAST8_MAX__
typedef __INT_LEAST8_TYPE__ yytype_int8;
#elif defined YY_STDINT_H
typedef int_least8_t yytype_int8;
#else
typedef signed char yytype_int8;
#endif

#ifdef __INT_LEAST16_MAX__
typedef __INT_LEAST16_TYPE__ yytype_int16;
#elif defined YY_STDINT_H
typedef int_least16_t yytype_int16;
#else
typedef short yytype_int16;
#endif

/* Work around bug in HP-UX 11.23, which defines these macros
   incorrectly for preprocessor constants.  This workaround can likely
   be removed in 2023, as HPE has promised support for HP-UX 11.23
   (aka HP-UX 11i v2) only through the end of 2022; see Table 2 of
   <https://h20195.www2.hpe.com/V2/getpdf.aspx/4AA4-7673ENW.pdf>.  */
#ifdef __hpux
# undef UINT_LEAST8_MAX
# undef UINT_LEAST16_MAX
# define UINT_LEAST8_MAX 255
# define UINT_LEAST16_MAX 65535
#endif

#if defined __UINT_LEAST8_MAX__ && __UINT_LEAST8_MAX__ <= __INT_MAX__
typedef __UINT_LEAST8_TYPE__ yytype_uint8;
#elif (!defined __UINT_LEAST8_MAX__ && defined YY_STDINT_H \
       && UINT_LEAST8_MAX <= INT_MAX)
typedef uint_least8_t yytype_uint8;
#elif !defined __UINT_LEAST8_MAX__ && UCHAR_MAX <= INT_MAX
typedef unsigned char yytype_uint8;
#else
typedef short yytype_uint8;
#endif

#if defined __UINT_LEAST16_MAX__ && __UINT_LEAST16_MAX__ <= __INT_MAX__
typedef __UINT_LEAST16_TYPE__ yytype_uint16;
#elif (!defined __UINT_LEAST16_MAX__ && defined YY_STDINT_H \
       && UINT_LEAST16_MAX <= INT_MAX)
typedef uint_least16_t yytype_uint16;
#elif !defined __UINT_LEAST16_MAX__ && USHRT_MAX <= INT_MAX
typedef unsigned short yytype_uint16;
#else
typedef int yytype_uint16;
#endif

#ifndef YYPTRDIFF_T
# if defined __PTRDIFF_TYPE__ && defined __PTRDIFF_MAX__
#  define YYPTRDIFF_T __PTRDIFF_TYPE__
#  define YYPTRDIFF_MAXIMUM __PTRDIFF_MAX__
# elif defined PTRDIFF_MAX
#  ifndef ptrdiff_t
#   include <stddef.h> /* INFRINGES ON USER NAME SPACE */
#  endif
#  define YYPTRDIFF_T ptrdiff_t
#  define YYPTRDIFF_MAXIMUM PTRDIFF_MAX
# else
#  define YYPTRDIFF_T long
#  define YYPTRDIFF_MAXIMUM LONG_MAX
# endif
#endif

#ifndef YYSIZE_T
# ifdef __SIZE_TYPE__
#  define YYSIZE_T __SIZE_TYPE__
# elif defined size_t
#  define YYSIZE_T size_t
# elif defined __STDC_VERSION__ && 199901 <= __STDC_VERSION__
#  include <stddef.h> /* INFRINGES ON USER NAME SPACE */
#  define YYSIZE_T size_t
# else
#  define YYSIZE_T unsigned
# endif
#endif

#define YYSIZE_MAXIMUM                                  \
  YY_CAST (YYPTRDIFF_T,                                 \
           (YYPTRDIFF_MAXIMUM < YY_CAST (YYSIZE_T, -1)  \
            ? YYPTRDIFF_MAXIMUM                         \
            : YY_CAST (YYSIZE_T, -1)))

#define YYSIZEOF(X) YY_CAST (YYPTRDIFF_T, sizeof (X))


/* Stored state numbers (used for stacks). */
typedef yytype_uint8 yy_state_t;

/* State numbers in computations.  */
typedef int yy_state_fast_t;

#ifndef YY_
# if defined YYENABLE_NLS && YYENABLE_NLS
#  if ENABLE_NLS
#   include <libintl.h> /* INFRINGES ON USER NAME SPACE */
#   define YY_(Msgid) dgettext ("bison-runtime", Msgid)
#  endif
# endif
# ifndef YY_
#  define YY_(Msgid) Msgid
# endif
#endif


#ifndef YY_ATTRIBUTE_PURE
# if defined __GNUC__ && 2 < __GNUC__ + (96 <= __GNUC_MINOR__)
#  define YY_ATTRIBUTE_PURE __attribute__ ((__pure__))
# else
#  define YY_ATTRIBUTE_PURE
# endif
#endif

#ifndef YY_ATTRIBUTE_UNUSED
# if defined __GNUC__ && 2 < __GNUC__ + (7 <= __GNUC_MINOR__)
#  define YY_ATTRIBUTE_UNUSED __attribute__ ((__unused__))
# else
#  define YY_ATTRIBUTE_UNUSED
# endif
#endif

/* Suppress unused-variable warnings by "using" E.  */
#if ! defined lint || defined __GNUC__
# define YY_USE(E) ((void) (E))
#else
# define YY_USE(E) /* empty */
#endif

/* Suppress an incorrect diagnostic about yylval being uninitialized.  */
#if defined __GNUC__ && ! defined __ICC && 406 <= __GNUC__ * 100 + __GNUC_MINOR__
# if __GNUC__ * 100 + __GNUC_MINOR__ < 407
#  define YY_IGNORE_MAYBE_UNINITIALIZED_BEGIN                           \
    _Pragma ("GCC diagnostic push")                                     \
    _Pragma ("GCC diagnostic ignored \"-Wuninitialized\"")
# else
#  define YY_IGNORE_MAYBE_UNINITIALIZED_BEGIN                           \
    _Pragma ("GCC diagnostic push")                                     \
    _Pragma ("GCC diagnostic ignored \"-Wuninitialized\"")              \
    _Pragma ("GCC diagnostic ignored \"-Wmaybe-uninitialized\"")
# endif
# define YY_IGNORE_MAYBE_UNINITIALIZED_END      \
    _Pragma ("GCC diagnostic pop")
#else
# define YY_INITIAL_VALUE(Value) Value
#endif
#ifndef YY_IGNORE_MAYBE_UNINITIALIZED_BEGIN
# define YY_IGNORE_MAYBE_UNINITIALIZED_BEGIN
# define YY_IGNORE_MAYBE_UNINITIALIZED_END
#endif
#ifndef YY_INITIAL_VALUE
# define YY_INITIAL_VALUE(Value) /* Nothing. */
#endif

#if defined __cplusplus && defined __GNUC__ && ! defined __ICC && 6 <= __GNUC__
# define YY_IGNORE_USELESS_CAST_BEGIN                          \
    _Pragma ("GCC diagnostic push")                            \
    _Pragma ("GCC diagnostic ignored \"-Wuseless-cast\"")
# define YY_IGNORE_USELESS_CAST_END            \
    _Pragma ("GCC diagnostic pop")
#endif
#ifndef YY_IGNORE_USELESS_CAST_BEGIN
# define YY_IGNORE_USELESS_CAST_BEGIN
# define YY_IGNORE_USELESS_CAST_END
#endif


#define YY_ASSERT(E) ((void) (0 && (E)))

#if !defined yyoverflow

/* The parser invokes alloca or malloc; define the necessary symbols.  */

# ifdef YYSTACK_USE_ALLOCA
#  if YYSTACK_USE_ALLOCA
#   ifdef __GNUC__
#    define YYSTACK_ALLOC __builtin_alloca
#   elif defined __BUILTIN_VA_ARG_INCR
#    include <alloca.h> /* INFRINGES ON USER NAME SPACE */
#   elif defined _AIX
#    define YYSTACK_ALLOC __alloca
#   elif defined _MSC_VER
#    include <malloc.h> /* INFRINGES ON USER NAME SPACE */
#    define alloca _alloca
#   else
#    define YYSTACK_ALLOC alloca
#    if ! defined _ALLOCA_H && ! defined EXIT_SUCCESS
#     include <stdlib.h> /* INFRINGES ON USER NAME SPACE */
      /* Use EXIT_SUCCESS as a witness for stdlib.h.  */
#     ifndef EXIT_SUCCESS
#      define EXIT_SUCCESS 0
#     endif
#    endif
#   endif
#  endif
# endif

# ifdef YYSTACK_ALLOC
   /* Pacify GCC's 'empty if-body' warning.  */
#  define YYSTACK_FREE(Ptr) do { /* empty */; } while (0)
#  ifndef YYSTACK_ALLOC_MAXIMUM
    /* The OS might guarantee only one guard page at the bottom of the stack,
       and a page size can be as small as 4096 bytes.  So we cannot safely
       invoke alloca (N) if N exceeds 4096.  Use a slightly smaller number
       to allow for a few compiler-allocated temporary stack slots.  */
#   define YYSTACK_ALLOC_MAXIMUM 4032 /* reasonable circa 2006 */
#  endif
# else
#  define YYSTACK_ALLOC YYMALLOC
#  define YYSTACK_FREE YYFREE
#  ifndef YYSTACK_ALLOC_MAXIMUM
#   define YYSTACK_ALLOC_MAXIMUM YYSIZE_MAXIMUM
#  endif
#  if (defined __cplusplus && ! defined EXIT_SUCCESS \
       && ! ((defined YYMALLOC || defined malloc) \
             && (defined YYFREE || defined free)))
#   include <stdlib.h> /* INFRINGES ON USER NAME SPACE */
#   ifndef EXIT_SUCCESS
#    define EXIT_SUCCESS 0
#   endif
#  endif
#  ifndef YYMALLOC
#   define YYMALLOC malloc
#   if ! defined malloc && ! defined EXIT_SUCCESS
void *malloc (YYSIZE_T); /* INFRINGES ON USER NAME SPACE */
#   endif
#  endif
#  ifndef YYFREE
#   define YYFREE free
#   if ! defined free && ! defined EXIT_SUCCESS
void free (void *); /* INFRINGES ON USER NAME SPACE */
#   endif
#  endif
# endif
#endif /* !defined yyoverflow */

#if (! defined yyoverflow \
     && (! defined __cplusplus \
         || (defined YYSTYPE_IS_TRIVIAL && YYSTYPE_IS_TRIVIAL)))

/* A type that is properly aligned for any stack member.  */
union yyalloc
{
  yy_state_t yyss_alloc;
  YYSTYPE yyvs_alloc;
};

/* The size of the maximum gap between one aligned stack and the next.  */
# define YYSTACK_GAP_MAXIMUM (YYSIZEOF (union yyalloc) - 1)

/* The size of an array large to enough to hold all stacks, each with
   N elements.  */
# define YYSTACK_BYTES(N) \
     ((N) * (YYSIZEOF (yy_state_t) + YYSIZEOF (YYSTYPE)) \
      + YYSTACK_GAP_MAXIMUM)

# define YYCOPY_NEEDED 1

/* Relocate STACK from its old location to the new one.  The
   local variables YYSIZE and YYSTACKSIZE give the old and new number of
   elements in the stack, and YYPTR gives the new location of the
   stack.  Advance YYPTR to a properly aligned location for the next
   stack.  */
# define YYSTACK_RELOCATE(Stack_alloc, Stack)                           \
    do                                                                  \
      {                                                                 \
        YYPTRDIFF_T yynewbytes;                                         \
        YYCOPY (&yyptr->Stack_alloc, Stack, yysize);                    \
        Stack = &yyptr->Stack_alloc;                                    \
        yynewbytes = yystacksize * YYSIZEOF (*Stack) + YYSTACK_GAP_MAXIMUM; \
        yyptr += yynewbytes / YYSIZEOF (*yyptr);                        \
      }                                                                 \
    while (0)

#endif

#if defined YYCOPY_NEEDED && YYCOPY_NEEDED
/* Copy COUNT objects from SRC to DST.  The source and destination do
   not overlap.  */
# ifndef YYCOPY
#  if defined __GNUC__ && 1 < __GNUC__
#   define YYCOPY(Dst, Src, Count) \
      __builtin_memcpy (Dst, Src, YY_CAST (YYSIZE_T, (Count)) * sizeof (*(Src)))
#  else
#   define YYCOPY(Dst, Src, Count)              \
      do                                        \
        {                                       \
          YYPTRDIFF_T yyi;                      \
          for (yyi = 0; yyi < (Count); yyi++)   \
            (Dst)[yyi] = (Src)[yyi];            \
        }                                       \
      while (0)
#  endif
# endif
#endif /* !YYCOPY_NEEDED */

/* YYFINAL -- State number of the termination state.  */
#define YYFINAL  63
/* YYLAST -- Last index in YYTABLE.  */
#define YYLAST   591

/* YYNTOKENS -- Number of terminals.  */
#define YYNTOKENS  44
/* YYNNTS -- Number of nonterminals.  */
#define YYNNTS  34
/* YYNRULES -- Number of rules.  */
#define YYNRULES  97
/* YYNSTATES -- Number of states.  */
#define YYNSTATES  172

/* YYMAXUTOK -- Last valid token kind.  */
#define YYMAXUTOK   298


/* YYTRANSLATE(TOKEN-NUM) -- Symbol number corresponding to TOKEN-NUM
   as returned by yylex, with out-of-bounds checking.  */
#define YYTRANSLATE(YYX)                                \
  (0 <= (YYX) && (YYX) <= YYMAXUTOK                     \
   ? YY_CAST (yysymbol_kind_t, yytranslate[YYX])        \
   : YYSYMBOL_YYUNDEF)

/* YYTRANSLATE[TOKEN-NUM] -- Symbol number corresponding to TOKEN-NUM
   as returned by yylex.  */
static const yytype_int8 yytranslate[] =
{
       0,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     2,     2,     2,     2,
       2,     2,     2,     2,     2,     2,     1,     2,     3,     4,
       5,     6,     7,     8,     9,    10,    11,    12,    13,    14,
      15,    16,    17,    18,    19,    20,    21,    22,    23,    24,
      25,    26,    27,    28,    29,    30,    31,    32,    33,    34,
      35,    36,    37,    38,    39,    40,    41,    42,    43
};

#if YYDEBUG
/* YYRLINE[YYN] -- Source line where rule number YYN was defined.  */
static const yytype_int16 yyrline[] =
{
       0,   124,   124,   128,   129,   130,   131,   135,   136,   137,
     138,   142,   143,   144,   147,   148,   149,   150,   154,   155,
     159,   167,   168,   169,   171,   174,   175,   182,   186,   188,
     190,   197,   198,   199,   200,   201,   202,   203,   204,   205,
     209,   210,   211,   215,   215,   225,   225,   230,   231,   232,
     232,   237,   238,   239,   240,   242,   250,   250,   252,   252,
     254,   255,   256,   257,   258,   262,   262,   264,   264,   266,
     266,   268,   268,   273,   273,   275,   275,   277,   287,   288,
     292,   293,   294,   295,   296,   297,   300,   302,   306,   307,
     311,   312,   316,   318,   320,   322,   327,   328
};
#endif

/** Accessing symbol of state STATE.  */
#define YY_ACCESSING_SYMBOL(State) YY_CAST (yysymbol_kind_t, yystos[State])

#if YYDEBUG || 0
/* The user-facing name of the symbol whose (internal) number is
   YYSYMBOL.  No bounds checking.  */
static const char *yysymbol_name (yysymbol_kind_t yysymbol) YY_ATTRIBUTE_UNUSED;

/* YYTNAME[SYMBOL-NUM] -- String name of the symbol SYMBOL-NUM.
   First, the terminals, then, starting at YYNTOKENS, nonterminals.  */
static const char *const yytname[] =
{
  "\"end of file\"", "error", "\"invalid token\"", "TERM", "REGEX",
  "PREFIX", "WILDCARD", "STAR", "NUMBER", "FLOAT", "GAP", "AND", "OR",
  "NOT", "TO", "LPAREN", "RPAREN", "LBRACKET", "RBRACKET", "LBRACE",
  "RBRACE", "COLON", "CARET", "PLUS", "MINUS", "AT", "QUOTE", "LT", "LE",
  "GT", "GE", "EQ", "FUZZY", "FN_NGRAM", "FN_PHRASE", "FN_WILDCARD",
  "FN_FUZZY", "FN_OR", "FN_UNORDERED", "FN_ATLEAST", "FN_ORDERED",
  "FN_MAXGAPS", "FN_MAXWIDTH", "FN_OTHER", "$accept", "query",
  "clause_list", "mod_clause", "term_expr", "field_prefix", "field_name",
  "boosted_expr", "modified_term", "base_term", "word", "group", "@1",
  "phrase", "$@2", "phrase_body", "$@3", "phrase_part", "ngram_expr",
  "$@4", "$@5", "$@6", "$@7", "$@8", "$@9", "$@10", "$@11", "fn_terms",
  "fn_source", "fn_args", "threshold", "ngram_terms", "range_expr",
  "range_bound", YY_NULLPTR
};

static const char *
yysymbol_name (yysymbol_kind_t yysymbol)
{
  return yytname[yysymbol];
}
#endif

#define YYPACT_NINF (-82)

#define yypact_value_is_default(Yyn) \
  ((Yyn) == YYPACT_NINF)

#define YYTABLE_NINF (-21)

#define yytable_value_is_error(Yyn) \
  0

/* YYPACT[STATE-NUM] -- Index in YYTABLE of the portion describing
   STATE-NUM.  */
static const yytype_int16 yypact[] =
{
     201,   161,   -82,   -13,   -82,     2,   -82,   -82,   242,   -82,
      53,    53,   242,   242,   -82,    33,    34,    61,    63,    68,
      72,    73,    75,    84,    87,    88,    35,   160,   -82,   -82,
     242,   202,   -82,    89,   -82,    -7,    93,    82,   -82,   -82,
     -82,   112,   -82,   201,   -82,   -82,   -82,   115,   123,   -82,
     -82,   292,    29,   -82,   299,    98,   -82,   -82,   131,   -82,
     132,   133,   -82,   -82,   201,   201,   -82,   -82,   -82,    53,
      53,    53,    53,   -82,    29,    29,   -82,   136,   -82,   -82,
     119,    53,    53,   114,   -82,   117,   107,   -82,   -82,   -82,
     -82,   292,   135,   154,   158,    10,   548,   548,   -82,   548,
     138,   140,   283,   -82,   -82,   -82,   -82,   -82,   -82,   144,
     149,   -82,   -82,   -17,    -4,   -82,   -82,   -82,   -82,   -82,
      98,   257,   -82,   -82,   -82,   169,   -82,   -82,   -82,   -82,
     -82,   -82,   -82,   324,   -82,   365,   548,   406,   172,   196,
     -82,   -82,   -82,   -82,   -82,   -82,   -82,   -82,   292,   -82,
      50,   -82,   -82,   -82,   -82,   -82,   447,   -82,   -82,   -82,
     -82,   -82,   -82,   -82,   548,   548,   488,   529,   197,   199,
     -82,   -82
};

/* YYDEFACT[STATE-NUM] -- Default reduction number in state STATE-NUM.
   Performed when YYTABLE does not specify something else to do.  Zero
   means the default is an error.  */
static const yytype_int8 yydefact[] =
{
       0,    40,    32,    33,    34,    39,    41,    42,     0,    43,
       0,     0,     0,     0,    45,     0,     0,     0,     0,     0,
       0,     0,     0,     0,     0,     0,     0,     2,     3,     7,
       0,     0,    11,    21,    27,    22,    37,    31,    36,    35,
      29,     0,    10,     0,    40,    97,    96,     0,     0,     8,
       9,     0,     0,    58,     0,     0,    65,    67,     0,    71,
       0,     0,    86,     1,     0,     0,     4,    13,    18,     0,
       0,     0,     0,    19,     0,     0,    28,     0,    30,    12,
       0,     0,     0,    52,    53,    51,     0,    47,    88,    89,
      56,     0,     0,     0,     0,     0,     0,     0,    69,     0,
       0,     0,     0,     5,     6,    14,    15,    16,    17,    25,
      23,    38,    44,     0,     0,    55,    54,    49,    46,    48,
       0,     0,    61,    60,    62,     0,    63,    83,    81,    82,
      80,    84,    85,     0,    78,     0,     0,     0,     0,     0,
      77,    87,    26,    24,    92,    94,    95,    93,     0,    90,
       0,    59,    64,    66,    79,    68,     0,    72,    73,    75,
      50,    57,    91,    70,     0,     0,     0,     0,     0,     0,
      74,    76
};

/* YYPGOTO[NTERM-NUM].  */
static const yytype_int8 yypgoto[] =
{
     -82,   -82,   104,   -23,    -6,   -82,   -82,   -82,   -82,   -82,
       0,   -82,   -82,     9,   -82,   121,   -82,   -81,    20,   -82,
     -82,   -82,   -82,   -82,   -82,   -82,   -82,   -68,   -58,   -82,
     -29,   -82,   -82,    23
};

/* YYDEFGOTO[NTERM-NUM].  */
static const yytype_uint8 yydefgoto[] =
{
       0,    26,    27,    28,    29,    30,    31,    32,    33,    34,
     130,    36,    43,   131,    51,    86,   148,    87,   132,   120,
      91,    96,    97,   136,    99,   164,   165,   133,   134,   102,
      90,   150,    39,    47
};

/* YYTABLE[YYPACT[STATE-NUM]] -- What to do in state STATE-NUM.  If
   positive, shift that token.  If negative, reduce the rule whose
   number is the opposite.  If YYTABLE_NINF, syntax error.  */
static const yytype_int16 yytable[] =
{
      35,   144,    42,   145,    66,   119,    49,    50,    35,    37,
      46,    46,    35,    35,   146,    75,   147,    37,   125,    40,
      38,    37,    37,    41,    67,    76,   126,    35,    38,   135,
      35,   137,    38,    38,    48,    63,    37,    88,    89,    37,
     119,   103,   104,    35,   141,   109,   110,    38,    52,    53,
      38,    85,    37,    44,    94,    95,    44,    66,     6,     7,
      45,     6,     7,    38,    35,    35,   161,   160,   156,    46,
      46,    46,    46,    37,    37,   154,    54,   154,    55,   154,
      35,    46,    46,    56,    38,    38,    85,    57,    58,    37,
      59,    85,   105,   106,   107,   108,   166,   167,   154,    60,
      38,    44,    61,    62,   113,   114,     6,     7,   154,   154,
      44,    74,    83,    84,    78,     6,     7,   117,    77,    79,
     149,    85,     1,     2,     3,     4,     5,     6,     7,    81,
      64,    65,     8,   118,     9,   112,    10,    82,    11,    98,
     100,   101,    12,    13,   111,    14,   115,    80,    85,   116,
     162,   122,    15,    16,    17,    18,    19,    20,    21,    22,
      23,    24,    25,     1,     2,     3,     4,     5,     6,     7,
     123,    64,    65,     8,   124,     9,   142,    10,   138,    11,
     139,   143,   -20,    12,    13,   152,    14,   158,   -20,   -20,
     -20,   -20,   -20,    15,    16,    17,    18,    19,    20,    21,
      22,    23,    24,    25,     1,     2,     3,     4,     5,     6,
       7,   159,   121,   170,     8,   171,     9,     0,    10,     0,
      11,     0,     0,    68,    12,    13,     0,    14,     0,    69,
      70,    71,    72,    73,    15,    16,    17,    18,    19,    20,
      21,    22,    23,    24,    25,     1,     2,     3,     4,     5,
       6,     7,     0,     0,     0,     0,     0,     9,     0,    10,
      44,    11,    83,    84,     0,     6,     7,   117,    14,     0,
       0,     0,     0,   151,     0,    15,    16,    17,    18,    19,
      20,    21,    22,    23,    24,    25,    44,   127,   128,   129,
       0,     6,     7,     0,     0,    44,     0,    83,    84,   140,
       6,     7,    44,     0,    92,    93,     0,     6,     7,    14,
       0,     0,     0,     0,     0,     0,    15,    16,    17,    18,
      19,    20,    21,    22,    23,    24,    25,    44,   127,   128,
     129,     0,     6,     7,     0,     0,     0,     0,     0,     0,
     153,     0,     0,     0,     0,     0,     0,     0,     0,     0,
      14,     0,     0,     0,     0,     0,     0,    15,    16,    17,
      18,    19,    20,    21,    22,    23,    24,    25,    44,   127,
     128,   129,     0,     6,     7,     0,     0,     0,     0,     0,
       0,   155,     0,     0,     0,     0,     0,     0,     0,     0,
       0,    14,     0,     0,     0,     0,     0,     0,    15,    16,
      17,    18,    19,    20,    21,    22,    23,    24,    25,    44,
     127,   128,   129,     0,     6,     7,     0,     0,     0,     0,
       0,     0,   157,     0,     0,     0,     0,     0,     0,     0,
       0,     0,    14,     0,     0,     0,     0,     0,     0,    15,
      16,    17,    18,    19,    20,    21,    22,    23,    24,    25,
      44,   127,   128,   129,     0,     6,     7,     0,     0,     0,
       0,     0,     0,   163,     0,     0,     0,     0,     0,     0,
       0,     0,     0,    14,     0,     0,     0,     0,     0,     0,
      15,    16,    17,    18,    19,    20,    21,    22,    23,    24,
      25,    44,   127,   128,   129,     0,     6,     7,     0,     0,
       0,     0,     0,     0,   168,     0,     0,     0,     0,     0,
       0,     0,     0,     0,    14,     0,     0,     0,     0,     0,
       0,    15,    16,    17,    18,    19,    20,    21,    22,    23,
      24,    25,    44,   127,   128,   129,     0,     6,     7,     0,
       0,     0,     0,     0,     0,   169,     0,     0,     0,     0,
       0,    44,   127,   128,   129,    14,     6,     7,     0,     0,
       0,     0,    15,    16,    17,    18,    19,    20,    21,    22,
      23,    24,    25,     0,    14,     0,     0,     0,     0,     0,
       0,    15,    16,    17,    18,    19,    20,    21,    22,    23,
      24,    25
};

static const yytype_int16 yycheck[] =
{
       0,    18,     8,    20,    27,    86,    12,    13,     8,     0,
      10,    11,    12,    13,    18,    22,    20,     8,     8,    32,
       0,    12,    13,    21,    30,    32,    16,    27,     8,    97,
      30,    99,    12,    13,    11,     0,    27,     8,     9,    30,
     121,    64,    65,    43,   102,    74,    75,    27,    15,    15,
      30,    51,    43,     3,    54,    55,     3,    80,     8,     9,
       7,     8,     9,    43,    64,    65,    16,   148,   136,    69,
      70,    71,    72,    64,    65,   133,    15,   135,    15,   137,
      80,    81,    82,    15,    64,    65,    86,    15,    15,    80,
      15,    91,    69,    70,    71,    72,   164,   165,   156,    15,
      80,     3,    15,    15,    81,    82,     8,     9,   166,   167,
       3,    22,     5,     6,    32,     8,     9,    10,    25,     7,
     120,   121,     3,     4,     5,     6,     7,     8,     9,    14,
      11,    12,    13,    26,    15,    16,    17,    14,    19,     8,
       8,     8,    23,    24,     8,    26,    32,    43,   148,    32,
     150,    16,    33,    34,    35,    36,    37,    38,    39,    40,
      41,    42,    43,     3,     4,     5,     6,     7,     8,     9,
      16,    11,    12,    13,    16,    15,    32,    17,    40,    19,
      40,    32,    21,    23,    24,    16,    26,    15,    27,    28,
      29,    30,    31,    33,    34,    35,    36,    37,    38,    39,
      40,    41,    42,    43,     3,     4,     5,     6,     7,     8,
       9,    15,    91,    16,    13,    16,    15,    -1,    17,    -1,
      19,    -1,    -1,    21,    23,    24,    -1,    26,    -1,    27,
      28,    29,    30,    31,    33,    34,    35,    36,    37,    38,
      39,    40,    41,    42,    43,     3,     4,     5,     6,     7,
       8,     9,    -1,    -1,    -1,    -1,    -1,    15,    -1,    17,
       3,    19,     5,     6,    -1,     8,     9,    10,    26,    -1,
      -1,    -1,    -1,    16,    -1,    33,    34,    35,    36,    37,
      38,    39,    40,    41,    42,    43,     3,     4,     5,     6,
      -1,     8,     9,    -1,    -1,     3,    -1,     5,     6,    16,
       8,     9,     3,    -1,     5,     6,    -1,     8,     9,    26,
      -1,    -1,    -1,    -1,    -1,    -1,    33,    34,    35,    36,
      37,    38,    39,    40,    41,    42,    43,     3,     4,     5,
       6,    -1,     8,     9,    -1,    -1,    -1,    -1,    -1,    -1,
      16,    -1,    -1,    -1,    -1,    -1,    -1,    -1,    -1,    -1,
      26,    -1,    -1,    -1,    -1,    -1,    -1,    33,    34,    35,
      36,    37,    38,    39,    40,    41,    42,    43,     3,     4,
       5,     6,    -1,     8,     9,    -1,    -1,    -1,    -1,    -1,
      -1,    16,    -1,    -1,    -1,    -1,    -1,    -1,    -1,    -1,
      -1,    26,    -1,    -1,    -1,    -1,    -1,    -1,    33,    34,
      35,    36,    37,    38,    39,    40,    41,    42,    43,     3,
       4,     5,     6,    -1,     8,     9,    -1,    -1,    -1,    -1,
      -1,    -1,    16,    -1,    -1,    -1,    -1,    -1,    -1,    -1,
      -1,    -1,    26,    -1,    -1,    -1,    -1,    -1,    -1,    33,
      34,    35,    36,    37,    38,    39,    40,    41,    42,    43,
       3,     4,     5,     6,    -1,     8,     9,    -1,    -1,    -1,
      -1,    -1,    -1,    16,    -1,    -1,    -1,    -1,    -1,    -1,
      -1,    -1,    -1,    26,    -1,    -1,    -1,    -1,    -1,    -1,
      33,    34,    35,    36,    37,    38,    39,    40,    41,    42,
      43,     3,     4,     5,     6,    -1,     8,     9,    -1,    -1,
      -1,    -1,    -1,    -1,    16,    -1,    -1,    -1,    -1,    -1,
      -1,    -1,    -1,    -1,    26,    -1,    -1,    -1,    -1,    -1,
      -1,    33,    34,    35,    36,    37,    38,    39,    40,    41,
      42,    43,     3,     4,     5,     6,    -1,     8,     9,    -1,
      -1,    -1,    -1,    -1,    -1,    16,    -1,    -1,    -1,    -1,
      -1,     3,     4,     5,     6,    26,     8,     9,    -1,    -1,
      -1,    -1,    33,    34,    35,    36,    37,    38,    39,    40,
      41,    42,    43,    -1,    26,    -1,    -1,    -1,    -1,    -1,
      -1,    33,    34,    35,    36,    37,    38,    39,    40,    41,
      42,    43
};

/* YYSTOS[STATE-NUM] -- The symbol kind of the accessing symbol of
   state STATE-NUM.  */
static const yytype_int8 yystos[] =
{
       0,     3,     4,     5,     6,     7,     8,     9,    13,    15,
      17,    19,    23,    24,    26,    33,    34,    35,    36,    37,
      38,    39,    40,    41,    42,    43,    45,    46,    47,    48,
      49,    50,    51,    52,    53,    54,    55,    57,    62,    76,
      32,    21,    48,    56,     3,     7,    54,    77,    77,    48,
      48,    58,    15,    15,    15,    15,    15,    15,    15,    15,
      15,    15,    15,     0,    11,    12,    47,    48,    21,    27,
      28,    29,    30,    31,    22,    22,    32,    25,    32,     7,
      46,    14,    14,     5,     6,    54,    59,    61,     8,     9,
      74,    64,     5,     6,    54,    54,    65,    66,     8,    68,
       8,     8,    73,    47,    47,    77,    77,    77,    77,    74,
      74,     8,    16,    77,    77,    32,    32,    10,    26,    61,
      63,    59,    16,    16,    16,     8,    16,     4,     5,     6,
      54,    57,    62,    71,    72,    71,    67,    71,    40,    40,
      16,    72,    32,    32,    18,    20,    18,    20,    60,    54,
      75,    16,    16,    16,    72,    16,    71,    16,    15,    15,
      61,    16,    54,    16,    69,    70,    71,    71,    16,    16,
      16,    16
};

/* YYR1[RULE-NUM] -- Symbol kind of the left-hand side of rule RULE-NUM.  */
static const yytype_int8 yyr1[] =
{
       0,    44,    45,    46,    46,    46,    46,    47,    47,    47,
      47,    48,    48,    48,    48,    48,    48,    48,    49,    49,
      50,    51,    51,    51,    51,    51,    51,    52,    52,    52,
      52,    53,    53,    53,    53,    53,    53,    53,    53,    53,
      54,    54,    54,    56,    55,    58,    57,    59,    59,    60,
      59,    61,    61,    61,    61,    61,    63,    62,    64,    62,
      62,    62,    62,    62,    62,    65,    62,    66,    62,    67,
      62,    68,    62,    69,    62,    70,    62,    62,    71,    71,
      72,    72,    72,    72,    72,    72,    73,    73,    74,    74,
      75,    75,    76,    76,    76,    76,    77,    77
};

/* YYR2[RULE-NUM] -- Number of symbols on the right-hand side of rule RULE-NUM.  */
static const yytype_int8 yyr2[] =
{
       0,     2,     1,     1,     2,     3,     3,     1,     2,     2,
       2,     1,     3,     2,     3,     3,     3,     3,     2,     2,
       1,     1,     1,     3,     4,     3,     4,     1,     2,     2,
       2,     1,     1,     1,     1,     1,     1,     1,     3,     1,
       1,     1,     1,     0,     4,     0,     4,     1,     2,     0,
       4,     1,     1,     1,     2,     2,     0,     6,     0,     5,
       4,     4,     4,     4,     5,     0,     5,     0,     5,     0,
       6,     0,     5,     0,     9,     0,     9,     4,     1,     2,
       1,     1,     1,     1,     1,     1,     0,     2,     1,     1,
       1,     2,     5,     5,     5,     5,     1,     1
};


enum { YYENOMEM = -2 };

#define yyerrok         (yyerrstatus = 0)
#define yyclearin       (yychar = YYEMPTY)

#define YYACCEPT        goto yyacceptlab
#define YYABORT         goto yyabortlab
#define YYERROR         goto yyerrorlab
#define YYNOMEM         goto yyexhaustedlab


#define YYRECOVERING()  (!!yyerrstatus)

#define YYBACKUP(Token, Value)                                    \
  do                                                              \
    if (yychar == YYEMPTY)                                        \
      {                                                           \
        yychar = (Token);                                         \
        yylval = (Value);                                         \
        YYPOPSTACK (yylen);                                       \
        yystate = *yyssp;                                         \
        goto yybackup;                                            \
      }                                                           \
    else                                                          \
      {                                                           \
        yyerror (ctx, yyscanner, YY_("syntax error: cannot back up")); \
        YYERROR;                                                  \
      }                                                           \
  while (0)

/* Backward compatibility with an undocumented macro.
   Use YYerror or YYUNDEF. */
#define YYERRCODE YYUNDEF


/* Enable debugging if requested.  */
#if YYDEBUG

# ifndef YYFPRINTF
#  include <stdio.h> /* INFRINGES ON USER NAME SPACE */
#  define YYFPRINTF fprintf
# endif

# define YYDPRINTF(Args)                        \
do {                                            \
  if (yydebug)                                  \
    YYFPRINTF Args;                             \
} while (0)




# define YY_SYMBOL_PRINT(Title, Kind, Value, Location)                    \
do {                                                                      \
  if (yydebug)                                                            \
    {                                                                     \
      YYFPRINTF (stderr, "%s ", Title);                                   \
      yy_symbol_print (stderr,                                            \
                  Kind, Value, ctx, yyscanner); \
      YYFPRINTF (stderr, "\n");                                           \
    }                                                                     \
} while (0)


/*-----------------------------------.
| Print this symbol's value on YYO.  |
`-----------------------------------*/

static void
yy_symbol_value_print (FILE *yyo,
                       yysymbol_kind_t yykind, YYSTYPE const * const yyvaluep, irs::ParserContext& ctx, yyscan_t yyscanner)
{
  FILE *yyoutput = yyo;
  YY_USE (yyoutput);
  YY_USE (ctx);
  YY_USE (yyscanner);
  if (!yyvaluep)
    return;
  YY_IGNORE_MAYBE_UNINITIALIZED_BEGIN
  YY_USE (yykind);
  YY_IGNORE_MAYBE_UNINITIALIZED_END
}


/*---------------------------.
| Print this symbol on YYO.  |
`---------------------------*/

static void
yy_symbol_print (FILE *yyo,
                 yysymbol_kind_t yykind, YYSTYPE const * const yyvaluep, irs::ParserContext& ctx, yyscan_t yyscanner)
{
  YYFPRINTF (yyo, "%s %s (",
             yykind < YYNTOKENS ? "token" : "nterm", yysymbol_name (yykind));

  yy_symbol_value_print (yyo, yykind, yyvaluep, ctx, yyscanner);
  YYFPRINTF (yyo, ")");
}

/*------------------------------------------------------------------.
| yy_stack_print -- Print the state stack from its BOTTOM up to its |
| TOP (included).                                                   |
`------------------------------------------------------------------*/

static void
yy_stack_print (yy_state_t *yybottom, yy_state_t *yytop)
{
  YYFPRINTF (stderr, "Stack now");
  for (; yybottom <= yytop; yybottom++)
    {
      int yybot = *yybottom;
      YYFPRINTF (stderr, " %d", yybot);
    }
  YYFPRINTF (stderr, "\n");
}

# define YY_STACK_PRINT(Bottom, Top)                            \
do {                                                            \
  if (yydebug)                                                  \
    yy_stack_print ((Bottom), (Top));                           \
} while (0)


/*------------------------------------------------.
| Report that the YYRULE is going to be reduced.  |
`------------------------------------------------*/

static void
yy_reduce_print (yy_state_t *yyssp, YYSTYPE *yyvsp,
                 int yyrule, irs::ParserContext& ctx, yyscan_t yyscanner)
{
  int yylno = yyrline[yyrule];
  int yynrhs = yyr2[yyrule];
  int yyi;
  YYFPRINTF (stderr, "Reducing stack by rule %d (line %d):\n",
             yyrule - 1, yylno);
  /* The symbols being reduced.  */
  for (yyi = 0; yyi < yynrhs; yyi++)
    {
      YYFPRINTF (stderr, "   $%d = ", yyi + 1);
      yy_symbol_print (stderr,
                       YY_ACCESSING_SYMBOL (+yyssp[yyi + 1 - yynrhs]),
                       &yyvsp[(yyi + 1) - (yynrhs)], ctx, yyscanner);
      YYFPRINTF (stderr, "\n");
    }
}

# define YY_REDUCE_PRINT(Rule)          \
do {                                    \
  if (yydebug)                          \
    yy_reduce_print (yyssp, yyvsp, Rule, ctx, yyscanner); \
} while (0)

/* Nonzero means print parse trace.  It is left uninitialized so that
   multiple parsers can coexist.  */
int yydebug;
#else /* !YYDEBUG */
# define YYDPRINTF(Args) ((void) 0)
# define YY_SYMBOL_PRINT(Title, Kind, Value, Location)
# define YY_STACK_PRINT(Bottom, Top)
# define YY_REDUCE_PRINT(Rule)
#endif /* !YYDEBUG */


/* YYINITDEPTH -- initial size of the parser's stacks.  */
#ifndef YYINITDEPTH
# define YYINITDEPTH 200
#endif

/* YYMAXDEPTH -- maximum size the stacks can grow to (effective only
   if the built-in stack extension method is used).

   Do not make this value too large; the results are undefined if
   YYSTACK_ALLOC_MAXIMUM < YYSTACK_BYTES (YYMAXDEPTH)
   evaluated with infinite-precision integer arithmetic.  */

#ifndef YYMAXDEPTH
# define YYMAXDEPTH 10000
#endif






/*-----------------------------------------------.
| Release the memory associated to this symbol.  |
`-----------------------------------------------*/

static void
yydestruct (const char *yymsg,
            yysymbol_kind_t yykind, YYSTYPE *yyvaluep, irs::ParserContext& ctx, yyscan_t yyscanner)
{
  YY_USE (yyvaluep);
  YY_USE (ctx);
  YY_USE (yyscanner);
  if (!yymsg)
    yymsg = "Deleting";
  YY_SYMBOL_PRINT (yymsg, yykind, yyvaluep, yylocationp);

  YY_IGNORE_MAYBE_UNINITIALIZED_BEGIN
  YY_USE (yykind);
  YY_IGNORE_MAYBE_UNINITIALIZED_END
}






/*----------.
| yyparse.  |
`----------*/

int
yyparse (irs::ParserContext& ctx, yyscan_t yyscanner)
{
/* Lookahead token kind.  */
int yychar;


/* The semantic value of the lookahead symbol.  */
/* Default value used for initialization, for pacifying older GCCs
   or non-GCC compilers.  */
YY_INITIAL_VALUE (static YYSTYPE yyval_default;)
YYSTYPE yylval YY_INITIAL_VALUE (= yyval_default);

    /* Number of syntax errors so far.  */
    int yynerrs = 0;

    yy_state_fast_t yystate = 0;
    /* Number of tokens to shift before error messages enabled.  */
    int yyerrstatus = 0;

    /* Refer to the stacks through separate pointers, to allow yyoverflow
       to reallocate them elsewhere.  */

    /* Their size.  */
    YYPTRDIFF_T yystacksize = YYINITDEPTH;

    /* The state stack: array, bottom, top.  */
    yy_state_t yyssa[YYINITDEPTH];
    yy_state_t *yyss = yyssa;
    yy_state_t *yyssp = yyss;

    /* The semantic value stack: array, bottom, top.  */
    YYSTYPE yyvsa[YYINITDEPTH];
    YYSTYPE *yyvs = yyvsa;
    YYSTYPE *yyvsp = yyvs;

  int yyn;
  /* The return value of yyparse.  */
  int yyresult;
  /* Lookahead symbol kind.  */
  yysymbol_kind_t yytoken = YYSYMBOL_YYEMPTY;
  /* The variables used to return semantic value and location from the
     action routines.  */
  YYSTYPE yyval;



#define YYPOPSTACK(N)   (yyvsp -= (N), yyssp -= (N))

  /* The number of symbols on the RHS of the reduced rule.
     Keep to zero when no symbol should be popped.  */
  int yylen = 0;

  YYDPRINTF ((stderr, "Starting parse\n"));

  yychar = YYEMPTY; /* Cause a token to be read.  */

  goto yysetstate;


/*------------------------------------------------------------.
| yynewstate -- push a new state, which is found in yystate.  |
`------------------------------------------------------------*/
yynewstate:
  /* In all cases, when you get here, the value and location stacks
     have just been pushed.  So pushing a state here evens the stacks.  */
  yyssp++;


/*--------------------------------------------------------------------.
| yysetstate -- set current state (the top of the stack) to yystate.  |
`--------------------------------------------------------------------*/
yysetstate:
  YYDPRINTF ((stderr, "Entering state %d\n", yystate));
  YY_ASSERT (0 <= yystate && yystate < YYNSTATES);
  YY_IGNORE_USELESS_CAST_BEGIN
  *yyssp = YY_CAST (yy_state_t, yystate);
  YY_IGNORE_USELESS_CAST_END
  YY_STACK_PRINT (yyss, yyssp);

  if (yyss + yystacksize - 1 <= yyssp)
#if !defined yyoverflow && !defined YYSTACK_RELOCATE
    YYNOMEM;
#else
    {
      /* Get the current used size of the three stacks, in elements.  */
      YYPTRDIFF_T yysize = yyssp - yyss + 1;

# if defined yyoverflow
      {
        /* Give user a chance to reallocate the stack.  Use copies of
           these so that the &'s don't force the real ones into
           memory.  */
        yy_state_t *yyss1 = yyss;
        YYSTYPE *yyvs1 = yyvs;

        /* Each stack pointer address is followed by the size of the
           data in use in that stack, in bytes.  This used to be a
           conditional around just the two extra args, but that might
           be undefined if yyoverflow is a macro.  */
        yyoverflow (YY_("memory exhausted"),
                    &yyss1, yysize * YYSIZEOF (*yyssp),
                    &yyvs1, yysize * YYSIZEOF (*yyvsp),
                    &yystacksize);
        yyss = yyss1;
        yyvs = yyvs1;
      }
# else /* defined YYSTACK_RELOCATE */
      /* Extend the stack our own way.  */
      if (YYMAXDEPTH <= yystacksize)
        YYNOMEM;
      yystacksize *= 2;
      if (YYMAXDEPTH < yystacksize)
        yystacksize = YYMAXDEPTH;

      {
        yy_state_t *yyss1 = yyss;
        union yyalloc *yyptr =
          YY_CAST (union yyalloc *,
                   YYSTACK_ALLOC (YY_CAST (YYSIZE_T, YYSTACK_BYTES (yystacksize))));
        if (! yyptr)
          YYNOMEM;
        YYSTACK_RELOCATE (yyss_alloc, yyss);
        YYSTACK_RELOCATE (yyvs_alloc, yyvs);
#  undef YYSTACK_RELOCATE
        if (yyss1 != yyssa)
          YYSTACK_FREE (yyss1);
      }
# endif

      yyssp = yyss + yysize - 1;
      yyvsp = yyvs + yysize - 1;

      YY_IGNORE_USELESS_CAST_BEGIN
      YYDPRINTF ((stderr, "Stack size increased to %ld\n",
                  YY_CAST (long, yystacksize)));
      YY_IGNORE_USELESS_CAST_END

      if (yyss + yystacksize - 1 <= yyssp)
        YYABORT;
    }
#endif /* !defined yyoverflow && !defined YYSTACK_RELOCATE */


  if (yystate == YYFINAL)
    YYACCEPT;

  goto yybackup;


/*-----------.
| yybackup.  |
`-----------*/
yybackup:
  /* Do appropriate processing given the current state.  Read a
     lookahead token if we need one and don't already have one.  */

  /* First try to decide what to do without reference to lookahead token.  */
  yyn = yypact[yystate];
  if (yypact_value_is_default (yyn))
    goto yydefault;

  /* Not known => get a lookahead token if don't already have one.  */

  /* YYCHAR is either empty, or end-of-input, or a valid lookahead.  */
  if (yychar == YYEMPTY)
    {
      YYDPRINTF ((stderr, "Reading a token\n"));
      yychar = yylex (&yylval, yyscanner);
    }

  if (yychar <= YYEOF)
    {
      yychar = YYEOF;
      yytoken = YYSYMBOL_YYEOF;
      YYDPRINTF ((stderr, "Now at end of input.\n"));
    }
  else if (yychar == YYerror)
    {
      /* The scanner already issued an error message, process directly
         to error recovery.  But do not keep the error token as
         lookahead, it is too special and may lead us to an endless
         loop in error recovery. */
      yychar = YYUNDEF;
      yytoken = YYSYMBOL_YYerror;
      goto yyerrlab1;
    }
  else
    {
      yytoken = YYTRANSLATE (yychar);
      YY_SYMBOL_PRINT ("Next token is", yytoken, &yylval, &yylloc);
    }

  /* If the proper action on seeing token YYTOKEN is to reduce or to
     detect an error, take that action.  */
  yyn += yytoken;
  if (yyn < 0 || YYLAST < yyn || yycheck[yyn] != yytoken)
    goto yydefault;
  yyn = yytable[yyn];
  if (yyn <= 0)
    {
      if (yytable_value_is_error (yyn))
        goto yyerrlab;
      yyn = -yyn;
      goto yyreduce;
    }

  /* Count tokens shifted since error; after three, turn off error
     status.  */
  if (yyerrstatus)
    yyerrstatus--;

  /* Shift the lookahead token.  */
  YY_SYMBOL_PRINT ("Shifting", yytoken, &yylval, &yylloc);
  yystate = yyn;
  YY_IGNORE_MAYBE_UNINITIALIZED_BEGIN
  *++yyvsp = yylval;
  YY_IGNORE_MAYBE_UNINITIALIZED_END

  /* Discard the shifted token.  */
  yychar = YYEMPTY;
  goto yynewstate;


/*-----------------------------------------------------------.
| yydefault -- do the default action for the current state.  |
`-----------------------------------------------------------*/
yydefault:
  yyn = yydefact[yystate];
  if (yyn == 0)
    goto yyerrlab;
  goto yyreduce;


/*-----------------------------.
| yyreduce -- do a reduction.  |
`-----------------------------*/
yyreduce:
  /* yyn is the number of a rule to reduce with.  */
  yylen = yyr2[yyn];

  /* If YYLEN is nonzero, implement the default value of the action:
     '$$ = $1'.

     Otherwise, the following line sets YYVAL to garbage.
     This behavior is undocumented and Bison
     users should not rely upon it.  Assigning to YYVAL
     unconditionally makes the parser a bit smaller, and it avoids a
     GCC warning that YYVAL may be used uninitialized.  */
  yyval = yyvsp[1-yylen];


  YY_REDUCE_PRINT (yyn);
  switch (yyn)
    {
  case 2: /* query: clause_list  */
#line 124 "iresearch/parser/lucene_parser.y"
                                    { ctx.EndClauseList(); }
#line 1361 "iresearch/parser/lucene_parser.cpp"
    break;

  case 3: /* clause_list: mod_clause  */
#line 128 "iresearch/parser/lucene_parser.y"
                                    { ctx.AddClause(irs::Conjunction::Or); }
#line 1367 "iresearch/parser/lucene_parser.cpp"
    break;

  case 4: /* clause_list: clause_list mod_clause  */
#line 129 "iresearch/parser/lucene_parser.y"
                                    { ctx.AddClause(irs::Conjunction::Or); }
#line 1373 "iresearch/parser/lucene_parser.cpp"
    break;

  case 5: /* clause_list: clause_list AND mod_clause  */
#line 130 "iresearch/parser/lucene_parser.y"
                                    { ctx.AddClause(irs::Conjunction::And); }
#line 1379 "iresearch/parser/lucene_parser.cpp"
    break;

  case 6: /* clause_list: clause_list OR mod_clause  */
#line 131 "iresearch/parser/lucene_parser.y"
                                    { ctx.AddClause(irs::Conjunction::Or); }
#line 1385 "iresearch/parser/lucene_parser.cpp"
    break;

  case 7: /* mod_clause: term_expr  */
#line 135 "iresearch/parser/lucene_parser.y"
                                    { ctx.last_mod = irs::Modifier::None; }
#line 1391 "iresearch/parser/lucene_parser.cpp"
    break;

  case 8: /* mod_clause: PLUS term_expr  */
#line 136 "iresearch/parser/lucene_parser.y"
                                    { ctx.last_mod = irs::Modifier::Required; }
#line 1397 "iresearch/parser/lucene_parser.cpp"
    break;

  case 9: /* mod_clause: MINUS term_expr  */
#line 137 "iresearch/parser/lucene_parser.y"
                                    { ctx.last_mod = irs::Modifier::Not; }
#line 1403 "iresearch/parser/lucene_parser.cpp"
    break;

  case 10: /* mod_clause: NOT term_expr  */
#line 138 "iresearch/parser/lucene_parser.y"
                                    { ctx.last_mod = irs::Modifier::Not; }
#line 1409 "iresearch/parser/lucene_parser.cpp"
    break;

  case 11: /* term_expr: boosted_expr  */
#line 142 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = (yyvsp[0].filter); }
#line 1415 "iresearch/parser/lucene_parser.cpp"
    break;

  case 12: /* term_expr: STAR COLON STAR  */
#line 143 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.AddAll(); }
#line 1421 "iresearch/parser/lucene_parser.cpp"
    break;

  case 13: /* term_expr: field_prefix term_expr  */
#line 144 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = (yyvsp[0].filter); }
#line 1427 "iresearch/parser/lucene_parser.cpp"
    break;

  case 14: /* term_expr: field_name LT range_bound  */
#line 147 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.AddRange("*", (yyvsp[0].sv), false, false); }
#line 1433 "iresearch/parser/lucene_parser.cpp"
    break;

  case 15: /* term_expr: field_name LE range_bound  */
#line 148 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.AddRange("*", (yyvsp[0].sv), false, true); }
#line 1439 "iresearch/parser/lucene_parser.cpp"
    break;

  case 16: /* term_expr: field_name GT range_bound  */
#line 149 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.AddRange((yyvsp[0].sv), "*", false, false); }
#line 1445 "iresearch/parser/lucene_parser.cpp"
    break;

  case 17: /* term_expr: field_name GE range_bound  */
#line 150 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.AddRange((yyvsp[0].sv), "*", true, false); }
#line 1451 "iresearch/parser/lucene_parser.cpp"
    break;

  case 20: /* field_name: TERM  */
#line 159 "iresearch/parser/lucene_parser.y"
                                    {
                                      if (!ctx.CheckField((yyvsp[0].sv))) {
                                        YYABORT;
                                      }
                                    }
#line 1461 "iresearch/parser/lucene_parser.cpp"
    break;

  case 21: /* boosted_expr: modified_term  */
#line 167 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = (yyvsp[0].filter); }
#line 1467 "iresearch/parser/lucene_parser.cpp"
    break;

  case 22: /* boosted_expr: word  */
#line 168 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.AddTerm((yyvsp[0].sv)); }
#line 1473 "iresearch/parser/lucene_parser.cpp"
    break;

  case 23: /* boosted_expr: word CARET threshold  */
#line 169 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.AddTerm((yyvsp[-2].sv));
                                      (yyval.filter)->SetBoost((yyvsp[0].fnum)); }
#line 1480 "iresearch/parser/lucene_parser.cpp"
    break;

  case 24: /* boosted_expr: word CARET threshold FUZZY  */
#line 171 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.AddFuzzy((yyvsp[-3].sv), (yyvsp[0].fuzzy).has_value,
                                                         (yyvsp[0].fuzzy).value);
                                      (yyval.filter)->SetBoost((yyvsp[-1].fnum)); }
#line 1488 "iresearch/parser/lucene_parser.cpp"
    break;

  case 25: /* boosted_expr: modified_term CARET threshold  */
#line 174 "iresearch/parser/lucene_parser.y"
                                    { (yyvsp[-2].filter)->SetBoost((yyvsp[0].fnum)); (yyval.filter) = (yyvsp[-2].filter); }
#line 1494 "iresearch/parser/lucene_parser.cpp"
    break;

  case 26: /* boosted_expr: modified_term CARET threshold FUZZY  */
#line 176 "iresearch/parser/lucene_parser.y"
                                    { (yyvsp[-3].filter)->SetBoost((yyvsp[-1].fnum));
                                      (yyval.filter) = &ctx.ApplyFuzzy((yyvsp[-3].filter), (yyvsp[0].fuzzy).has_value,
                                                           (yyvsp[0].fuzzy).value); }
#line 1502 "iresearch/parser/lucene_parser.cpp"
    break;

  case 27: /* modified_term: base_term  */
#line 182 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = (yyvsp[0].filter); }
#line 1508 "iresearch/parser/lucene_parser.cpp"
    break;

  case 28: /* modified_term: word FUZZY  */
#line 186 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.AddFuzzy((yyvsp[-1].sv), (yyvsp[0].fuzzy).has_value,
                                                         (yyvsp[0].fuzzy).value); }
#line 1515 "iresearch/parser/lucene_parser.cpp"
    break;

  case 29: /* modified_term: PREFIX FUZZY  */
#line 188 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.AddFuzzyPrefix(
                                        (yyvsp[-1].sv), (yyvsp[0].fuzzy).has_value, (yyvsp[0].fuzzy).value); }
#line 1522 "iresearch/parser/lucene_parser.cpp"
    break;

  case 30: /* modified_term: phrase FUZZY  */
#line 190 "iresearch/parser/lucene_parser.y"
                                    { if ((yyvsp[0].fuzzy).has_value) {
                                        ctx.SetSlop((yyvsp[-1].filter), (yyvsp[0].fuzzy).value);
                                      }
                                      (yyval.filter) = (yyvsp[-1].filter); }
#line 1531 "iresearch/parser/lucene_parser.cpp"
    break;

  case 31: /* base_term: phrase  */
#line 197 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = (yyvsp[0].filter); }
#line 1537 "iresearch/parser/lucene_parser.cpp"
    break;

  case 32: /* base_term: REGEX  */
#line 198 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.AddRegex((yyvsp[0].sv)); }
#line 1543 "iresearch/parser/lucene_parser.cpp"
    break;

  case 33: /* base_term: PREFIX  */
#line 199 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.AddPrefix((yyvsp[0].sv)); }
#line 1549 "iresearch/parser/lucene_parser.cpp"
    break;

  case 34: /* base_term: WILDCARD  */
#line 200 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.AddWildcard((yyvsp[0].sv)); }
#line 1555 "iresearch/parser/lucene_parser.cpp"
    break;

  case 35: /* base_term: range_expr  */
#line 201 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = (yyvsp[0].filter); }
#line 1561 "iresearch/parser/lucene_parser.cpp"
    break;

  case 36: /* base_term: ngram_expr  */
#line 202 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = (yyvsp[0].filter); }
#line 1567 "iresearch/parser/lucene_parser.cpp"
    break;

  case 37: /* base_term: group  */
#line 203 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = (yyvsp[0].filter); }
#line 1573 "iresearch/parser/lucene_parser.cpp"
    break;

  case 38: /* base_term: group AT NUMBER  */
#line 204 "iresearch/parser/lucene_parser.y"
                                    { ctx.SetMinMatch((yyvsp[-2].filter), ctx.Checked((yyvsp[0].num))); (yyval.filter) = (yyvsp[-2].filter); }
#line 1579 "iresearch/parser/lucene_parser.cpp"
    break;

  case 39: /* base_term: STAR  */
#line 205 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.AddFieldExists(); }
#line 1585 "iresearch/parser/lucene_parser.cpp"
    break;

  case 40: /* word: TERM  */
#line 209 "iresearch/parser/lucene_parser.y"
                                    { (yyval.sv) = (yyvsp[0].sv); }
#line 1591 "iresearch/parser/lucene_parser.cpp"
    break;

  case 41: /* word: NUMBER  */
#line 210 "iresearch/parser/lucene_parser.y"
                                    { (yyval.sv) = (yyvsp[0].num).text; }
#line 1597 "iresearch/parser/lucene_parser.cpp"
    break;

  case 42: /* word: FLOAT  */
#line 211 "iresearch/parser/lucene_parser.y"
                                    { (yyval.sv) = (yyvsp[0].flt).text; }
#line 1603 "iresearch/parser/lucene_parser.cpp"
    break;

  case 43: /* @1: %empty  */
#line 215 "iresearch/parser/lucene_parser.y"
                                    {
                                      (yyval.filter) = ctx.current_root;
                                      ctx.current_root = &ctx.BeginGroup();
                                    }
#line 1612 "iresearch/parser/lucene_parser.cpp"
    break;

  case 44: /* group: LPAREN @1 clause_list RPAREN  */
#line 219 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.EndGroup((yyvsp[-2].filter)); }
#line 1618 "iresearch/parser/lucene_parser.cpp"
    break;

  case 45: /* $@2: %empty  */
#line 225 "iresearch/parser/lucene_parser.y"
                                    { ctx.BeginPhrase(); }
#line 1624 "iresearch/parser/lucene_parser.cpp"
    break;

  case 46: /* phrase: QUOTE $@2 phrase_body QUOTE  */
#line 226 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.EndPhrase(); }
#line 1630 "iresearch/parser/lucene_parser.cpp"
    break;

  case 49: /* $@3: %empty  */
#line 232 "iresearch/parser/lucene_parser.y"
                                    { ctx.SetGap((yyvsp[0].gap)); }
#line 1636 "iresearch/parser/lucene_parser.cpp"
    break;

  case 51: /* phrase_part: word  */
#line 237 "iresearch/parser/lucene_parser.y"
                                    { ctx.AddPhraseTerm((yyvsp[0].sv)); }
#line 1642 "iresearch/parser/lucene_parser.cpp"
    break;

  case 52: /* phrase_part: PREFIX  */
#line 238 "iresearch/parser/lucene_parser.y"
                                    { ctx.AddPhrasePrefix((yyvsp[0].sv)); }
#line 1648 "iresearch/parser/lucene_parser.cpp"
    break;

  case 53: /* phrase_part: WILDCARD  */
#line 239 "iresearch/parser/lucene_parser.y"
                                    { ctx.AddPhraseWildcard((yyvsp[0].sv)); }
#line 1654 "iresearch/parser/lucene_parser.cpp"
    break;

  case 54: /* phrase_part: word FUZZY  */
#line 240 "iresearch/parser/lucene_parser.y"
                                    { ctx.AddPhraseFuzzy(
                                        (yyvsp[-1].sv), (yyvsp[0].fuzzy).has_value, (yyvsp[0].fuzzy).value); }
#line 1661 "iresearch/parser/lucene_parser.cpp"
    break;

  case 55: /* phrase_part: PREFIX FUZZY  */
#line 242 "iresearch/parser/lucene_parser.y"
                                    { ctx.AddPhraseFuzzyPrefix(
                                        (yyvsp[-1].sv), (yyvsp[0].fuzzy).has_value, (yyvsp[0].fuzzy).value); }
#line 1668 "iresearch/parser/lucene_parser.cpp"
    break;

  case 56: /* $@4: %empty  */
#line 250 "iresearch/parser/lucene_parser.y"
                                    { ctx.BeginNGram((yyvsp[0].fnum)); }
#line 1674 "iresearch/parser/lucene_parser.cpp"
    break;

  case 57: /* ngram_expr: FN_NGRAM LPAREN threshold $@4 ngram_terms RPAREN  */
#line 251 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.EndNGram(); }
#line 1680 "iresearch/parser/lucene_parser.cpp"
    break;

  case 58: /* $@5: %empty  */
#line 252 "iresearch/parser/lucene_parser.y"
                                    { ctx.BeginPhrase(); }
#line 1686 "iresearch/parser/lucene_parser.cpp"
    break;

  case 59: /* ngram_expr: FN_PHRASE LPAREN $@5 phrase_body RPAREN  */
#line 253 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.EndPhrase(); }
#line 1692 "iresearch/parser/lucene_parser.cpp"
    break;

  case 60: /* ngram_expr: FN_WILDCARD LPAREN WILDCARD RPAREN  */
#line 254 "iresearch/parser/lucene_parser.y"
                                          { (yyval.filter) = &ctx.AddWildcard((yyvsp[-1].sv)); }
#line 1698 "iresearch/parser/lucene_parser.cpp"
    break;

  case 61: /* ngram_expr: FN_WILDCARD LPAREN PREFIX RPAREN  */
#line 255 "iresearch/parser/lucene_parser.y"
                                          { (yyval.filter) = &ctx.AddWildcard((yyvsp[-1].sv)); }
#line 1704 "iresearch/parser/lucene_parser.cpp"
    break;

  case 62: /* ngram_expr: FN_WILDCARD LPAREN word RPAREN  */
#line 256 "iresearch/parser/lucene_parser.y"
                                          { (yyval.filter) = &ctx.AddWildcard((yyvsp[-1].sv)); }
#line 1710 "iresearch/parser/lucene_parser.cpp"
    break;

  case 63: /* ngram_expr: FN_FUZZY LPAREN word RPAREN  */
#line 257 "iresearch/parser/lucene_parser.y"
                                          { (yyval.filter) = &ctx.AddFuzzy((yyvsp[-1].sv), false, 0.F); }
#line 1716 "iresearch/parser/lucene_parser.cpp"
    break;

  case 64: /* ngram_expr: FN_FUZZY LPAREN word NUMBER RPAREN  */
#line 258 "iresearch/parser/lucene_parser.y"
                                          { (yyval.filter) = &ctx.AddFnFuzzy((yyvsp[-2].sv), ctx.Checked((yyvsp[-1].num))); }
#line 1722 "iresearch/parser/lucene_parser.cpp"
    break;

  case 65: /* $@6: %empty  */
#line 262 "iresearch/parser/lucene_parser.y"
                                    { ctx.BeginFn(); }
#line 1728 "iresearch/parser/lucene_parser.cpp"
    break;

  case 66: /* ngram_expr: FN_OR LPAREN $@6 fn_terms RPAREN  */
#line 263 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.EndFnAny(); }
#line 1734 "iresearch/parser/lucene_parser.cpp"
    break;

  case 67: /* $@7: %empty  */
#line 264 "iresearch/parser/lucene_parser.y"
                                    { ctx.BeginFn(); }
#line 1740 "iresearch/parser/lucene_parser.cpp"
    break;

  case 68: /* ngram_expr: FN_UNORDERED LPAREN $@7 fn_terms RPAREN  */
#line 265 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.EndFnAll(); }
#line 1746 "iresearch/parser/lucene_parser.cpp"
    break;

  case 69: /* $@8: %empty  */
#line 266 "iresearch/parser/lucene_parser.y"
                                    { ctx.BeginFn(); }
#line 1752 "iresearch/parser/lucene_parser.cpp"
    break;

  case 70: /* ngram_expr: FN_ATLEAST LPAREN NUMBER $@8 fn_terms RPAREN  */
#line 267 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.EndFnAtLeast(ctx.Checked((yyvsp[-3].num))); }
#line 1758 "iresearch/parser/lucene_parser.cpp"
    break;

  case 71: /* $@9: %empty  */
#line 268 "iresearch/parser/lucene_parser.y"
                                    { ctx.BeginFn(); }
#line 1764 "iresearch/parser/lucene_parser.cpp"
    break;

  case 72: /* ngram_expr: FN_ORDERED LPAREN $@9 fn_terms RPAREN  */
#line 269 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.EndFnOrdered(); }
#line 1770 "iresearch/parser/lucene_parser.cpp"
    break;

  case 73: /* $@10: %empty  */
#line 273 "iresearch/parser/lucene_parser.y"
                                                 { ctx.BeginFn(); }
#line 1776 "iresearch/parser/lucene_parser.cpp"
    break;

  case 74: /* ngram_expr: FN_MAXGAPS LPAREN NUMBER FN_ORDERED LPAREN $@10 fn_terms RPAREN RPAREN  */
#line 274 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.EndFnMaxGaps(ctx.Checked((yyvsp[-6].num))); }
#line 1782 "iresearch/parser/lucene_parser.cpp"
    break;

  case 75: /* $@11: %empty  */
#line 275 "iresearch/parser/lucene_parser.y"
                                                  { ctx.BeginFn(); }
#line 1788 "iresearch/parser/lucene_parser.cpp"
    break;

  case 76: /* ngram_expr: FN_MAXWIDTH LPAREN NUMBER FN_ORDERED LPAREN $@11 fn_terms RPAREN RPAREN  */
#line 276 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.EndFnMaxWidth(ctx.Checked((yyvsp[-6].num))); }
#line 1794 "iresearch/parser/lucene_parser.cpp"
    break;

  case 77: /* ngram_expr: FN_OTHER LPAREN fn_args RPAREN  */
#line 277 "iresearch/parser/lucene_parser.y"
                                      { ctx.Unsupported((yyvsp[-3].sv)); (yyval.filter) = nullptr; }
#line 1800 "iresearch/parser/lucene_parser.cpp"
    break;

  case 80: /* fn_source: word  */
#line 292 "iresearch/parser/lucene_parser.y"
                                    { ctx.AddFnTerm((yyvsp[0].sv)); }
#line 1806 "iresearch/parser/lucene_parser.cpp"
    break;

  case 81: /* fn_source: PREFIX  */
#line 293 "iresearch/parser/lucene_parser.y"
                                    { ctx.AddFnOther("a prefix"); }
#line 1812 "iresearch/parser/lucene_parser.cpp"
    break;

  case 82: /* fn_source: WILDCARD  */
#line 294 "iresearch/parser/lucene_parser.y"
                                    { ctx.AddFnOther("a wildcard"); }
#line 1818 "iresearch/parser/lucene_parser.cpp"
    break;

  case 83: /* fn_source: REGEX  */
#line 295 "iresearch/parser/lucene_parser.y"
                                    { ctx.AddFnOther("a regular expression"); }
#line 1824 "iresearch/parser/lucene_parser.cpp"
    break;

  case 84: /* fn_source: phrase  */
#line 296 "iresearch/parser/lucene_parser.y"
                                    { ctx.AddFnOther("a phrase"); }
#line 1830 "iresearch/parser/lucene_parser.cpp"
    break;

  case 85: /* fn_source: ngram_expr  */
#line 297 "iresearch/parser/lucene_parser.y"
                                    { ctx.AddFnOther("a function"); }
#line 1836 "iresearch/parser/lucene_parser.cpp"
    break;

  case 88: /* threshold: NUMBER  */
#line 306 "iresearch/parser/lucene_parser.y"
                                    { (yyval.fnum) = static_cast<float>(ctx.Checked((yyvsp[0].num))); }
#line 1842 "iresearch/parser/lucene_parser.cpp"
    break;

  case 89: /* threshold: FLOAT  */
#line 307 "iresearch/parser/lucene_parser.y"
                                    { (yyval.fnum) = ctx.Checked((yyvsp[0].flt)); }
#line 1848 "iresearch/parser/lucene_parser.cpp"
    break;

  case 90: /* ngram_terms: word  */
#line 311 "iresearch/parser/lucene_parser.y"
                                    { ctx.AddNGram((yyvsp[0].sv)); }
#line 1854 "iresearch/parser/lucene_parser.cpp"
    break;

  case 91: /* ngram_terms: ngram_terms word  */
#line 312 "iresearch/parser/lucene_parser.y"
                                    { ctx.AddNGram((yyvsp[0].sv)); }
#line 1860 "iresearch/parser/lucene_parser.cpp"
    break;

  case 92: /* range_expr: LBRACKET range_bound TO range_bound RBRACKET  */
#line 317 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.AddRange((yyvsp[-3].sv), (yyvsp[-1].sv), true, true); }
#line 1866 "iresearch/parser/lucene_parser.cpp"
    break;

  case 93: /* range_expr: LBRACE range_bound TO range_bound RBRACE  */
#line 319 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.AddRange((yyvsp[-3].sv), (yyvsp[-1].sv), false, false); }
#line 1872 "iresearch/parser/lucene_parser.cpp"
    break;

  case 94: /* range_expr: LBRACKET range_bound TO range_bound RBRACE  */
#line 321 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.AddRange((yyvsp[-3].sv), (yyvsp[-1].sv), true, false); }
#line 1878 "iresearch/parser/lucene_parser.cpp"
    break;

  case 95: /* range_expr: LBRACE range_bound TO range_bound RBRACKET  */
#line 323 "iresearch/parser/lucene_parser.y"
                                    { (yyval.filter) = &ctx.AddRange((yyvsp[-3].sv), (yyvsp[-1].sv), false, true); }
#line 1884 "iresearch/parser/lucene_parser.cpp"
    break;

  case 96: /* range_bound: word  */
#line 327 "iresearch/parser/lucene_parser.y"
                                    { (yyval.sv) = (yyvsp[0].sv); }
#line 1890 "iresearch/parser/lucene_parser.cpp"
    break;

  case 97: /* range_bound: STAR  */
#line 328 "iresearch/parser/lucene_parser.y"
                                    { (yyval.sv) = (yyvsp[0].sv); }
#line 1896 "iresearch/parser/lucene_parser.cpp"
    break;


#line 1900 "iresearch/parser/lucene_parser.cpp"

      default: break;
    }
  /* User semantic actions sometimes alter yychar, and that requires
     that yytoken be updated with the new translation.  We take the
     approach of translating immediately before every use of yytoken.
     One alternative is translating here after every semantic action,
     but that translation would be missed if the semantic action invokes
     YYABORT, YYACCEPT, or YYERROR immediately after altering yychar or
     if it invokes YYBACKUP.  In the case of YYABORT or YYACCEPT, an
     incorrect destructor might then be invoked immediately.  In the
     case of YYERROR or YYBACKUP, subsequent parser actions might lead
     to an incorrect destructor call or verbose syntax error message
     before the lookahead is translated.  */
  YY_SYMBOL_PRINT ("-> $$ =", YY_CAST (yysymbol_kind_t, yyr1[yyn]), &yyval, &yyloc);

  YYPOPSTACK (yylen);
  yylen = 0;

  *++yyvsp = yyval;

  /* Now 'shift' the result of the reduction.  Determine what state
     that goes to, based on the state we popped back to and the rule
     number reduced by.  */
  {
    const int yylhs = yyr1[yyn] - YYNTOKENS;
    const int yyi = yypgoto[yylhs] + *yyssp;
    yystate = (0 <= yyi && yyi <= YYLAST && yycheck[yyi] == *yyssp
               ? yytable[yyi]
               : yydefgoto[yylhs]);
  }

  goto yynewstate;


/*--------------------------------------.
| yyerrlab -- here on detecting error.  |
`--------------------------------------*/
yyerrlab:
  /* Make sure we have latest lookahead translation.  See comments at
     user semantic actions for why this is necessary.  */
  yytoken = yychar == YYEMPTY ? YYSYMBOL_YYEMPTY : YYTRANSLATE (yychar);
  /* If not already recovering from an error, report this error.  */
  if (!yyerrstatus)
    {
      ++yynerrs;
      yyerror (ctx, yyscanner, YY_("syntax error"));
    }

  if (yyerrstatus == 3)
    {
      /* If just tried and failed to reuse lookahead token after an
         error, discard it.  */

      if (yychar <= YYEOF)
        {
          /* Return failure if at end of input.  */
          if (yychar == YYEOF)
            YYABORT;
        }
      else
        {
          yydestruct ("Error: discarding",
                      yytoken, &yylval, ctx, yyscanner);
          yychar = YYEMPTY;
        }
    }

  /* Else will try to reuse lookahead token after shifting the error
     token.  */
  goto yyerrlab1;


/*---------------------------------------------------.
| yyerrorlab -- error raised explicitly by YYERROR.  |
`---------------------------------------------------*/
yyerrorlab:
  /* Pacify compilers when the user code never invokes YYERROR and the
     label yyerrorlab therefore never appears in user code.  */
  if (0)
    YYERROR;
  ++yynerrs;

  /* Do not reclaim the symbols of the rule whose action triggered
     this YYERROR.  */
  YYPOPSTACK (yylen);
  yylen = 0;
  YY_STACK_PRINT (yyss, yyssp);
  yystate = *yyssp;
  goto yyerrlab1;


/*-------------------------------------------------------------.
| yyerrlab1 -- common code for both syntax error and YYERROR.  |
`-------------------------------------------------------------*/
yyerrlab1:
  yyerrstatus = 3;      /* Each real token shifted decrements this.  */

  /* Pop stack until we find a state that shifts the error token.  */
  for (;;)
    {
      yyn = yypact[yystate];
      if (!yypact_value_is_default (yyn))
        {
          yyn += YYSYMBOL_YYerror;
          if (0 <= yyn && yyn <= YYLAST && yycheck[yyn] == YYSYMBOL_YYerror)
            {
              yyn = yytable[yyn];
              if (0 < yyn)
                break;
            }
        }

      /* Pop the current state because it cannot handle the error token.  */
      if (yyssp == yyss)
        YYABORT;


      yydestruct ("Error: popping",
                  YY_ACCESSING_SYMBOL (yystate), yyvsp, ctx, yyscanner);
      YYPOPSTACK (1);
      yystate = *yyssp;
      YY_STACK_PRINT (yyss, yyssp);
    }

  YY_IGNORE_MAYBE_UNINITIALIZED_BEGIN
  *++yyvsp = yylval;
  YY_IGNORE_MAYBE_UNINITIALIZED_END


  /* Shift the error token.  */
  YY_SYMBOL_PRINT ("Shifting", YY_ACCESSING_SYMBOL (yyn), yyvsp, yylsp);

  yystate = yyn;
  goto yynewstate;


/*-------------------------------------.
| yyacceptlab -- YYACCEPT comes here.  |
`-------------------------------------*/
yyacceptlab:
  yyresult = 0;
  goto yyreturnlab;


/*-----------------------------------.
| yyabortlab -- YYABORT comes here.  |
`-----------------------------------*/
yyabortlab:
  yyresult = 1;
  goto yyreturnlab;


/*-----------------------------------------------------------.
| yyexhaustedlab -- YYNOMEM (memory exhaustion) comes here.  |
`-----------------------------------------------------------*/
yyexhaustedlab:
  yyerror (ctx, yyscanner, YY_("memory exhausted"));
  yyresult = 2;
  goto yyreturnlab;


/*----------------------------------------------------------.
| yyreturnlab -- parsing is finished, clean up and return.  |
`----------------------------------------------------------*/
yyreturnlab:
  if (yychar != YYEMPTY)
    {
      /* Make sure we have latest lookahead translation.  See comments at
         user semantic actions for why this is necessary.  */
      yytoken = YYTRANSLATE (yychar);
      yydestruct ("Cleanup: discarding lookahead",
                  yytoken, &yylval, ctx, yyscanner);
    }
  /* Do not reclaim the symbols of the rule whose action triggered
     this YYABORT or YYACCEPT.  */
  YYPOPSTACK (yylen);
  YY_STACK_PRINT (yyss, yyssp);
  while (yyssp != yyss)
    {
      yydestruct ("Cleanup: popping",
                  YY_ACCESSING_SYMBOL (+*yyssp), yyvsp, ctx, yyscanner);
      YYPOPSTACK (1);
    }
#ifndef yyoverflow
  if (yyss != yyssa)
    YYSTACK_FREE (yyss);
#endif

  return yyresult;
}

#line 331 "iresearch/parser/lucene_parser.y"


void yyerror(irs::ParserContext& ctx, yyscan_t, const char *s) {
    ctx.error_message = s;
}

bool irs::ParseQuery(irs::ParserContext& ctx, std::string_view input) {
    irs::Scanner scanner{input};
    auto& root = *ctx.current_root;
    if (yyparse(ctx, scanner.yyscanner) != 0) {
        return false;
    }
    if (root.Empty()) {
        root.Add(std::make_unique<irs::Empty>(), irs::Occur::Must);
    }
    return true;
}
