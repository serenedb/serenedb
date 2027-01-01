set(LIBXML2_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../libxml2")
set(LIBXML2_GENERATED_DIR "${CMAKE_CURRENT_BINARY_DIR}/include")

set_property(
    DIRECTORY
    APPEND
    PROPERTY CMAKE_CONFIGURE_DEPENDS "${LIBXML2_SOURCE_DIR}/VERSION"
)
file(STRINGS "${LIBXML2_SOURCE_DIR}/VERSION" VERSION)
string(REGEX MATCH "^([0-9]+)\\.([0-9]+)\\.([0-9]+)$" version "${VERSION}")
math(EXPR LIBXML_VERSION_NUMBER "${CMAKE_MATCH_1} * 10000 + ${CMAKE_MATCH_2} * 100 + ${CMAKE_MATCH_3}")
set(LIBXML_VERSION_EXTRA "")
set(MODULE_EXTENSION ".so")
foreach(
    feature
    C14N CATALOG DEBUG HTML ISO8859X OUTPUT PATTERN PUSH READER REGEXPS RELAXNG
    SAX1 SCHEMAS THREADS VALID WRITER XINCLUDE XPATH XPTR ZLIB
)
    set(WITH_${feature} 1)
endforeach()
foreach(feature HTTP ICONV ICU MODULES SCHEMATRON THREAD_ALLOC WINPATH)
    set(WITH_${feature} 0)
endforeach()
configure_file(
    "${LIBXML2_SOURCE_DIR}/include/libxml/xmlversion.h.in"
    "${LIBXML2_GENERATED_DIR}/libxml/xmlversion.h"
    @ONLY
)

set(HAVE_DECL_GETENTROPY 1)
set(HAVE_DECL_GLOB 1)
set(HAVE_DECL_MMAP 1)
set(HAVE_FUNC_ATTRIBUTE_DESTRUCTOR 1)
set(HAVE_STDINT_H 1)
set(XML_SYSCONFDIR "/usr/local/etc")
configure_file(
    "${LIBXML2_SOURCE_DIR}/config.h.cmake.in"
    "${LIBXML2_GENERATED_DIR}/config.h"
)

set(SRCS
    "${LIBXML2_SOURCE_DIR}/buf.c"
    "${LIBXML2_SOURCE_DIR}/c14n.c"
    "${LIBXML2_SOURCE_DIR}/catalog.c"
    "${LIBXML2_SOURCE_DIR}/chvalid.c"
    "${LIBXML2_SOURCE_DIR}/debugXML.c"
    "${LIBXML2_SOURCE_DIR}/dict.c"
    "${LIBXML2_SOURCE_DIR}/encoding.c"
    "${LIBXML2_SOURCE_DIR}/entities.c"
    "${LIBXML2_SOURCE_DIR}/error.c"
    "${LIBXML2_SOURCE_DIR}/globals.c"
    "${LIBXML2_SOURCE_DIR}/hash.c"
    "${LIBXML2_SOURCE_DIR}/HTMLparser.c"
    "${LIBXML2_SOURCE_DIR}/HTMLtree.c"
    "${LIBXML2_SOURCE_DIR}/list.c"
    "${LIBXML2_SOURCE_DIR}/parser.c"
    "${LIBXML2_SOURCE_DIR}/parserInternals.c"
    "${LIBXML2_SOURCE_DIR}/pattern.c"
    "${LIBXML2_SOURCE_DIR}/relaxng.c"
    "${LIBXML2_SOURCE_DIR}/SAX2.c"
    "${LIBXML2_SOURCE_DIR}/threads.c"
    "${LIBXML2_SOURCE_DIR}/tree.c"
    "${LIBXML2_SOURCE_DIR}/uri.c"
    "${LIBXML2_SOURCE_DIR}/valid.c"
    "${LIBXML2_SOURCE_DIR}/xinclude.c"
    "${LIBXML2_SOURCE_DIR}/xlink.c"
    "${LIBXML2_SOURCE_DIR}/xmlIO.c"
    "${LIBXML2_SOURCE_DIR}/xmlmemory.c"
    "${LIBXML2_SOURCE_DIR}/xmlreader.c"
    "${LIBXML2_SOURCE_DIR}/xmlregexp.c"
    "${LIBXML2_SOURCE_DIR}/xmlsave.c"
    "${LIBXML2_SOURCE_DIR}/xmlschemas.c"
    "${LIBXML2_SOURCE_DIR}/xmlschemastypes.c"
    "${LIBXML2_SOURCE_DIR}/xmlstring.c"
    "${LIBXML2_SOURCE_DIR}/xmlwriter.c"
    "${LIBXML2_SOURCE_DIR}/xpath.c"
    "${LIBXML2_SOURCE_DIR}/xpointer.c"
)

add_library(_libxml2 STATIC ${SRCS})

target_link_libraries(_libxml2 PRIVATE zlib-ng)

target_include_directories(_libxml2 BEFORE PUBLIC "${LIBXML2_GENERATED_DIR}")
target_include_directories(_libxml2 BEFORE PUBLIC "${LIBXML2_SOURCE_DIR}/include")
