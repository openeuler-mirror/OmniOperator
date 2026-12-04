file(GLOB_RECURSE VECTORIZATION_LIST ${CMAKE_CURRENT_LIST_DIR}/*.cpp)
set(VECTORIZATION_TARGET vectorization)
add_library(${VECTORIZATION_TARGET} ${VECTORIZATION_LIST})

option(OMNI_ENABLE_ISAL_CRYPTO_MD5 "Auto-detect ISA-L Crypto for vectorized MD5" ON)
if(OMNI_ENABLE_ISAL_CRYPTO_MD5)
    set(OMNI_ISAL_CRYPTO_MD5_FOUND FALSE)
    # The ISA-L archive is pulled into the final shared libraries that consume
    # this target, so any linker option it needs must travel with it.
    add_library(omni_isal_crypto_md5 INTERFACE)
    # ISA-L's aarch64 MD5 multi-buffer objects are hand-written assembly.
    # LLD 15.0.4 mis-links them at its default optimization level: every digest
    # computed through isal_md5_ctx_mgr_* is wrong while the contexts report
    # COMPLETE. GNU ld links the same archive correctly, and LLD does too with
    # -O0. Only pass the option when this project really links with LLD.
    # Md5VectorFunction.cpp additionally self-tests the path at run time.
    if(CMAKE_SHARED_LINKER_FLAGS MATCHES "fuse-ld=[^ ;]*lld")
        target_link_options(omni_isal_crypto_md5 INTERFACE "LINKER:-O0")
        message(STATUS "ISA-L Crypto MD5: LLD detected, -O0 is passed to the final link")
    else()
        message(STATUS "ISA-L Crypto MD5: linker is not LLD, no -O0 is needed")
    endif()
    find_package(PkgConfig QUIET)
    if(PkgConfig_FOUND)
        pkg_check_modules(ISAL_CRYPTO QUIET IMPORTED_TARGET libisal_crypto)
    endif()

    if(TARGET PkgConfig::ISAL_CRYPTO)
        target_link_libraries(omni_isal_crypto_md5 INTERFACE PkgConfig::ISAL_CRYPTO)
        set(OMNI_ISAL_CRYPTO_MD5_FOUND TRUE)
    else()
        find_path(ISAL_CRYPTO_MD5_INCLUDE_DIR NAMES isa-l_crypto/md5_mb.h)
        find_library(ISAL_CRYPTO_MD5_LIBRARY NAMES isal_crypto libisal_crypto)
        if(ISAL_CRYPTO_MD5_INCLUDE_DIR AND ISAL_CRYPTO_MD5_LIBRARY)
            target_include_directories(${VECTORIZATION_TARGET} PRIVATE ${ISAL_CRYPTO_MD5_INCLUDE_DIR})
            target_link_libraries(omni_isal_crypto_md5 INTERFACE ${ISAL_CRYPTO_MD5_LIBRARY})
            set(OMNI_ISAL_CRYPTO_MD5_FOUND TRUE)
        endif()
    endif()

    if(OMNI_ISAL_CRYPTO_MD5_FOUND)
        # PUBLIC, not PRIVATE: a static library forwards PRIVATE dependencies to
        # its consumers as $<LINK_ONLY:...>, which carries the libraries but not
        # INTERFACE_LINK_OPTIONS, so the -O0 above would never reach the final
        # shared-library link that actually embeds ISA-L.
        target_link_libraries(${VECTORIZATION_TARGET} PUBLIC omni_isal_crypto_md5)
        target_compile_definitions(${VECTORIZATION_TARGET} PUBLIC OMNI_HAVE_ISAL_CRYPTO_MD5=1)
        message(STATUS "ISA-L Crypto detected: vectorized MD5 acceleration enabled")
    else()
        message(STATUS "ISA-L Crypto not detected: keeping the scalar MD5 implementation")
    endif()
else()
    message(STATUS "ISA-L Crypto MD5 detection disabled: keeping the scalar MD5 implementation")
endif()

find_package(fmt REQUIRED)
find_package(double-conversion REQUIRED)
find_package(folly REQUIRED)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    include(${CMAKE_CURRENT_LIST_DIR}/FollyArchive.cmake)
endif()
find_package(gflags REQUIRED)
if(NOT TARGET gflags::gflags)
    # This is a bit convoluted, but we want to be able to use gflags::gflags as a
    # target even when omni is built as a subproject which uses
    # `find_package(gflags)` which does not create a globally imported target that
    # we can ALIAS.
    add_library(gflags_gflags INTERFACE)
    target_link_libraries(gflags_gflags INTERFACE gflags)
    add_library(gflags::gflags ALIAS gflags_gflags)
endif()

target_precompile_headers(${VECTORIZATION_TARGET} PRIVATE
    <vector/vector.h>
    <vector/vector_helper.h>
    <type/data_type.h>
)

target_link_libraries(${VECTORIZATION_TARGET} PRIVATE util expression udf re2::re2 fmt::fmt double-conversion::double-conversion Folly::folly gflags::gflags)
file(GLOB EXPRESSION_HEAD_FILES ${SOURCE_ROOT}/src/vectorization/*.h)
install(FILES ${EXPRESSION_HEAD_FILES} DESTINATION ${CMAKE_INSTALL_PREFIX}/include/vectorization)

file(GLOB REGISTRATION_HEAD_FILES ${SOURCE_ROOT}/src/vectorization/registration/*.h)
install(FILES ${REGISTRATION_HEAD_FILES} DESTINATION ${CMAKE_INSTALL_PREFIX}/include/vectorization/registration)
