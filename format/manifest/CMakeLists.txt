cmake_minimum_required(VERSION 3.16)
project(CryoVaultManifest LANGUAGES CXX)

add_library(cryovault-manifest cpp/manifest.cc)
target_compile_features(cryovault-manifest PUBLIC cxx_std_17)
target_include_directories(cryovault-manifest PUBLIC cpp)

add_executable(cryovault-manifest-inspect cpp/inspect.cc)
target_link_libraries(cryovault-manifest-inspect PRIVATE cryovault-manifest)

include(CTest)
if(BUILD_TESTING)
  add_executable(cryovault-manifest-test cpp/manifest_test.cc)
  target_link_libraries(cryovault-manifest-test PRIVATE cryovault-manifest)
  add_test(NAME manifest-golden-and-damage
           COMMAND cryovault-manifest-test "${CMAKE_CURRENT_SOURCE_DIR}/testdata/v1-page.json"
                   "${CMAKE_CURRENT_SOURCE_DIR}/testdata/v1-page-next.json"
                   "${CMAKE_CURRENT_SOURCE_DIR}/testdata/v1-wire-cases.tsv")
  add_test(NAME inspect-candidate-manifest
           COMMAND cryovault-manifest-inspect "${CMAKE_CURRENT_SOURCE_DIR}/testdata/v1-page.json")
  set_tests_properties(inspect-candidate-manifest PROPERTIES
    PASS_REGULAR_EXPRESSION "version=1 bundle=bundle-A attempt=attempt-B volume=volume-C generation=7 page=9 first_member=12 members=2")
  add_test(NAME inspect-candidate-continuation
           COMMAND cryovault-manifest-inspect "${CMAKE_CURRENT_SOURCE_DIR}/testdata/v1-page-next.json")
  set_tests_properties(inspect-candidate-continuation PROPERTIES
    PASS_REGULAR_EXPRESSION "version=1 bundle=bundle-A attempt=attempt-B volume=volume-C generation=7 page=10 first_member=14 members=1")
endif()
