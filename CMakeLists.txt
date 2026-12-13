cmake_minimum_required(VERSION 3.16)
project(indimq-cpp VERSION 0.1.0 LANGUAGES C CXX)

option(INDIMQ_CPP_BUILD_TESTS "Build the tests" ${PROJECT_IS_TOP_LEVEL})
option(INDIMQ_CPP_BUILD_EXAMPLES "Build the examples" ${PROJECT_IS_TOP_LEVEL})
option(INDIMQ_CPP_WERROR "Treat warnings as errors" OFF)
# Where the indimq-c core comes from: an installed package, a local checkout
# (-DINDIMQ_C_SOURCE_DIR=...), or a download of the pinned release.
set(INDIMQ_C_SOURCE_DIR "" CACHE PATH "Local indimq-c checkout")
set(INDIMQ_C_GIT_REPOSITORY "https://github.com/kovaiedge/indimq-c.git" CACHE STRING "indimq-c repository")
set(INDIMQ_C_GIT_TAG "v0.1.0" CACHE STRING "indimq-c version")

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT TARGET indimq::indimq)
  if(INDIMQ_C_SOURCE_DIR)
    add_subdirectory(${INDIMQ_C_SOURCE_DIR} ${CMAKE_BINARY_DIR}/indimq-c EXCLUDE_FROM_ALL)
  else()
    find_package(indimq-c 0.1 QUIET)
    if(NOT indimq-c_FOUND)
      include(FetchContent)
      FetchContent_Declare(indimq-c GIT_REPOSITORY ${INDIMQ_C_GIT_REPOSITORY} GIT_TAG ${INDIMQ_C_GIT_TAG})
      FetchContent_MakeAvailable(indimq-c)
    endif()
  endif()
endif()

add_library(indimqcpp src/client.cpp src/sparkplug.cpp src/mqttsn.cpp)
add_library(indimq::cpp ALIAS indimqcpp)
target_include_directories(indimqcpp PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
  $<INSTALL_INTERFACE:include>)
target_link_libraries(indimqcpp PUBLIC indimq::indimq)
set_target_properties(indimqcpp PROPERTIES VERSION ${PROJECT_VERSION} SOVERSION 0)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
  target_compile_options(indimqcpp PRIVATE -Wall -Wextra -Wshadow -Wconversion -Wno-sign-conversion -Wnon-virtual-dtor -Wold-style-cast)
  if(INDIMQ_CPP_WERROR)
    target_compile_options(indimqcpp PRIVATE -Werror)
  endif()
endif()

if(INDIMQ_CPP_BUILD_TESTS)
  enable_testing()
  add_executable(test_cpp tests/test_client.cpp)
  target_link_libraries(test_cpp PRIVATE indimqcpp)
  add_test(NAME cpp COMMAND test_cpp)
  set_tests_properties(cpp PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 300)
endif()

if(INDIMQ_CPP_BUILD_EXAMPLES)
  foreach(ex pubsub request sparkplug_node mqttsn_sensor)
    add_executable(example_cpp_${ex} examples/${ex}.cpp)
    target_link_libraries(example_cpp_${ex} PRIVATE indimqcpp)
  endforeach()
endif()

include(GNUInstallDirs)
install(TARGETS indimqcpp
  ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
  LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR})
install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
