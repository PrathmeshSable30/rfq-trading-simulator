# libbmq's installed CMake package lists a dependency named "zlib". BlazingMQ's own build maps
# that name to the system zlib (etc/cmake/BmqPackageProvider.cmake), but the mapping is not
# installed, so projects that use libbmq need to provide it. This file does exactly that.
find_package(ZLIB REQUIRED)
if(NOT TARGET zlib)
  add_library(zlib INTERFACE IMPORTED)
  target_link_libraries(zlib INTERFACE ZLIB::ZLIB)
endif()
set(zlib_FOUND TRUE)
