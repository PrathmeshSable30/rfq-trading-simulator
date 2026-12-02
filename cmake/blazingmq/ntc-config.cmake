# libbmq's installed CMake package lists a dependency named "ntc" (Bloomberg's NTF networking
# library). NTF's own CMake package files are not reliable outside its build tree: one installed
# copy computes its library paths one folder too high, and both refer to a pkg-config target
# they never define. BlazingMQ itself finds NTF through pkg-config, and so does this file.
#
# These are static libraries, so the linker needs all of NTF's private dependencies too, in
# dependency order (it reads static libraries left to right). pkg-config's --static list gives
# exactly that. Each name is passed as an explicit -l flag: plain names like "ntc" or "bsl" would
# otherwise be taken for CMake targets of the same name and drop out of the link line.
find_package(PkgConfig REQUIRED)
pkg_check_modules(TS_NTC REQUIRED ntc)
if(NOT TARGET ntc)
  set(ts_ntc_link_flags "")
  foreach(lib IN LISTS TS_NTC_STATIC_LIBRARIES)
    list(APPEND ts_ntc_link_flags "-l${lib}")
  endforeach()
  add_library(ntc INTERFACE IMPORTED)
  target_include_directories(ntc INTERFACE ${TS_NTC_STATIC_INCLUDE_DIRS})
  target_link_directories(ntc INTERFACE ${TS_NTC_STATIC_LIBRARY_DIRS})
  target_link_libraries(ntc INTERFACE ${ts_ntc_link_flags} ${TS_NTC_STATIC_LDFLAGS_OTHER})
endif()
set(ntc_FOUND TRUE)
