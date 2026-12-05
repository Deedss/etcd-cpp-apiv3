# etcd_generate_protos(<out_var>
#   PROTO_DIR <dir>          root that the .proto files and their imports are relative to
#   OUT_DIR <dir>            where the generated .pb.h/.pb.cc files are written
#   PROTOS <file>...         .proto files relative to PROTO_DIR
#   GRPC_PROTOS <file>...    subset of PROTOS that also get gRPC service code)
#
# Sets <out_var> to the list of generated files. Must be called in the same
# directory as the target that compiles them.
function(etcd_generate_protos out_var)
  cmake_parse_arguments(ARG "" "PROTO_DIR;OUT_DIR" "PROTOS;GRPC_PROTOS" ${ARGN})

  # protobuf's own include dir, for google/protobuf/descriptor.proto
  set(import_args -I "${ARG_PROTO_DIR}")
  get_target_property(pb_includes protobuf::libprotobuf INTERFACE_INCLUDE_DIRECTORIES)
  foreach(dir IN LISTS pb_includes)
    if(dir)
      list(APPEND import_args -I "${dir}")
    endif()
  endforeach()

  file(MAKE_DIRECTORY "${ARG_OUT_DIR}")
  set(generated)
  foreach(proto IN LISTS ARG_PROTOS)
    string(REGEX REPLACE "\\.proto$" "" base "${ARG_OUT_DIR}/${proto}")
    set(outputs "${base}.pb.h" "${base}.pb.cc")
    set(args --cpp_out "${ARG_OUT_DIR}")
    set(deps protobuf::protoc)

    if(proto IN_LIST ARG_GRPC_PROTOS)
      list(APPEND outputs "${base}.grpc.pb.h" "${base}.grpc.pb.cc")
      list(APPEND args --grpc_out "${ARG_OUT_DIR}"
                       "--plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>")
      list(APPEND deps gRPC::grpc_cpp_plugin)
    endif()

    add_custom_command(
      OUTPUT  ${outputs}
      COMMAND protobuf::protoc ${args} ${import_args} "${ARG_PROTO_DIR}/${proto}"
      DEPENDS "${ARG_PROTO_DIR}/${proto}" ${deps}
      COMMENT "Generating C++ code from ${proto}"
      VERBATIM)
    list(APPEND generated ${outputs})
  endforeach()

  set(${out_var} ${generated} PARENT_SCOPE)
endfunction()
