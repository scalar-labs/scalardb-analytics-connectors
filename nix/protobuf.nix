# Static protobuf and abseil for the DuckDB adapter's CMake build. The loadable
# extension carries its own copy behind its export restriction, as the
# distribution build's does: generated Substrait code registers its
# descriptors in the protobuf it links when it is loaded, and a second
# registration in one shared protobuf aborts.
#
# Neither project publishes static libraries, so they come, as for the
# distribution package, from the prebuilt artifact that
# scalar-labs/scalardb-analytics-third-party-deps built from their sources,
# at the version and hash packaging/dependencies.json declares. No artifact is
# built for x86_64-darwin.
{
  lib,
  stdenv,
  fetchurl,
  autoPatchelfHook,
  # The `protobuf` entry of packaging/dependencies.json.
  pin,
  # The platform name packaging/dependencies.json keys its files by.
  platform,
}:
let
  # The release <dependency>-<version>[-r<revision>], as package.sh names it.
  tag = "protobuf-${pin.version}" + lib.optionalString (pin ? revision) "-r${toString pin.revision}";
in
stdenv.mkDerivation {
  pname = "protobuf-prebuilt";
  version = pin.version;
  src = fetchurl {
    url = "https://github.com/scalar-labs/scalardb-analytics-third-party-deps/releases/download/${tag}/${tag}-${platform}.tar.gz";
    hash = pin.artifacts.${platform};
  };
  # protoc, which the build runs, is built for manylinux_2_28 and needs
  # libstdc++, which Nix-built processes do not find on the host.
  nativeBuildInputs = lib.optionals stdenv.isLinux [ autoPatchelfHook ];
  buildInputs = lib.optionals stdenv.isLinux [ stdenv.cc.cc.lib ];
  dontBuild = true;
  dontFixup = stdenv.isDarwin;
  installPhase = "cp -R . $out";
}
