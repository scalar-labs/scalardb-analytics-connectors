# DuckDB v1.5.6, the version the DuckDB adapter targets, from its release
# files instead of a source build: nixpkgs does not provide this version, so no
# binary cache holds a build of it. The layout gives the adapter's CMake build
# what the distribution build takes:
#
#   source/  the C++ headers and the extension loader source from the source
#            archive
#   static/  the static libraries the loadable extension carries
#   lib/     the shared library the adapter's tests link
#   bin/     the CLI the end-to-end test loads the extension into
{
  lib,
  stdenv,
  fetchurl,
  unzip,
  autoPatchelfHook,
}:
let
  assets =
    {
      "aarch64-darwin" = {
        static = "osx-arm64";
        library = "osx-universal";
        cli = "osx-arm64";
      };
      "x86_64-darwin" = {
        static = "osx-amd64";
        library = "osx-universal";
        cli = "osx-amd64";
      };
      "aarch64-linux" = {
        static = "linux-arm64";
        library = "linux-arm64";
        cli = "linux-arm64";
      };
      "x86_64-linux" = {
        static = "linux-amd64";
        library = "linux-amd64";
        cli = "linux-amd64";
      };
    }
    .${stdenv.hostPlatform.system};
  sha256 = {
    "static-libs-osx-arm64.zip" = "e77c382fba15e3f5c0b3265d12e3a4de534699fdb91bcc9d10d4a857a58103d5";
    "static-libs-osx-amd64.zip" = "ff1d5092d4a495e9da831c3a2de5f2ee37b5f87ae23ec7e9aa7adb434bd8a134";
    "static-libs-linux-arm64.zip" = "56249751117a4c04289764e06eb431352ce33fb3f8e2f30401122d4d0e184139";
    "static-libs-linux-amd64.zip" = "ab3d1d33951b8cb8bdcae740d8e06adf66bfb7ee880a3f7052d7a35088e16d2d";
    "libduckdb-osx-universal.zip" = "e0bc007d9b0094c0970ac1847a8601d10aad07cbd2910ce586ec810f77b638d6";
    "libduckdb-linux-arm64.zip" = "b72ed9f05003f5e9d2015f7ceada6416b377d9dd33169cdde3c9e33897856eee";
    "libduckdb-linux-amd64.zip" = "b845005f5132a7d8180057c35e14a7626632258782f871a90861b19c1c03841b";
    "duckdb_cli-osx-arm64.zip" = "8e0f6825653f8d057922e6147db920bebf072cb41f4b041fd35521c18d7d126e";
    "duckdb_cli-osx-amd64.zip" = "ae74c8cd74304bde1d92d941aca37bc72084ee8daa5660913819d8a9e9d29331";
    "duckdb_cli-linux-arm64.zip" = "c544e92c9b7c31fc53c2139802cabd8e2d1b2b3e3f933117f31611239c1402db";
    "duckdb_cli-linux-amd64.zip" = "6e89deac1ebbc36eed0291caf8b567b030c7b86ac35998f71854e22b3c5d5e2f";
  };
  asset =
    name:
    fetchurl {
      url = "https://github.com/duckdb/duckdb/releases/download/v1.5.6/${name}";
      sha256 = sha256.${name};
    };
  source = fetchurl {
    url = "https://github.com/duckdb/duckdb/archive/refs/tags/v1.5.6.tar.gz";
    sha256 = "1fadcbe9e69e1470f9093b6bcde08daf477d729c449e59a807f45c346622099b";
  };
in
stdenv.mkDerivation {
  pname = "duckdb-release";
  version = "1.5.6";
  dontUnpack = true;
  # The manylinux binaries need libstdc++ but carry no RUNPATH, and the CLI
  # names the host's dynamic loader.
  nativeBuildInputs = [
    unzip
  ] ++ lib.optionals stdenv.isLinux [ autoPatchelfHook ];
  buildInputs = lib.optionals stdenv.isLinux [ stdenv.cc.cc.lib ];
  # The release files are used as shipped, apart from the Linux binaries'
  # library lookup.
  dontStrip = true;
  dontFixup = stdenv.isDarwin;
  installPhase = ''
    mkdir -p $out/source $out/static $out/lib $out/bin
    tar -xzf ${source} -C $out/source --strip-components=1 \
      duckdb-1.5.6/src/include \
      duckdb-1.5.6/extension/loader/dummy_static_extension_loader.cpp
    unzip -q ${asset "static-libs-${assets.static}.zip"} -d $out/static
    unzip -q ${asset "libduckdb-${assets.library}.zip"} 'libduckdb.*' -d $out/lib
    unzip -q ${asset "duckdb_cli-${assets.cli}.zip"} -d $out/bin
  '';
}
