# A dependency that distributes only sources, such as protobuf and abseil,
# unixODBC, or OpenSSL and MIT Kerberos, from the same prebuilt artifact as the
# distribution package: the one scalar-labs/scalardb-analytics-third-party-deps
# built from its sources, at the version and hash packaging/dependencies.json
# declares. The artifact is an installation prefix and is used as shipped: its
# libraries find each other beside themselves.
{
  lib,
  stdenv,
  fetchurl,
  autoPatchelfHook,
  # The entry's name in packaging/dependencies.json.
  dependency,
  # The entry itself.
  pin,
  # The platform name packaging/dependencies.json keys its files by.
  platform,
}:
let
  # The release <dependency>-<version>[-r<revision>], as package.sh names it.
  tag = "${dependency}-${pin.version}" + lib.optionalString (pin ? revision) "-r${toString pin.revision}";
in
stdenv.mkDerivation {
  pname = "${dependency}-prebuilt";
  version = pin.version;
  src = fetchurl {
    url = "https://github.com/scalar-labs/scalardb-analytics-third-party-deps/releases/download/${tag}/${tag}-${platform}.tar.gz";
    hash = pin.artifacts.${platform};
  };
  # Executables such as protoc, which only a build runs, are built for
  # manylinux_2_28 and need libstdc++ and the artifact's libraries, which
  # Nix-built processes do not find. The libraries are left as shipped.
  nativeBuildInputs = lib.optionals stdenv.isLinux [ autoPatchelfHook ];
  buildInputs = lib.optionals stdenv.isLinux [ stdenv.cc.cc.lib ];
  dontBuild = true;
  dontFixup = true;
  installPhase = ''
    cp -R . $out
  ''
  + lib.optionalString stdenv.isLinux ''
    if [ -d $out/bin ]; then
      addAutoPatchelfSearchPath $out/lib
      autoPatchelf $out/bin
    fi
  '';
}
