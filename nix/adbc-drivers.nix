# The directory of the ADBC drivers that connector tests load, as
# `ADBC_DRIVER_DIRECTORY`. Each driver is installed with an ADBC driver
# manifest, through which connectors load the driver and learn its version.
# The drivers themselves are in `passthru`.
{
  lib,
  stdenv,
  fetchurl,
  symlinkJoin,
  unzip,
  autoPatchelfHook,
  # The `adbc_driver_<name>` entries of packaging/dependencies.json.
  postgresqlPin,
  databricksPin,
  mysqlPin,
  # The platform name packaging/dependencies.json keys its files by.
  platform,
}:
let
  # The Apache Arrow ADBC PostgreSQL driver that the PostgreSQL connector's
  # tests load. The PyPI wheel ships one self-contained shared library with
  # libpq and OpenSSL linked statically; the distribution package ships the
  # same wheels.
  postgresql = stdenv.mkDerivation {
    pname = "adbc-driver-postgresql";
    version = postgresqlPin.version;
    src = fetchurl postgresqlPin.wheels.${platform};
    # The manylinux library needs libstdc++ but carries no RUNPATH, and
    # Nix-built processes do not search the host's library directories.
    nativeBuildInputs = [
      unzip
    ] ++ lib.optionals stdenv.isLinux [ autoPatchelfHook ];
    buildInputs = lib.optionals stdenv.isLinux [ stdenv.cc.cc.lib ];
    unpackPhase = "unzip -q $src";
    dontBuild = true;
    # The macOS library is used as shipped.
    dontFixup = stdenv.isDarwin;
    # The manifest names the library relative to itself, as in the
    # distribution package.
    installPhase = ''
      install -Dm755 adbc_driver_postgresql/libadbc_driver_postgresql.so \
        $out/lib/libadbc_driver_postgresql.so
      cat > $out/lib/adbc_driver_postgresql.toml <<EOF
      manifest_version = 1
      name = "${postgresqlPin.name}"
      version = "${postgresqlPin.version}"

      [Driver]
      shared = "libadbc_driver_postgresql.so"
      EOF
    '';
  };
  # The ADBC Driver Foundry Databricks driver that the Databricks connector's
  # tests load, from the release archive the distribution package ships. Its
  # archive ships one self-contained shared library.
  databricksArchive = databricksPin.archives.${platform};
  databricks = stdenv.mkDerivation {
    pname = "adbc-driver-databricks";
    version = databricksPin.version;
    src = fetchurl { inherit (databricksArchive) url hash; };
    sourceRoot = ".";
    dontBuild = true;
    dontFixup = true;
    # The manifest names the library relative to itself, as in the
    # distribution package.
    installPhase = ''
      install -Dm755 ${databricksArchive.library} $out/lib/${databricksArchive.library}
      cat > $out/lib/adbc_driver_databricks.toml <<EOF
      manifest_version = 1
      name = "${databricksPin.name}"
      version = "${databricksPin.version}"

      [Driver]
      shared = "${databricksArchive.library}"
      EOF
    '';
  };
  # The ADBC Driver Foundry MySQL driver that the MySQL connector's tests
  # load. Its archive ships one self-contained shared library.
  mysqlArchive = mysqlPin.archives.${platform};
  mysql = stdenv.mkDerivation {
    pname = "adbc-driver-mysql";
    version = mysqlPin.version;
    src = fetchurl { inherit (mysqlArchive) url hash; };
    sourceRoot = ".";
    dontBuild = true;
    dontFixup = true;
    installPhase = ''
      install -Dm755 ${mysqlArchive.library} $out/lib/${mysqlArchive.library}
      cat > $out/lib/adbc_driver_mysql.toml <<EOF
      manifest_version = 1
      name = "${mysqlPin.name}"
      version = "${mysqlPin.version}"

      [Driver]
      shared = "$out/lib/${mysqlArchive.library}"
      EOF
    '';
  };
in
symlinkJoin {
  name = "adbc-drivers";
  paths = [
    postgresql
    databricks
    mysql
  ];
  passthru = { inherit postgresql databricks mysql; };
}
