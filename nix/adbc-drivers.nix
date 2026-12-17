# The directory of the ADBC drivers that connector tests load, as
# `ADBC_DRIVER_DIRECTORY`. Each driver is installed with an ADBC driver
# manifest, through which connectors load the driver and learn its version.
# The drivers themselves are in `passthru`; `mysql` and `databricks` are null
# where no build is published.
{
  lib,
  stdenv,
  fetchurl,
  symlinkJoin,
  unzip,
  autoPatchelfHook,
  # The `adbc_driver_postgresql` entry of packaging/dependencies.json.
  postgresqlPin,
  # The `adbc_driver_databricks` entry of packaging/dependencies.json.
  databricksPin,
  # The platform name packaging/dependencies.json keys its files by.
  platform,
}:
let
  system = stdenv.hostPlatform.system;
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
  # The ADBC Driver Foundry MySQL driver that the MySQL connector's tests
  # load. Its tarball ships one self-contained shared library; no build is
  # published for x86_64-darwin.
  mysqlTarballs = {
    "aarch64-darwin" = {
      url = "https://dbc-cdn.columnar.tech/mysql/v0.8.0/mysql_macos_arm64_v0.8.0.tar.gz";
      hash = "sha256-Lt9uyMQilEbrbV7Zi6ugOe0N3rLllBsx7rKAgWCI9PM=";
    };
    "aarch64-linux" = {
      url = "https://dbc-cdn.columnar.tech/mysql/v0.8.0/mysql_linux_arm64_v0.8.0.tar.gz";
      hash = "sha256-AQGrc+zFjzxAEW5egx4Jwce8ugU1XYbc9xYDSZTD9Us=";
    };
    "x86_64-linux" = {
      url = "https://dbc-cdn.columnar.tech/mysql/v0.8.0/mysql_linux_amd64_v0.8.0.tar.gz";
      hash = "sha256-uL72uaQxskbpLB+ed7R94y2/quh9vAjhSmIwiNqkY48=";
    };
  };
  mysqlLibrary =
    if stdenv.isDarwin then "libadbc_driver_mysql.dylib" else "libadbc_driver_mysql.so";
  mysql =
    if mysqlTarballs ? ${system} then
      stdenv.mkDerivation {
        pname = "adbc-driver-mysql";
        version = "0.8.0";
        src = fetchurl mysqlTarballs.${system};
        sourceRoot = ".";
        dontBuild = true;
        dontFixup = true;
        installPhase = ''
          install -Dm755 ${mysqlLibrary} $out/lib/${mysqlLibrary}
          cat > $out/lib/adbc_driver_mysql.toml <<EOF
          manifest_version = 1
          name = "ADBC Driver Foundry Driver for MySQL"
          version = "0.8.0"

          [Driver]
          shared = "$out/lib/${mysqlLibrary}"
          EOF
        '';
      }
    else
      null;
  # The ADBC Driver Foundry Databricks driver that the Databricks connector's
  # tests load, from the release tarball the distribution package ships. It
  # ships one self-contained shared library; no build is published for
  # x86_64-darwin.
  databricksArchive = databricksPin.archives.${platform} or null;
  databricks =
    if databricksArchive != null then
      stdenv.mkDerivation {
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
      }
    else
      null;
in
symlinkJoin {
  name = "adbc-drivers";
  paths = [
    postgresql
  ]
  ++ lib.optionals (mysql != null) [ mysql ]
  ++ lib.optionals (databricks != null) [ databricks ];
  passthru = { inherit postgresql mysql databricks; };
}
