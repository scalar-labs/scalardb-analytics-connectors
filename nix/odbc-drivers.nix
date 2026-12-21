# The directory of the ODBC drivers that connector tests load, as
# `ODBC_DRIVER_DIRECTORY`, each at the path its Connector names: the
# PostgreSQL ODBC driver that connector-odbc's tests reach a server through,
# the Microsoft ODBC Driver 18 for SQL Server that the SQL Server through ODBC
# connector's tests use, with its `share` beside its `lib` because it loads its
# resources relative to its own path, and the Oracle Instant Client ODBC
# driver. Every driver uses the prebuilt unixODBC that the workspace links.
#
# On Linux, the SQL Server driver is the distribution package's, from the same
# file packaging/dependencies.json declares and used as shipped, with the
# Kerberos and OpenSSL libraries the connector loads for it beside it, from
# the same prebuilt artifact as the package.
#
# The distribution package does not provide the SQL Server driver on macOS,
# where Microsoft's driver names unixODBC by its Homebrew path. For
# development there, the driver from Microsoft's release file is renamed to
# reference the prebuilt unixODBC by its search path (@rpath) instead, and
# signed again ad hoc; it loads OpenSSL by its file name
# (`DYLD_LIBRARY_PATH`).
{
  lib,
  stdenv,
  fetchurl,
  linkFarm,
  dpkg,
  darwin,
  psqlodbc,
  unixodbcDrivers,
  # The prebuilt unixODBC.
  unixodbc,
  # The prebuilt OpenSSL and MIT Kerberos; null where none is built.
  kerberos,
  # The `msodbcsql18` and `kerberos` entries of packaging/dependencies.json.
  msodbcsqlPin,
  kerberosPin,
  # The platform name packaging/dependencies.json keys its files by.
  platform,
  # The Oracle Instant Client ODBC driver (nix/oracle-odbc-driver.nix).
  oracleOdbcDriver,
}:
let
  psqlodbc' = psqlodbc.override { inherit unixodbc; };
  msodbcsql =
    if stdenv.isLinux then
      stdenv.mkDerivation {
        pname = "msodbcsql18";
        version = msodbcsqlPin.version;
        src = fetchurl (
          removeAttrs (lib.findFirst (
            download: download.format == "deb"
          ) null msodbcsqlPin.downloads.${platform}) [ "format" ]
        );
        nativeBuildInputs = [ dpkg ];
        unpackPhase = "dpkg -x $src .";
        dontBuild = true;
        dontFixup = true;
        # The package's files, placed as packaging/dependencies.json maps them.
        installPhase = lib.concatStrings (
          lib.mapAttrsToList (from: to: ''
            mkdir -p $(dirname $out/${to})
            cp -R ${from} $out/${to}
          '') msodbcsqlPin.files
        );
      }
    else
      stdenv.mkDerivation {
        pname = "msodbcsql18";
        version = unixodbcDrivers.msodbcsql18.version;
        # Microsoft's release file, as nixpkgs pins it.
        inherit (unixodbcDrivers.msodbcsql18) src;
        nativeBuildInputs = [ darwin.sigtool ];
        dontBuild = true;
        dontFixup = true;
        installPhase = ''
          mkdir -p $out/lib
          cp lib/libmsodbcsql.18.dylib $out/lib/msodbcsql18
          cp -R share $out/share
          install_name_tool \
            -change /opt/homebrew/lib/libodbcinst.2.dylib @rpath/libodbcinst.2.dylib \
            $out/lib/msodbcsql18
          codesign --force --sign - $out/lib/msodbcsql18
        '';
      };
in
linkFarm "odbc-drivers" (
  {
    psqlodbcw = "${psqlodbc'}/lib/psqlodbcw.so";
    "msodbcsql18/lib/msodbcsql18" = "${msodbcsql}/lib/msodbcsql18";
    "msodbcsql18/share" = "${msodbcsql}/share";
    instantclient = oracleOdbcDriver;
  }
  // lib.optionalAttrs (kerberos != null) (
    lib.listToAttrs (
      map (file: lib.nameValuePair "msodbcsql18/lib/${file}" "${kerberos}/lib/${file}") kerberosPin.lib
    )
  )
)
