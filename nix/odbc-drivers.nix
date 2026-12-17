# The directory of the ODBC drivers that connector tests load, as
# `ODBC_DRIVER_DIRECTORY`, each at the path its Connector names: the
# PostgreSQL ODBC driver that connector-odbc's tests reach a server through,
# the Microsoft ODBC Driver 18 for SQL Server that the SQL Server through ODBC
# connector's tests use, with its `share` beside its `lib` because it loads its
# resources relative to its own path, and the Oracle Instant Client ODBC
# driver. On Linux, the Kerberos and OpenSSL libraries the connector loads for
# the SQL Server driver are beside it, as in the distribution package: those
# nixpkgs patched the driver to use.
{
  lib,
  stdenv,
  linkFarm,
  unixodbcDrivers,
  libkrb5,
  openssl,
  # The Oracle Instant Client ODBC driver (nix/oracle-odbc-driver.nix).
  oracleOdbcDriver,
}:
let
  msodbcsql = unixodbcDrivers.msodbcsql18;
in
linkFarm "odbc-drivers" (
  {
    psqlodbcw = "${unixodbcDrivers.psql}/lib/psqlodbcw.so";
    "msodbcsql18/lib/msodbcsql18" = "${msodbcsql}/${msodbcsql.driver}";
    "msodbcsql18/share" = "${msodbcsql}/share";
    instantclient = oracleOdbcDriver;
  }
  // lib.optionalAttrs stdenv.isLinux (
    lib.listToAttrs (
      map
        (
          { package, file }:
          lib.nameValuePair "msodbcsql18/lib/${file}" "${lib.getLib package}/lib/${file}"
        )
        [
          { package = libkrb5; file = "libkrb5.so.3"; }
          { package = libkrb5; file = "libgssapi_krb5.so.2"; }
          { package = openssl; file = "libcrypto.so.3"; }
          { package = openssl; file = "libssl.so.3"; }
        ]
    )
  )
)
