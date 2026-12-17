{
  description = "Development environment for ScalarDB Analytics Connector";

  inputs = {
    nixpkgs.url = "https://flakehub.com/f/NixOS/nixpkgs/0";
    flake-parts.url = "github:hercules-ci/flake-parts";
    devshell = {
      url = "github:numtide/devshell";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    fenix = {
      url = "github:nix-community/fenix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    inputs@{
      nixpkgs,
      flake-parts,
      devshell,
      fenix,
      ...
    }:
    flake-parts.lib.mkFlake { inherit inputs; } {
      imports = [ ];

      flake = { };

      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
        "x86_64-darwin"
      ];

      perSystem =
        {
          config,
          self',
          inputs',
          pkgs,
          system,
          ...
        }:
        let
          rustToolchain = fenix.packages.${system}.stable.withComponents [
            "cargo"
            "clippy"
            "rust-analyzer"
            "rust-src"
            "rustc"
            "rustfmt"
          ];
          msrvToolchain = (fenix.packages.${system}.toolchainOf {
            channel = "1.94.1";
            sha256 = "sha256-zC8E38iDVJ1oPIzCqTk/Ujo9+9kx9dXq7wAwPMpkpg0=";
          }).withComponents [
            "cargo"
            "rustc"
          ];
          # The Apache Arrow ADBC PostgreSQL driver that the PostgreSQL
          # connector's tests load. The PyPI wheel ships one self-contained
          # shared library with libpq and OpenSSL linked statically; the
          # distribution package ships the same wheels (packaging/dependencies.json).
          adbcDriverPostgresqlPin =
            (builtins.fromJSON (builtins.readFile ./packaging/dependencies.json))
            .dependencies.adbc_driver_postgresql;
          duckdbPlatform = {
            "aarch64-darwin" = "osx_arm64";
            "x86_64-darwin" = "osx_amd64";
            "aarch64-linux" = "linux_arm64";
            "x86_64-linux" = "linux_amd64";
          }.${system};
          adbcDriverPostgresql = pkgs.stdenv.mkDerivation {
            pname = "adbc-driver-postgresql";
            version = adbcDriverPostgresqlPin.version;
            src = pkgs.fetchurl adbcDriverPostgresqlPin.wheels.${duckdbPlatform};
            # The manylinux library needs libstdc++ but carries no RUNPATH, and
            # Nix-built processes do not search the host's library directories.
            nativeBuildInputs = [
              pkgs.unzip
            ] ++ pkgs.lib.optionals pkgs.stdenv.isLinux [ pkgs.autoPatchelfHook ];
            buildInputs = pkgs.lib.optionals pkgs.stdenv.isLinux [ pkgs.stdenv.cc.cc.lib ];
            unpackPhase = "unzip -q $src";
            dontBuild = true;
            # The macOS library is used as shipped.
            dontFixup = pkgs.stdenv.isDarwin;
            # Install the library with an ADBC driver manifest, through which
            # connectors load the driver and learn its version. The manifest
            # names the library relative to itself, as in the distribution
            # package.
            installPhase = ''
              install -Dm755 adbc_driver_postgresql/libadbc_driver_postgresql.so \
                $out/lib/libadbc_driver_postgresql.so
              cat > $out/lib/adbc_driver_postgresql.toml <<EOF
              manifest_version = 1
              name = "${adbcDriverPostgresqlPin.name}"
              version = "${adbcDriverPostgresqlPin.version}"

              [Driver]
              shared = "libadbc_driver_postgresql.so"
              EOF
            '';
          };
          # The ADBC Driver Foundry MySQL driver that the MySQL connector's
          # tests load. Its tarball ships one self-contained shared library;
          # no build is published for x86_64-darwin.
          adbcDriverMysqlTarballs = {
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
          adbcDriverMysqlLibrary =
            if pkgs.stdenv.isDarwin then "libadbc_driver_mysql.dylib" else "libadbc_driver_mysql.so";
          adbcDriverMysql = pkgs.stdenv.mkDerivation {
            pname = "adbc-driver-mysql";
            version = "0.8.0";
            src = pkgs.fetchurl adbcDriverMysqlTarballs.${system};
            sourceRoot = ".";
            dontBuild = true;
            dontFixup = true;
            # Install the library with an ADBC driver manifest, through which
            # connectors load the driver.
            installPhase = ''
              install -Dm755 ${adbcDriverMysqlLibrary} $out/lib/${adbcDriverMysqlLibrary}
              cat > $out/lib/adbc_driver_mysql.toml <<EOF
              manifest_version = 1
              name = "ADBC Driver Foundry Driver for MySQL"
              version = "0.8.0"

              [Driver]
              shared = "$out/lib/${adbcDriverMysqlLibrary}"
              EOF
            '';
          };
          # The ADBC Driver Foundry Databricks driver that the Databricks
          # connector's tests load, from the release tarball the distribution
          # package ships (packaging/dependencies.json). It ships one
          # self-contained shared library; no build is published for
          # x86_64-darwin.
          adbcDriverDatabricksPin =
            (builtins.fromJSON (builtins.readFile ./packaging/dependencies.json))
            .dependencies.adbc_driver_databricks;
          adbcDriverDatabricksArchive = adbcDriverDatabricksPin.archives.${duckdbPlatform} or null;
          adbcDriverDatabricks = pkgs.stdenv.mkDerivation {
            pname = "adbc-driver-databricks";
            version = adbcDriverDatabricksPin.version;
            src = pkgs.fetchurl { inherit (adbcDriverDatabricksArchive) url hash; };
            sourceRoot = ".";
            dontBuild = true;
            dontFixup = true;
            # Install the library with an ADBC driver manifest, through which
            # connectors load the driver and learn its version. The manifest
            # names the library relative to itself, as in the distribution
            # package.
            installPhase = ''
              install -Dm755 ${adbcDriverDatabricksArchive.library} \
                $out/lib/${adbcDriverDatabricksArchive.library}
              cat > $out/lib/adbc_driver_databricks.toml <<EOF
              manifest_version = 1
              name = "${adbcDriverDatabricksPin.name}"
              version = "${adbcDriverDatabricksPin.version}"

              [Driver]
              shared = "${adbcDriverDatabricksArchive.library}"
              EOF
            '';
          };
          # Directory of the ADBC drivers that connector tests load.
          adbcDriverDirectory = "${
            pkgs.symlinkJoin {
              name = "adbc-drivers";
              paths = [
                adbcDriverPostgresql
              ]
              ++ pkgs.lib.optionals (adbcDriverMysqlTarballs ? ${system}) [ adbcDriverMysql ]
              ++ pkgs.lib.optionals (adbcDriverDatabricksArchive != null) [ adbcDriverDatabricks ];
            }
          }/lib";
          # The ODBC driver manager that connector-odbc links.
          odbcLibraryPath = pkgs.lib.makeLibraryPath [ pkgs.unixodbc ];
          # The Oracle Instant Client ODBC driver, which the Oracle
          # connector's tests use: Instant Client Basic and its ODBC package
          # in one directory, with `libsqora` linking to the driver, so that
          # the driver's path is the same on every platform. The driver finds
          # the client libraries beside itself. The driver's file name carries
          # the major version, such as `libsqora.so.23.1`.
          #
          # The tests need Instant Client 23: earlier ODBC drivers describe
          # `BOOLEAN` as a floating-point number. nixpkgs pins 23 only on
          # aarch64-darwin, and 21 and 19 on Linux, so on Linux the client is
          # Instant Client 23 from Oracle's release files instead: its Basic
          # and ODBC packages, of which only the libraries are installed.
          oracleInstantClient =
            if pkgs.stdenv.hostPlatform.isLinux then
              let
                version = "23.26.4.0.0";
                arch = if pkgs.stdenv.hostPlatform.isAarch64 then "arm64" else "x64";
                hashes = {
                  x64 = {
                    basic = "sha256-yrWao7QRs7UImORW+pqr/kjWfiXLwbsjMDgAOQzn3iY=";
                    odbc = "sha256-dmUnxK9EaGKYYpfjqhae1CWCuKtVoX1LkBKA6BT3DYo=";
                  };
                  arm64 = {
                    basic = "sha256-aI30Jsq7TllF6ECa4CKs0WuS/wZYLI2Try9B4/uaQvM=";
                    odbc = "sha256-cmWB1MH5LmiS5oOg9aQzL5pK/jHsj+bnn29Mu6y/i48=";
                  };
                };
              in
              pkgs.oracle-instantclient.overrideAttrs {
                inherit version;
                srcs = map (
                  component:
                  pkgs.fetchurl {
                    url = "https://download.oracle.com/otn_software/linux/instantclient/2326400/instantclient-${component}-linux.${arch}-${version}.zip";
                    hash = hashes.${arch}.${component};
                  }
                ) [ "basic" "odbc" ];
                # Both archives carry the same top-level `META-INF`, which the
                # second one overwrites.
                unpackCmd = "unzip -o $curSrc";
                sourceRoot = "instantclient_23_26";
                installPhase = ''
                  mkdir -p $out $dev $lib/lib
                  cp -P *.so* $lib/lib
                '';
              }
            else
              pkgs.oracle-instantclient;
          oracleOdbcDriver = pkgs.runCommand "oracle-odbc-driver" { } ''
            mkdir -p $out
            ln -s ${oracleInstantClient.lib}/lib/* $out/
            ln -s ${oracleInstantClient.lib}/lib/libsqora${pkgs.stdenv.hostPlatform.extensions.sharedLibrary}.${pkgs.lib.versions.major oracleInstantClient.version}.1 $out/libsqora
            test -e $out/libsqora
          '';
          # Directory of the ODBC drivers that connector tests load, each at
          # the path its Connector names: the PostgreSQL ODBC driver that
          # connector-odbc's tests reach a server through, the Microsoft
          # ODBC Driver 18 for SQL Server that the SQL Server through ODBC
          # connector's tests use, with its `share` beside its `lib` because
          # it loads its resources relative to its own path, and the Oracle
          # Instant Client ODBC driver. On Linux, the Kerberos and OpenSSL
          # libraries the connector loads for the SQL Server driver are beside
          # it, as in the distribution package: those nixpkgs patched the
          # driver to use.
          msodbcsql = pkgs.unixodbcDrivers.msodbcsql18;
          odbcDriverDirectory = pkgs.linkFarm "odbc-drivers" (
            {
              psqlodbcw = "${pkgs.unixodbcDrivers.psql}/lib/psqlodbcw.so";
              "msodbcsql18/lib/msodbcsql18" = "${msodbcsql}/${msodbcsql.driver}";
              "msodbcsql18/share" = "${msodbcsql}/share";
              instantclient = oracleOdbcDriver;
            }
            // pkgs.lib.optionalAttrs pkgs.stdenv.isLinux (
              pkgs.lib.listToAttrs (
                map
                  (
                    { package, file }:
                    pkgs.lib.nameValuePair "msodbcsql18/lib/${file}" "${pkgs.lib.getLib package}/lib/${file}"
                  )
                  [
                    { package = pkgs.libkrb5; file = "libkrb5.so.3"; }
                    { package = pkgs.libkrb5; file = "libgssapi_krb5.so.2"; }
                    { package = pkgs.openssl; file = "libcrypto.so.3"; }
                    { package = pkgs.openssl; file = "libssl.so.3"; }
                  ]
              )
            )
          );
          # Libraries the ODBC drivers load by file name, which on macOS they
          # find only through `DYLD_LIBRARY_PATH`: OpenSSL, which the SQL
          # Server driver loads at run time, and unixODBC's installer library,
          # which the Oracle driver links through its `@rpath`.
          odbcDriverLibraryPath = pkgs.lib.makeLibraryPath [
            pkgs.openssl
            pkgs.unixodbc
          ];
          # Libraries the workspace links: the ODBC driver manager, and on
          # macOS libiconv.
          libraryPath = pkgs.lib.makeLibraryPath (
            [ pkgs.unixodbc ] ++ pkgs.lib.optionals pkgs.stdenv.isDarwin [ pkgs.libiconv ]
          );
          # DuckDB v1.5.6, the version the DuckDB adapter targets, from its
          # release files instead of a source build: nixpkgs does not provide
          # this version, so no binary cache holds a build of it. The layout
          # gives the adapter's CMake build what the distribution build takes:
          #
          #   source/  the C++ headers and the extension loader source from the
          #            source archive
          #   static/  the static libraries the loadable extension carries
          #   lib/     the shared library the adapter's tests link
          #   bin/     the CLI the end-to-end test loads the extension into
          duckdbAssets = {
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
          }.${system};
          duckdbSha256 = {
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
          duckdbAsset =
            name:
            pkgs.fetchurl {
              url = "https://github.com/duckdb/duckdb/releases/download/v1.5.6/${name}";
              sha256 = duckdbSha256.${name};
            };
          duckdbSource = pkgs.fetchurl {
            url = "https://github.com/duckdb/duckdb/archive/refs/tags/v1.5.6.tar.gz";
            sha256 = "1fadcbe9e69e1470f9093b6bcde08daf477d729c449e59a807f45c346622099b";
          };
          duckdb = pkgs.stdenv.mkDerivation {
            pname = "duckdb-release";
            version = "1.5.6";
            dontUnpack = true;
            # The manylinux binaries need libstdc++ but carry no RUNPATH, and
            # the CLI names the host's dynamic loader.
            nativeBuildInputs = [
              pkgs.unzip
            ] ++ pkgs.lib.optionals pkgs.stdenv.isLinux [ pkgs.autoPatchelfHook ];
            buildInputs = pkgs.lib.optionals pkgs.stdenv.isLinux [ pkgs.stdenv.cc.cc.lib ];
            # The release files are used as shipped, apart from the Linux
            # binaries' library lookup.
            dontStrip = true;
            dontFixup = pkgs.stdenv.isDarwin;
            installPhase = ''
              mkdir -p $out/source $out/static $out/lib $out/bin
              tar -xzf ${duckdbSource} -C $out/source --strip-components=1 \
                duckdb-1.5.6/src/include \
                duckdb-1.5.6/extension/loader/dummy_static_extension_loader.cpp
              unzip -q ${duckdbAsset "static-libs-${duckdbAssets.static}.zip"} -d $out/static
              unzip -q ${duckdbAsset "libduckdb-${duckdbAssets.library}.zip"} 'libduckdb.*' -d $out/lib
              unzip -q ${duckdbAsset "duckdb_cli-${duckdbAssets.cli}.zip"} -d $out/bin
            '';
          };
          # The Substrait protobuf definitions of the specification version that
          # the Rust `substrait` crate pins; the DuckDB adapter generates its
          # C++ Substrait types from them.
          substraitProto = pkgs.fetchzip {
            url = "https://github.com/substrait-io/substrait/archive/refs/tags/v0.69.0.tar.gz";
            sha256 = "0ga2frvw9w22d8axamlb08b01piy44p3lphbnk9102vrymh5mgn6";
          };
          # Static protobuf and abseil for the DuckDB adapter's CMake build. The
          # loadable extension carries its own copy behind its export
          # restriction, as the distribution build's does: generated Substrait
          # code registers its descriptors in the protobuf it links when it is
          # loaded, and a second registration in one shared protobuf aborts.
          #
          # Neither project publishes static libraries, so they come, as for
          # the distribution package, from the prebuilt artifact that
          # scalar-labs/scalardb-analytics-third-party-deps built from their
          # sources, at the version and hash packaging/dependencies.json
          # declares. No artifact is built for x86_64-darwin, where the
          # adapter's build therefore finds no protobuf.
          protobufPin =
            (builtins.fromJSON (builtins.readFile ./packaging/dependencies.json)).dependencies.protobuf;
          # The release <dependency>-<version>[-r<revision>], as package.sh names it.
          protobufTag =
            "protobuf-${protobufPin.version}"
            + pkgs.lib.optionalString (protobufPin ? revision) "-r${toString protobufPin.revision}";
          protobufArtifact = pkgs.stdenvNoCC.mkDerivation {
            pname = "protobuf-prebuilt";
            version = protobufPin.version;
            src = pkgs.fetchurl {
              url = "https://github.com/scalar-labs/scalardb-analytics-third-party-deps/releases/download/${protobufTag}/${protobufTag}-${duckdbPlatform}.tar.gz";
              hash = protobufPin.artifacts.${duckdbPlatform};
            };
            # protoc, which the build runs, is built for manylinux_2_28 and
            # needs libstdc++, which Nix-built processes do not find on the
            # host.
            nativeBuildInputs = pkgs.lib.optionals pkgs.stdenv.isLinux [ pkgs.autoPatchelfHook ];
            buildInputs = pkgs.lib.optionals pkgs.stdenv.isLinux [ pkgs.stdenv.cc.cc.lib ];
            dontBuild = true;
            dontFixup = pkgs.stdenv.isDarwin;
            installPhase = "cp -R . $out";
          };
          # The Salesforce CLI, with which the Salesforce connector's org
          # tests prepare their org.
          salesforceCli = pkgs.callPackage ./nix/salesforce-cli.nix { };
        in
        {
          packages = {
            adbc-driver-postgresql = adbcDriverPostgresql;
          }
          // pkgs.lib.optionalAttrs (adbcDriverMysqlTarballs ? ${system}) {
            adbc-driver-mysql = adbcDriverMysql;
          }
          // pkgs.lib.optionalAttrs (adbcDriverDatabricksArchive != null) {
            adbc-driver-databricks = adbcDriverDatabricks;
          };

          _module.args.pkgs = import nixpkgs {
            inherit system;
            overlays = [
              devshell.overlays.default
            ];
            # The ODBC drivers of SQL Server and Oracle are the only unfree
            # packages allowed.
            config.allowUnfreePredicate =
              pkg:
              builtins.elem (pkgs.lib.getName pkg) [
                "msodbcsql18"
                "oracle-instantclient"
              ];
          };

          devShells.default = pkgs.devshell.mkShell {
            imports = [ (pkgs.devshell.importTOML ./devshell.toml) ];
            env = [
              {
                name = "ADBC_DRIVER_DIRECTORY";
                value = adbcDriverDirectory;
              }
              # Inputs of the DuckDB adapter's CMake build.
              {
                name = "SUBSTRAIT_PROTO_DIR";
                value = "${substraitProto}/proto";
              }
              {
                name = "DUCKDB_DIR";
                value = "${duckdb}";
              }
              {
                name = "CMAKE_PREFIX_PATH";
                value = pkgs.lib.makeSearchPath "" (
                  pkgs.lib.optionals (protobufPin.artifacts ? ${duckdbPlatform}) [ protobufArtifact ]
                  ++ [ pkgs.catch2_3 ]
                );
              }
              {
                name = "LIBRARY_PATH";
                value = libraryPath;
              }
              {
                name = "ODBC_DRIVER_DIRECTORY";
                value = "${odbcDriverDirectory}";
              }
            ]
            # Linux libraries carry no install path, so the ODBC driver
            # manager is found at run time through the search path.
            ++ pkgs.lib.optionals pkgs.stdenv.isLinux [
              {
                name = "LD_LIBRARY_PATH";
                value = odbcLibraryPath;
              }
            ]
            ++ pkgs.lib.optionals pkgs.stdenv.isDarwin [
              {
                name = "DYLD_LIBRARY_PATH";
                value = odbcDriverLibraryPath;
              }
            ];
            packages = [
              rustToolchain
              pkgs.clang
              pkgs.protobuf
              pkgs.cmake
              pkgs.ninja
              pkgs.pkg-config
              duckdb
              pkgs.unixodbc
              # The distribution package script (packaging/package.sh).
              pkgs.cargo-about
              pkgs.jq
              pkgs.unzip
              salesforceCli
            ] ++ pkgs.lib.optionals pkgs.stdenv.isDarwin [ pkgs.libiconv ];
          };

          # What the distribution package script (packaging/package.sh) needs
          # on macOS, without the DuckDB adapter's development inputs: the
          # distribution build takes DuckDB from pinned release files and
          # protobuf and abseil from their prebuilt artifact itself.
          devShells.package = pkgs.mkShellNoCC {
            name = "scalardb-analytics-connectors-package";
            shellHook = ''
              export LIBRARY_PATH="${libraryPath}"
            '';
            packages = [
              rustToolchain
              pkgs.clang
              pkgs.protobuf
              pkgs.cmake
              pkgs.cargo-about
              pkgs.jq
              pkgs.unzip
            ] ++ pkgs.lib.optionals pkgs.stdenv.isDarwin [ pkgs.libiconv ];
          };

          # What the documentation site (site/) needs to build.
          devShells.docs = pkgs.mkShellNoCC {
            name = "scalardb-analytics-connectors-docs";
            packages = [
              pkgs.nodejs
              pkgs.pnpm
            ];
          };

          devShells.msrv = pkgs.mkShellNoCC {
            name = "scalardb-analytics-connectors-msrv";
            shellHook = ''
              export ADBC_DRIVER_DIRECTORY="${adbcDriverDirectory}"
              export LIBRARY_PATH="${libraryPath}"
              export ODBC_DRIVER_DIRECTORY="${odbcDriverDirectory}"
            ''
            + pkgs.lib.optionalString pkgs.stdenv.isLinux ''
              export LD_LIBRARY_PATH="${odbcLibraryPath}"
            ''
            + pkgs.lib.optionalString pkgs.stdenv.isDarwin ''
              export DYLD_LIBRARY_PATH="${odbcDriverLibraryPath}"
            '';
            packages = [
              msrvToolchain
              pkgs.protobuf
              pkgs.unixodbc
            ] ++ pkgs.lib.optionals pkgs.stdenv.isDarwin [ pkgs.libiconv ];
          };
        };
    };
}
