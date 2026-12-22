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
          # The pins of the dependencies that the distribution package also
          # ships, which the development shells take as well.
          dependencies =
            (builtins.fromJSON (builtins.readFile ./packaging/dependencies.json)).dependencies;
          # The platform name packaging/dependencies.json keys its files by.
          platform = {
            "aarch64-darwin" = "osx_arm64";
            "aarch64-linux" = "linux_arm64";
            "x86_64-linux" = "linux_amd64";
          }.${system};
          adbcDrivers = pkgs.callPackage ./nix/adbc-drivers.nix {
            postgresqlPin = dependencies.adbc_driver_postgresql;
            mysqlPin = dependencies.adbc_driver_mysql;
            inherit platform;
          };
          # A prebuilt dependency, or null where no artifact is built for the
          # platform.
          prebuilt =
            dependency:
            if dependencies.${dependency}.artifacts ? ${platform} then
              pkgs.callPackage ./nix/prebuilt.nix {
                inherit dependency platform;
                pin = dependencies.${dependency};
              }
            else
              null;
          unixodbc = prebuilt "unixodbc";
          odbcDrivers = pkgs.callPackage ./nix/odbc-drivers.nix {
            inherit unixodbc platform;
            kerberos = prebuilt "kerberos";
            msodbcsqlPin = dependencies.msodbcsql18;
            kerberosPin = dependencies.kerberos;
            oracleOdbcDriver = pkgs.callPackage ./nix/oracle-odbc-driver.nix { };
          };
          duckdb = pkgs.callPackage ./nix/duckdb.nix { };
          substraitProto = pkgs.callPackage ./nix/substrait-proto.nix { };
          protobuf = prebuilt "protobuf";
          # The license of that protobuf release, whose protobuf-java the
          # Spark adapter's release jars carry relocated; its Maven artifact
          # carries no license text.
          protobufLicense = "${protobuf}/LICENSES/protobuf/LICENSE";
          # The Salesforce CLI, with which the Salesforce connector's org
          # tests prepare their org.
          salesforceCli = pkgs.callPackage ./nix/salesforce-cli.nix { };
          # Gradle, which builds the Java binding (bindings/java) and the Spark
          # adapter (adapters/spark), with the JDKs they target registered as
          # Java toolchains: 11 for the binding and 17 for the adapter, the
          # oldest Java that Spark 4 runs on.
          gradle = pkgs.gradle.override {
            javaToolchains = [
              pkgs.jdk11
              pkgs.jdk17
            ];
          };
          # Libraries the workspace links: the ODBC driver manager, and on
          # macOS libiconv.
          libraryPath = pkgs.lib.makeLibraryPath (
            [ unixodbc ] ++ pkgs.lib.optionals pkgs.stdenv.isDarwin [ pkgs.libiconv ]
          );
          # What the workspace's build and tests need from the environment,
          # which the default and msrv shells both set.
          workspaceEnv = [
            {
              name = "ADBC_DRIVER_DIRECTORY";
              value = "${adbcDrivers}/lib";
            }
            {
              name = "LIBRARY_PATH";
              value = libraryPath;
            }
            {
              name = "ODBC_DRIVER_DIRECTORY";
              value = "${odbcDrivers}";
            }
          ]
          # The workspace's binaries find the ODBC driver manager at run time
          # through the search path, as an application of the package finds it
          # beside the connector library.
          #
          # On Linux, the SQL Server driver also needs the libstdc++ and
          # libgcc_s that a host provides and Nix-built processes do not find
          # there. Microsoft builds the driver to link them dynamically, so
          # they are given through the search path rather than written into
          # the driver.
          ++ pkgs.lib.optionals pkgs.stdenv.isLinux [
            {
              name = "LD_LIBRARY_PATH";
              value = pkgs.lib.makeLibraryPath [
                unixodbc
                pkgs.stdenv.cc.cc.lib
              ];
            }
          ]
          # On macOS, the ODBC drivers also find through `DYLD_LIBRARY_PATH`
          # the OpenSSL that the SQL Server driver loads by its file name, and
          # unixODBC's installer library, which the SQL Server and Oracle
          # drivers link through their `@rpath`.
          ++ pkgs.lib.optionals pkgs.stdenv.isDarwin [
            {
              name = "DYLD_LIBRARY_PATH";
              value = pkgs.lib.makeLibraryPath [
                unixodbc
                pkgs.openssl
              ];
            }
          ];
        in
        {
          packages = {
            adbc-driver-postgresql = adbcDrivers.postgresql;
            adbc-driver-mysql = adbcDrivers.mysql;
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
            env = workspaceEnv ++ [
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
                value = pkgs.lib.makeSearchPath "" [
                  protobuf
                  pkgs.catch2_3
                ];
              }
              # The JDK that Gradle runs on. Gradle's wrapper uses its own JDK
              # only when JAVA_HOME is unset, and a JAVA_HOME inherited from
              # the machine may name a JDK this Gradle cannot run on, such as
              # Java 25, whose version its Kotlin DSL compiler cannot parse.
              {
                name = "JAVA_HOME";
                value = "${gradle.jdk}";
              }
              # For the Spark adapter's release jars.
              {
                name = "PROTOBUF_LICENSE_FILE";
                value = protobufLicense;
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
              # The distribution package script (packaging/package.sh).
              pkgs.cargo-about
              pkgs.jq
              pkgs.unzip
              salesforceCli
              gradle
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

          # What the Spark adapter's release jars (packaging/spark-jars.sh)
          # need, without the Rust and C++ toolchains: they take the native
          # libraries each platform's package build made.
          devShells.spark-package = pkgs.mkShellNoCC {
            name = "scalardb-analytics-connectors-spark-package";
            packages = [ gradle ];
            JAVA_HOME = "${gradle.jdk}";
            SUBSTRAIT_PROTO_DIR = "${substraitProto}/proto";
            PROTOBUF_LICENSE_FILE = protobufLicense;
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
            shellHook = pkgs.lib.concatMapStrings (
              { name, value }: "export ${name}=\"${value}\"\n"
            ) workspaceEnv;
            packages = [
              msrvToolchain
              pkgs.protobuf
            ] ++ pkgs.lib.optionals pkgs.stdenv.isDarwin [ pkgs.libiconv ];
          };
        };
    };
}
