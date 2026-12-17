# The Substrait protobuf definitions of the specification version that the
# Rust `substrait` crate pins; the DuckDB adapter generates its C++ Substrait
# types from them.
{ fetchzip }:
fetchzip {
  url = "https://github.com/substrait-io/substrait/archive/refs/tags/v0.69.0.tar.gz";
  sha256 = "0ga2frvw9w22d8axamlb08b01piy44p3lphbnk9102vrymh5mgn6";
}
