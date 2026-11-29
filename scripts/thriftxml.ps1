# paths are relative to this script, so it works from any working directory
$root = Split-Path -Parent $PSScriptRoot
& "$root\tools\thrift-0.16.0.exe" --gen xml:no_namespaces,no_default_ns -out "$root\src\Parquet\Meta\" "$root\src\Parquet\Meta\parquet.thrift"
