To regenerate Thrift wrapper:

1. Grab the [latest parquet.thrift](https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift) and replace `parquet.thrift` in this (Meta) folder.
2. Run `scripts/thriftxml.ps1`, which re-generates `parquet.xml` in this folder from `parquet.thrift`.
3. Run `dotnet run scripts/thriftgen.cs`, which re-generates `Parquet.cs` in this folder from `parquet.xml`.

Both scripts can be run from any directory.
