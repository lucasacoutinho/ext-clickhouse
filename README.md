<div align="center">
  <h1>ext-clickhouse</h1>
  <p>
    A native ClickHouse client for PHP. It speaks the native TCP protocol and
    ships the C++ client inside <code>clickhouse.so</code>.
  </p>
  <p>
    <a href="https://github.com/lucasacoutinho/clickhouse-php/actions/workflows/ci.yml"><img alt="Build status" src="https://img.shields.io/github/actions/workflow/status/lucasacoutinho/clickhouse-php/ci.yml?branch=main&style=for-the-badge&labelColor=000000"></a>
    <a href="https://packagist.org/packages/lucasacoutinho/ext-clickhouse"><img alt="Packagist version" src="https://img.shields.io/packagist/v/lucasacoutinho/ext-clickhouse?style=for-the-badge&labelColor=000000"></a>
    <a href="#requirements"><img alt="PHP 7.4 through 8.6" src="https://img.shields.io/badge/PHP-7.4%20to%208.6-777BB4?style=for-the-badge&logo=php&logoColor=white&labelColor=000000"></a>
    <a href="https://github.com/lucasacoutinho/ext-clickhouse/blob/main/LICENSE"><img alt="MIT license" src="https://img.shields.io/github/license/lucasacoutinho/ext-clickhouse?style=for-the-badge&labelColor=000000"></a>
  </p>
</div>

## Getting started

Install the extension with [PIE](https://github.com/php/pie):

```bash
pie install lucasacoutinho/ext-clickhouse
```

Enable it in `php.ini`:

```ini
extension=clickhouse
```

Create a client and check the connection:

```php
use ClickHouse\Driver\Client;
use ClickHouse\Driver\ClientOptions;
use ClickHouse\Driver\CompressionMethod;

$client = new Client(new ClientOptions(
    '127.0.0.1',
    9000,
    'default',
    'default',
    '',
    CompressionMethod::LZ4
));

$client->ping();
```

The driver connects to ClickHouse over its native TCP port, usually `9000`.
It supports LZ4 and ZSTD compression, TLS, typed columns, inserts, and
block-by-block result streaming without an HTTP or cURL transport.

## Requirements

| Component | Supported version |
| --- | --- |
| PHP | 7.4 through 8.6 |
| Compiler for source builds | GCC 8+, Clang 7+, or another C++17 compiler |
| ClickHouse C++ client | Bundled with the extension |

CI builds and tests every supported PHP version.

On PHP 8.1+, `ClickHouse\Driver\CompressionMethod` and
`ClickHouse\Driver\Type` are native backed enums. PHP 7.4 and 8.0 expose the
same names as final classes with integer constants. Code can use constants
such as `CompressionMethod::LZ4` on every supported PHP version. Methods that
return `Type` return integer constants on PHP 7.4 and 8.0, and enum cases on
PHP 8.1+.

## Working with data

```php
use ClickHouse\Driver\Block;
use ClickHouse\Driver\Column;

$client->execute(
    'CREATE TABLE IF NOT EXISTS test '
    . '(id UInt64, name String) ENGINE = Memory'
);

$block = new Block();
$block->appendColumn('id', Column::create('UInt64', [1, 2, 3]));
$block->appendColumn(
    'name',
    Column::create('String', ['Alice', 'Bob', 'Charlie'])
);

$client->insert('test', $block);

$rows = $client->select('SELECT * FROM test ORDER BY id');

$client->selectByBlock('SELECT * FROM test', function (Block $block): void {
    foreach ($block->toArray() as $row) {
        // Process one result block at a time.
    }
});
```

The public PHP API is declared in
[`clickhouse.stub.php`](clickhouse.stub.php).

### Streaming a query

`beginSelect()` starts a query on this client. Each `nextBlock()` returns a
non-empty `Block`, or `null` at the end. Call `cancel()` if you stop early.
It drains the response and is safe to call after the final block.

```php
$client->beginSelect('SELECT number FROM numbers(1000000)', null, null, 'export-42');
try {
    while (($block = $client->nextBlock()) !== null) {
        foreach ($block->toArray() as $row) {
            echo $row['number'], "\n";
        }
    }
} finally {
    $client->cancel();
}
$stats = $client->getLastQueryStats();
```

Only one query can run on a client. Use `isSelecting()` to check its state.
Calling `nextBlock()` without an active query throws `ValidationException`.
For `selectByBlock()`, returning `false` or throwing from a data, progress or
profile callback stops further callbacks. Cancellation takes effect on the
next data block. An exception is rethrown after draining.

`getLastQueryStats()` returns the supplied `query_id` (empty by default) and
the accumulated `rows`, `bytes`, `total_rows`, `written_rows` and
`written_bytes` progress counters. Rows read by the server can exceed rows
returned. A block insert records its row count on success. Counters that
exceed `PHP_INT_MAX` are returned as decimal strings.

### Decimal values

Pass strings for exact values. `Column::create('Decimal(6, 2)', ['123'])`
stores `123.00`. Convert callers that previously supplied scaled integers to
explicit decimal strings, for example `'1.23'`. Excess fractional digits
raise `ValidationException`. Precision must be 1 through 38 and scale must
be between zero and precision. Cast Decimal256 columns to String in SQL
before selecting them. If an unsupported decimal reaches the wire reader,
the client reconnects to discard the unread packet. Session settings and
temporary tables are lost on that connection.

## TLS

Pass an SSL option array as the 15th `ClientOptions` constructor argument.
When SSL is enabled, the client uses system CA locations and SNI unless the
options override them.

```php
$client = new Client(new ClientOptions(
    'host.example.com',
    9440,
    'default',
    'default',
    'secret',
    CompressionMethod::LZ4,
    false,
    1,
    5,
    false,
    true,
    5000,
    0,
    0,
    [
        'ca_file' => '/path/to/ca.pem',
        'client_cert' => '/path/to/client.crt',
        'client_key' => '/path/to/client.key',
    ]
));
```

## Build from source

Clone the initialized submodule, then use the standard PHP extension build
flow:

```bash
git clone --recurse-submodules https://github.com/lucasacoutinho/clickhouse-php.git
cd clickhouse-php/native/ext-clickhouse

phpize
./configure --enable-clickhouse
make
make install
```

If the repository was cloned without `--recursive`, initialize the dependency
before building:

```bash
git submodule update --init --recursive
```

## Docker

After publication, use the versioned tag for 1.6.4 or the rolling tag for
the latest published image.

```bash
docker pull ghcr.io/lucasacoutinho/ext-clickhouse:php8.6-v1.6.4
docker pull ghcr.io/lucasacoutinho/ext-clickhouse:php8.6-latest
```

Build the image locally with a different PHP version when needed:

```bash
docker build --build-arg PHP_VERSION=8.6 -t ext-clickhouse .
```

## Bundled clickhouse-cpp

The repository pins `clickhouse-cpp` as a git submodule and compiles it into
`clickhouse.so`. Users do not install or link a separate system copy.
`phpinfo()` reports the embedded client version.

The submodule pins upstream commit `14782abaec50af8a81e6d4f47b434fac0fc77948`.
The library reports v2.6.2. Since the extension's v1.6.2 release (`cdc6dfc`),
upstream added validation of FixedString widths, including under LowCardinality.
This post-tag snapshot preserves DateTime timezone metadata, validates array
element types and compressed block sizes, flushes the handshake addendum
before the first query, and reports premature socket EOF as a protocol error.
It also rejects unbalanced and overly nested type names, reads the ProfileInfo
flags as bytes, zeroes ServerInfo fields missing from a server Hello, and names
the CA file or directory when loading it fails.

The build explicitly preserves native Bool values, Abseil-backed wide integers,
and the optional C++ endpoint API. Rebuild `ext-clickhouse-pdo` against this
revision and use matching 1.6.x native extensions because both modules share
C++ types.

The submodule SHA is part of the extension source and release contract. New
pins should prefer upstream tags. A post-tag pin must document the fixes it
needs and pass the full PHP matrix. Source archives include the initialized
submodule so PIE can build without running git commands.

Starting with v1.6.4, `ext-clickhouse`, `ext-clickhouse-pdo`, and
`clickhouse-laravel` share a release number. The bundled `clickhouse-cpp`
library follows its own versioning.

A dependency-only bug fix or security update can be a patch release. Observable
protocol, type, or TLS changes require a minor release. PHP API or ABI breaks
require a major release.

## Testing

Run the PHPT suite against a live ClickHouse server:

```bash
CLICKHOUSE_HOST=127.0.0.1 make test
```

The GitHub Actions matrix also runs integration tests, sanitizers, coverage,
formatting, and clang-tidy.

## Contributing

Send changes to [clickhouse-php](https://github.com/lucasacoutinho/clickhouse-php)
under `native/ext-clickhouse`. Open an
[issue](https://github.com/lucasacoutinho/clickhouse-php/issues) with the PHP
version, ClickHouse version, and a minimal reproduction for driver problems.

## License

[MIT](LICENSE)
