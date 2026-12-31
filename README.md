# ClickHouse native client for PHP

`ext-clickhouse` lets you insert typed columns and read query results one
block at a time. The extension bundles [clickhouse-cpp](https://github.com/ClickHouse/clickhouse-cpp)
and supports LZ4 and ZSTD compression.

[Install](https://github.com/lucasacoutinho/clickhouse-php/blob/main/INSTALL.md) · [PHP API](clickhouse.stub.php) · [Packagist](https://packagist.org/packages/lucasacoutinho/ext-clickhouse)

## Run a query

With `extension=clickhouse` enabled, connect to the native TCP port.
The defaults are port `9000`, database `default`, and user `default` with
an empty password.

```php
use ClickHouse\Driver\Client;
use ClickHouse\Driver\ClientOptions;

$client = new Client(new ClientOptions('127.0.0.1'));
[$row] = $client->select('SELECT sum(number) AS total FROM numbers(1000)');

echo $row['total']; // 499500
```

## Requirements

| Component | Supported version |
| --- | --- |
| PHP | 7.4 through 8.6 |
| Compiler for source builds | GCC 8+, Clang 7+, or another C++17 compiler |
| ClickHouse C++ client | Bundled with the extension |

On PHP 8.1+, `ClickHouse\Driver\CompressionMethod` and
`ClickHouse\Driver\Type` are native backed enums. PHP 7.4 and 8.0 expose the
same names as final classes with integer constants. Code can use constants
such as `CompressionMethod::LZ4` on every supported PHP version. Methods that
return `Type` return integer constants on PHP 7.4 and 8.0, and enum cases on
PHP 8.1+.

## Working with data

Build a `Block` with one `Column` for each field in the insert. Use `select()`
for a small result or `selectByBlock()` to process a large result as it arrives.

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

### Streaming a query

Each 1.6.4 connection has a 64 KiB read buffer and a 64 KiB write buffer.
A result block can be larger than either buffer. Use `max_block_size` in
the query settings to request fewer rows per block.

The pull-based cursor API requires version 1.6.4. On 1.6.3, use `selectByBlock()`.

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

In 1.6.4, pass strings for exact values. `Column::create('Decimal(6, 2)', ['123'])`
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
use ClickHouse\Driver\CompressionMethod;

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

Clone the repository with its C++ dependency.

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

The native image includes `clickhouse.so`. Use the [PDO image](https://github.com/lucasacoutinho/clickhouse-php/blob/main/INSTALL.md#use-the-php-image)
if you need both extensions.

```bash
docker pull ghcr.io/lucasacoutinho/ext-clickhouse:php8.5-v1.6.4
```

To build your own image, run `docker build --build-arg PHP_VERSION=8.6 -t ext-clickhouse .`
from the extension directory.

## Bundled clickhouse-cpp

This release bundles [`d06c95b`](https://github.com/ClickHouse/clickhouse-cpp/commit/d06c95b1750a2f7d8fadc387fd5ab8bb5e85b00d)
for fixes to packet decoding and `FixedString` size validation. The library
reports version 2.6.2. Check the embedded version with
`php --ri clickhouse`.

Both PHP extensions share C++ types. Rebuild the PDO driver when changing
the client revision or its build flags. The [release guide](https://github.com/lucasacoutinho/clickhouse-php/blob/main/RELEASING.md)
explains how to update the pin.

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
