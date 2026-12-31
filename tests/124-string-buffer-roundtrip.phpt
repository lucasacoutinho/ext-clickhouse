--TEST--
Native block inserts and reads preserve binary strings across stream and compression boundaries
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php
require __DIR__ . '/clickhouse_test.inc';
clickhouse_test_skip();
?>
--FILE--
<?php
require __DIR__ . '/clickhouse_test.inc';

use ClickHouse\Driver\{Block, Client, ClientOptions, Column, CompressionMethod};

$values = ['', str_repeat('a', 65535), str_repeat("\0x", 32768), str_repeat('b', 65537)];
for ($i = 0; $i < 2048; ++$i) {
    $values[] = pack('V', $i) . str_repeat('payload', 9);
}
$block = new Block();
$block->appendColumn('id', Column::create('UInt32', array_keys($values)));
$block->appendColumn('payload', Column::create('String', $values));

foreach ([CompressionMethod::None, CompressionMethod::LZ4, CompressionMethod::ZSTD] as $method) {
    $client = new Client(new ClientOptions(
        getenv('CLICKHOUSE_HOST') ?: 'localhost', (int) (getenv('CLICKHOUSE_PORT') ?: 9000),
        getenv('CLICKHOUSE_DB') ?: 'default', getenv('CLICKHOUSE_USER') ?: 'default',
        getenv('CLICKHOUSE_PASS') ?: '', $method,
        false, 1, 5, false, true, 5000, 0, 0, null, [], 30, 5, 3, 32768
    ));
    $client->execute('CREATE TEMPORARY TABLE buffer_test (id UInt32, payload String) ENGINE = Memory');
    $client->insert('buffer_test', $block);
    $rows = $client->select('SELECT id, payload FROM buffer_test ORDER BY id SETTINGS max_block_size = 513');
    var_dump(array_column($rows, 'payload', 'id') === $values);
    $client->ping();
}
?>
--EXPECT--
bool(true)
bool(true)
bool(true)
