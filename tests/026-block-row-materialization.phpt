--TEST--
Block::toArray() preserves duplicate keys, binary strings and independent row values
--EXTENSIONS--
clickhouse
--FILE--
<?php
use ClickHouse\Driver\{Block, Column};

$strings = ["a\0b", "a\0b", "a\0c", "a\0c", "", "", "end"];
$block = new Block();
$block->appendColumn('name', Column::create('Int8', range(1, 7)));
$block->appendColumn('7', Column::create('String', $strings));
$block->appendColumn('07', Column::create('UInt32', range(11, 17)));
$block->appendColumn('name', Column::create('String', $strings));
$block->appendColumn('7', Column::create('UInt32', range(21, 27)));

$rows = $block->toArray();
foreach ($strings as $i => $value) {
    if ($rows[$i] !== ['name' => $value, 7 => 21 + $i, '07' => 11 + $i]) {
        throw new RuntimeException("Unexpected row $i");
    }
}
$rows[0]['name'][0] = 'z';
unset($rows[2]);
var_dump($rows[1]['name'] === "a\0b", $rows[3]['name'] === "a\0c");
var_dump(array_column($block->toArray(), 'name') === $strings);

$wide = new Block();
$column = Column::create('UInt8', [1]);
for ($i = 0; $i < 2048; $i++) {
    $wide->appendColumn("c$i", $column);
}
$wide->appendColumn('c0', Column::create('UInt8', [2]));
$row = $wide->toArray()[0];
var_dump(count($row) === 2048 && $row['c0'] === 2 && $row['c2047'] === 1);
?>
--EXPECT--
bool(true)
bool(true)
bool(true)
bool(true)
