<?php
// satpi server: lets a station check its ID and key, and see its own numbers
declare(strict_types=1);
require __DIR__ . '/common.php';

$id = station()['id'];
$stats = json_decode(@file_get_contents(DATA . "/stats/$id.json") ?: '{}', true);
answer(200, ['station' => $id, 'frames' => $stats['frames'] ?? 0, 'passes' => $stats['passes'] ?? 0,
             'last' => $stats['last'] ?? null, 'error' => $stats['error'] ?? '']);
