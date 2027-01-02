<?php
// satpi server: takes the frames of one pass from a station
//
// The file "frames" is a CADU file, empty if the station heard nothing. It is
// only stored here. The worker checks every frame before it uses it.
declare(strict_types=1);
require __DIR__ . '/common.php';

const FRAME = 1024;
const MAX_BYTES = 16 * 1024 * 1024;
const MAX_WAITING = 40;                 // uploads of one station that are not processed yet
const LONGEST_PASS = 30 * 60;
const OLDEST = 7 * 86400;
const MIN_FREE = 40e9;                  // the disk is shared with other web sites

if ($_SERVER['REQUEST_METHOD'] !== 'POST') refuse(405, 'Use POST');
$id = station()['id'];

$satellite = $_SERVER['HTTP_X_SATPI_SATELLITE'] ?? '';
if (!in_array($satellite, ['3', '4'], true)) refuse(400, 'Unknown satellite');
$times = [];
foreach (['START', 'END'] as $name) {
    $text = $_SERVER["HTTP_X_SATPI_$name"] ?? '';
    $time = preg_match('/\A\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ\z/', $text) ? strtotime($text) : false;
    if ($time === false) refuse(400, 'Start or end of the pass is missing');
    $times[] = $time;
}
[$start, $end] = $times;
if ($end <= $start || $end - $start > LONGEST_PASS) refuse(400, 'Start and end of the pass do not fit together');
if ($end > time() + 300) refuse(400, 'The pass lies in the future. Is the clock of the station right?');
if ($start < time() - OLDEST) refuse(400, 'The pass is more than 7 days old');

// Only known fields, so that nobody stores anything else here
$sent = json_decode($_SERVER['HTTP_X_SATPI_REPORT'] ?? '{}', true);
$report = [];
foreach (['lat' => 90, 'lon' => 180, 'snr' => 60, 'gain' => 60] as $name => $limit)
    if (is_numeric($sent[$name] ?? null) && abs($sent[$name]) <= $limit) $report[$name] = round((float)$sent[$name], 1);
if (is_int($sent['recovered'] ?? null) && $sent['recovered'] > 0 && $sent['recovered'] < 20000) $report['recovered'] = $sent['recovered'];
if (($sent['carrier'] ?? null) === true) $report['carrier'] = true;
foreach (['antenna', 'version'] as $name)
    if (is_string($sent[$name] ?? null)) $report[$name] = mb_substr(preg_replace('/[^\p{L}\p{N} .,+()\/-]/u', '', $sent[$name]) ?? '', 0, 40);

if (!isset($_FILES['frames'])) refuse(400, 'The frames are missing');
$frames = body();
$size = (int)filesize($frames);
if ($size > MAX_BYTES) refuse(413, 'The file is too large');
if ($size % FRAME !== 0) refuse(400, 'The size is not a multiple of 1024 bytes');
if ($size > 0 && file_get_contents($frames, false, null, 0, 4) !== "\x1a\xcf\xfc\x1d") refuse(400, 'This is not a CADU file');
$incoming = DATA . '/incoming';
if (disk_free_space(DATA) < MIN_FREE) refuse(503, 'The server has no space left, the upload will be tried again');
if (!is_dir($incoming) && !mkdir($incoming, 0700, true)) refuse(500, 'The server cannot store uploads');
if (count(glob("$incoming/$id-*.json")) >= MAX_WAITING) refuse(429, 'Too many uploads are waiting, try again later');

$name = $incoming . '/' . $id . '-' . bin2hex(random_bytes(8));
if (!move_uploaded_file($frames, "$name.cadu")) refuse(500, 'The server could not store the upload');
// The worker looks for the .json file, so it comes last
$info = ['station' => $id, 'satellite' => (int)$satellite, 'start' => gmdate('Y-m-d\TH:i:s\Z', $start), 'end' => gmdate('Y-m-d\TH:i:s\Z', $end),
         'received' => gmdate('Y-m-d\TH:i:s\Z'), 'report' => (object)$report];
file_put_contents("$name.json.part", json_encode($info));
rename("$name.json.part", "$name.json");
answer(202, ['station' => $id, 'frames' => intdiv($size, FRAME)]);
