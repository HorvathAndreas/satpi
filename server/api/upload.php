<?php
// satpi server: takes the frames of one pass from a station
//
// The body is the CADU file, empty if the station heard nothing. The file is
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
foreach (['antenna', 'version'] as $name)
    if (is_string($sent[$name] ?? null)) $report[$name] = mb_substr(preg_replace('/[^\p{L}\p{N} .,+()\/-]/u', '', $sent[$name]) ?? '', 0, 40);

if ((int)($_SERVER['CONTENT_LENGTH'] ?? 0) > MAX_BYTES) refuse(413, 'The file is too large');
$incoming = DATA . '/incoming';
if (disk_free_space(DATA) < MIN_FREE) refuse(503, 'The server has no space left, the upload will be tried again');
if (!is_dir($incoming) && !mkdir($incoming, 0700, true)) refuse(500, 'The server cannot store uploads');
if (count(glob("$incoming/$id-*.json")) >= MAX_WAITING) refuse(429, 'Too many uploads are waiting, try again later');

$name = $incoming . '/' . $id . '-' . bin2hex(random_bytes(8));
$in = fopen('php://input', 'rb');
$out = fopen("$name.part", 'xb');
$size = $in && $out ? stream_copy_to_stream($in, $out, MAX_BYTES + 1) : false;
if ($size === false || !fclose($out)) { @unlink("$name.part"); refuse(500, 'The server could not store the upload'); }
$first = (string)file_get_contents("$name.part", false, null, 0, 4);
$problem = match (true) {
    $size !== (int)($_SERVER['CONTENT_LENGTH'] ?? 0) => 'The upload is incomplete',
    $size % FRAME !== 0 => 'The size is not a multiple of 1024 bytes',
    $size > 0 && $first !== "\x1a\xcf\xfc\x1d" => 'This is not a CADU file',
    default => null,
};
if ($problem !== null) { unlink("$name.part"); refuse(400, $problem); }

rename("$name.part", "$name.cadu");
// The worker looks for the .json file, so it comes last
$info = ['station' => $id, 'satellite' => (int)$satellite, 'start' => gmdate('Y-m-d\TH:i:s\Z', $start), 'end' => gmdate('Y-m-d\TH:i:s\Z', $end),
         'received' => gmdate('Y-m-d\TH:i:s\Z'), 'report' => (object)$report];
file_put_contents("$name.json.part", json_encode($info));
rename("$name.json.part", "$name.json");
answer(202, ['station' => $id, 'frames' => intdiv($size, FRAME)]);
