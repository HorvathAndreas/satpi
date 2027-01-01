<?php
// satpi server: gives a new station its ID
//
// Body: JSON with public_key and, if the owner wants to, name and mail.
// The same key always gets the same ID, so asking twice does no harm.
declare(strict_types=1);
require __DIR__ . '/common.php';

const PER_DAY = 100;                    // new stations altogether
const PER_DAY_AND_ADDRESS = 5;

if ($_SERVER['REQUEST_METHOD'] !== 'POST') refuse(405, 'Use POST');
if ((int)($_SERVER['CONTENT_LENGTH'] ?? 0) > 2000) refuse(413, 'The request is too large');
$sent = json_decode(file_get_contents('php://input', false, null, 0, 2001) ?: '', true);
$public = is_array($sent) && is_string($sent['public_key'] ?? null) ? $sent['public_key'] : '';
check_time();
if (!signed($public)) refuse(401, 'The signature does not fit the key');

$text = fn(string $name): string => is_string($sent[$name] ?? null)
    ? trim(mb_substr(preg_replace('/[\p{C}<>"]/u', '', $sent[$name]) ?? '', 0, 80)) : '';
$mail = $text('mail');
if ($mail !== '' && !filter_var($mail, FILTER_VALIDATE_EMAIL)) refuse(400, 'This is not a mail address');

foreach (['stations', 'new'] as $name)
    if (!is_dir(DATA . "/$name") && !mkdir(DATA . "/$name", 0700, true)) refuse(500, 'The server cannot store the station');
$lock = fopen(DATA . '/new/lock', 'c');
if (!$lock || !flock($lock, LOCK_EX)) refuse(500, 'The server cannot store the station');

foreach (glob(DATA . '/stations/*.json') as $path) {
    $record = json_decode((string)file_get_contents($path), true);
    if (hash_equals($record['public_key'] ?? '', $public)) {
        if (!$record['active']) refuse(403, "Station {$record['id']} is blocked");
        answer(200, ['station' => $record['id']]);
    }
}

// Counters of today. The address itself is not stored.
$day = gmdate('Y-m-d');
foreach (glob(DATA . '/new/20*') as $path) if (!str_contains($path, $day)) unlink($path);
$address = hash('sha256', $day . ($_SERVER['HTTP_CF_CONNECTING_IP'] ?? $_SERVER['REMOTE_ADDR']));
foreach ([['all', PER_DAY], [substr($address, 0, 24), PER_DAY_AND_ADDRESS]] as [$name, $limit]) {
    $path = DATA . "/new/$day-$name";
    if (is_file($path) && filesize($path) >= $limit) refuse(429, 'Too many new stations today, please try again tomorrow');
    file_put_contents($path, '.', FILE_APPEND);
}

do {
    $id = sprintf('%05X', random_int(0, 0xFFFFF));
    // With a letter in it, nobody takes the ID for a number
} while (ctype_digit($id) || is_file(DATA . "/stations/$id.json"));
$path = DATA . "/stations/$id.json";
file_put_contents("$path.part", json_encode(['id' => $id, 'public_key' => $public, 'owner' => $text('name'), 'mail' => $mail,
    'created' => $day, 'active' => true], JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE));
chmod("$path.part", 0600);
rename("$path.part", $path);
answer(201, ['station' => $id]);
