<?php
// satpi server: shared by upload.php and station.php
declare(strict_types=1);

const DATA = __DIR__ . '/../../data';

header('Content-Type: application/json');
header('Cache-Control: no-store');

function answer(int $status, array $body): never {
    http_response_code($status);
    echo json_encode($body, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE), "\n";
    exit;
}

function refuse(int $status, string $message): never {
    answer($status, ['error' => $message]);
}

/** Checks station ID and key and returns the record of the station. */
function station(): array {
    $id = $_SERVER['HTTP_X_SATPI_STATION'] ?? '';
    $key = $_SERVER['HTTP_X_SATPI_KEY'] ?? '';
    if (!preg_match('/\A[A-Z]{2}-\d{3}\z/', $id)) refuse(401, 'The station ID is missing or wrong, it looks like CH-001');
    $text = @file_get_contents(DATA . "/stations/$id.json");
    $record = $text === false ? null : json_decode($text, true);
    // The same answer for an unknown ID and a wrong key
    if (!hash_equals($record['key_sha256'] ?? str_repeat('0', 64), hash('sha256', $key))) refuse(401, 'Station ID and key do not match');
    if (!$record['active']) refuse(403, "Station $id is blocked");
    return $record;
}
