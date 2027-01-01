<?php
// satpi server: shared by all pages of the api
//
// Every station has a pair of keys (Ed25519). The private one never leaves the
// station, the server only knows the public one. Each request is signed:
//
//   X-Satpi-Station    ID, empty when a new station registers
//   X-Satpi-Time       seconds since 1970
//   X-Satpi-Signature  signature of the lines in signed(), base64
declare(strict_types=1);

const DATA = __DIR__ . '/../../data';
const CLOCK_TOLERANCE = 15 * 60;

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

function from_header(string $name): string {
    return $_SERVER["HTTP_X_SATPI_$name"] ?? '';
}

/** File with the content: the uploaded frames or the plain body. Firewalls often block large plain bodies. */
function body(): string {
    $file = $_FILES['frames'] ?? null;
    if ($file === null) return 'php://input';
    if ($file['error'] !== UPLOAD_ERR_OK || !is_uploaded_file($file['tmp_name'])) refuse(400, 'The upload is incomplete');
    return $file['tmp_name'];
}

/** Was this request signed with the private key that belongs to $public? */
function signed(string $public): bool {
    $key = base64_decode($public, true);
    $signature = base64_decode(from_header('SIGNATURE'), true);
    if ($key === false || strlen($key) !== SODIUM_CRYPTO_SIGN_PUBLICKEYBYTES) return false;
    if ($signature === false || strlen($signature) !== SODIUM_CRYPTO_SIGN_BYTES) return false;
    $message = implode("\n", ['satpi', $_SERVER['REQUEST_METHOD'], parse_url($_SERVER['REQUEST_URI'], PHP_URL_PATH),
        from_header('TIME'), from_header('STATION'), from_header('SATELLITE'), from_header('START'), from_header('END'),
        from_header('REPORT'), hash_file('sha256', body())]);
    return sodium_crypto_sign_verify_detached($signature, $message, $key);
}

/** An old request cannot be sent again by somebody else. */
function check_time(): void {
    $time = from_header('TIME');
    if (!ctype_digit($time) || abs(time() - (int)$time) > CLOCK_TOLERANCE) refuse(401, 'The time does not fit. Is the clock of the station right?');
}

/** Checks the signature and returns the record of the station. */
function station(): array {
    $id = from_header('STATION');
    if (!preg_match('/\A[0-9A-F]{5}\z/', $id)) refuse(401, 'The station ID is missing or wrong, it looks like 5A791');
    check_time();
    $record = json_decode(@file_get_contents(DATA . "/stations/$id.json") ?: 'null', true);
    if ($record === null || !signed($record['public_key'] ?? '')) refuse(401, "The key of this computer does not belong to station $id");
    if (!$record['active']) refuse(403, "Station $id is blocked");
    return $record;
}
