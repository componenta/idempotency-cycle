<?php
declare(strict_types=1);

// Generate a separate Composer root for a local, reviewed core checkout.
$root = dirname(__DIR__);
$core = isset($argv[1]) ? realpath($argv[1]) : false;
if ($core === false || !is_file($core . '/composer.json')) {
    throw new RuntimeException('Pass the path to a componenta/idempotency checkout.');
}
$coreManifest = json_decode(file_get_contents($core . '/composer.json'), true, 512, JSON_THROW_ON_ERROR);
if (($coreManifest['name'] ?? null) !== 'componenta/idempotency') {
    throw new RuntimeException('The checkout must contain componenta/idempotency.');
}
$manifest = json_decode(file_get_contents($root . '/composer.json'), true, 512, JSON_THROW_ON_ERROR);
if (($manifest['require']['componenta/idempotency'] ?? null) !== 'dev-main') {
    throw new RuntimeException('Review the development repository version after changing the core dependency.');
}
$manifest['repositories'] = [[
    'type' => 'path',
    'url' => $core,
    'options' => [
        'symlink' => false,
        'reference' => 'auto',
        'versions' => ['componenta/idempotency' => 'dev-main'],
    ],
]];
$contents = json_encode($manifest, JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR) . "\n";
if (file_put_contents($root . '/composer.dev.json', $contents) !== strlen($contents)) {
    throw new RuntimeException('Could not write composer.dev.json.');
}
fwrite(STDOUT, "Generated composer.dev.json for the selected core checkout.\n");
