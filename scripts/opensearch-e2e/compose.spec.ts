/**
 * Cases about the stand as `config/docker/docker-compose.yml` merged with
 * `config/docker/docker-compose.e2e.yml` resolves it. They read the Compose model only, so a
 * wrong stand fails in seconds, before CI spends the build and the boot on it.
 */
import { test, expect } from '@playwright/test';
import { VARIANT_PROFILES, readComposeModel } from './stand';

test('every service the suite starts logs to docker instead of the collector', () => {
  // `up -d` starts every service outside a profile, and versions.spec.ts adds the variants of
  // VARIANT_PROFILES; services of the other profiles never run in the suite. An unset driver is
  // what the override's `!reset null` leaves: the Docker daemon's own.
  const services = readComposeModel(VARIANT_PROFILES).services;
  const collectorLoggers = Object.entries(services)
    .filter(([, service]) => (service.logging?.driver ?? 'json-file') !== 'json-file')
    .map(([name, service]) => `${name} (${service.logging?.driver})`);
  expect(
    collectorLoggers,
    'these services would write their logs into the tenant the cases count; reset their logging ' +
      'in config/docker/docker-compose.e2e.yml with `logging: !reset null`'
  ).toEqual([]);
});
