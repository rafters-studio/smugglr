// Packs the smugglr package from this repository, as an app would install it, and
// lays it out in vendor/smugglr-web: the example installs it from there as
// smugglr, and the test's tab page loads it.

import { fileURLToPath } from 'node:url';
import { pack } from './pack.mjs';

pack('web', fileURLToPath(new URL('../vendor/smugglr-web', import.meta.url)));
