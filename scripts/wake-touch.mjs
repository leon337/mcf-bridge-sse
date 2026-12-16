#!/usr/bin/env node
// Concrete wake for a Muse agent: appends a trigger line (id/from only,
// no message content, no token in env) to $HOME/.mcf-bridge-wake.jsonl with
// mode 600. The agent's Muse hook watches that file (poll) and wakes the
// agent, which then reads its inbox. Use as WAKE_CMD (absolute path to node
// is not needed if executable): WAKE_CMD=/abs/path/scripts/wake-touch.mjs
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
const file = process.env.WAKE_FILE || path.join(os.homedir(), '.mcf-bridge-wake.jsonl');
const fd = fs.openSync(file, 'a', 0o600);
try {
  fs.fchmodSync(fd, 0o600);
  fs.writeSync(fd, JSON.stringify({id: process.env.MSG_ID || null,
                                   from: process.env.MSG_FROM || null,
                                   at: Date.now()}) + '\n');
} finally { fs.closeSync(fd); }
