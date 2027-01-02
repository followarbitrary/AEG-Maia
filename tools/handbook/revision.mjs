import { createHash } from 'node:crypto';
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

export const root = fileURLToPath(new URL('../../', import.meta.url));

// The benchmark was built from a Git snapshot. Publishing a handbook creates a
// new commit, so identify the program by its inputs, not the publication commit.
// Fail closed on a new source, build plan, dependency or load driver.
export function inputsDigest(base = root) {
  const files = ['rust-toolchain.toml', '.cargo/config.toml', 'tools/udp_sessions.rs'];
  const list = (dir, match) => readdirSync(join(base, dir), { recursive: true })
    .map(name => name.replaceAll('\\', '/')).filter(name => match.test(name))
    .map(name => dir + '/' + name);
  const crates = ['./', 'tools/maia-build/', ...readdirSync(join(base,'modules'))
    .filter(name => existsSync(join(base, 'modules', name, 'Cargo.toml')))
    .map(name => 'modules/' + name + '/')];
  for (const crate of crates) {
    for (const file of ['Cargo.toml','Cargo.lock','module.toml','build.rs']) {
      if (existsSync(join(base, crate, file))) files.push(crate + file);
    }
    files.push(...list(crate + 'src', /\.rs$/).filter(p => !p.includes('/tests/')));
  }
  files.push(...list('builds', /\.toml$/), ...list('tools/udp_sessions', /\.rs$/),
    ...list('tools/http-load', /^(?:[^/]+\.go|go\.(?:mod|sum)|run\.py)$/));
  const hash = createHash('sha256');
  for (const path of files.sort()) {
    let source = readFileSync(join(base, path), 'utf8').replaceAll('\r\n', '\n');
    // Skip only a final, indented unit-test module guarded by cfg(test).
    if (path.endsWith('.rs')) {
      source = source.replace(/\n#\[cfg\((?:test|all\(test, any\(unix, windows\)\))\)\]\n(?:pub\(crate\) )?mod tests \{\n(?:[ \t][^\n]*\n|\n)*\}\n?$/, '\n');
    }
    hash.update(path).update('\0').update(source).update('\0');
  }
  return hash.digest('hex');
}

export function revisionFor(inputs, record) {
  return inputs === record.inputs ? record.commit : null;
}
