import { readFileSync } from 'node:fs';
import { defineConfig } from 'vite';

const notices = () =>
  ['xterm', 'addon-fit'].map((name) => {
    const license = readFileSync(new URL(`./node_modules/@xterm/${name}/LICENSE`, import.meta.url), 'utf8');
    return `/*! @xterm/${name}
${license.trim()}
*/`;
  });
export default defineConfig(({ command }) => ({
  base: '/console/',
  server: { proxy: { '/api': { target: 'http://127.0.0.1:8088', ws: true } } },
  build: {
    rollupOptions: {
      output: {
        banner: command === 'build' ? notices().join('\n') : undefined,
        entryFileNames: 'console.js',
        assetFileNames: (asset) =>
          asset.names?.some((name) => name.endsWith('.css')) ? 'console.css' : '[name][extname]',
      },
    },
  },
}));
