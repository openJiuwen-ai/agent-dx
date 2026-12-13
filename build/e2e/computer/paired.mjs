// Read the owner-only create/connect JSON on stdin. Use a dedicated test sandbox.
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {readFileSync} from 'node:fs';
import {setTimeout as sleep} from 'node:timers/promises';
import {chromium} from 'playwright-core';
import {open, observe, act} from './session.mjs';

const {adxBrowser, adxComputer} = JSON.parse(readFileSync(0, 'utf8'));
assert.equal(adxComputer.version, 1);
const browser = await chromium.connectOverCDP(adxBrowser.cdpUrl, {
  headers: adxBrowser.headers, timeout: 15000
});
let frames;
let input;
let page;
try {
  frames = await open(adxComputer.frames);
  input = await open(adxComputer.actions);
  page = await browser.contexts()[0].newPage();
  const marker = randomUUID();
  await page.setContent('<title>' + marker + '</title><input autofocus>');
  await page.bringToFront();
  await page.locator('input').focus();
  await sleep(250);
  const {meta} = await observe(frames, {maxSide: 640});
  assert.deepEqual(meta.size, [640, 400]);
  const text = '桌面-' + marker;
  const receipt = await act(input, meta, [{type: 'type', text}]);
  assert.equal(receipt.status, 'completed', receipt.error);
  await page.waitForFunction(value => document.querySelector('input').value === value,
    text, {timeout: 3000});
  await page.evaluate(() => {
    window.doubleClicks = 0;
    addEventListener('dblclick', () => window.doubleClicks++);
  });
  const clicks = await act(input, meta, [{type: 'click', x: 320, y: 200, count: 2}]);
  assert.equal(clicks.status, 'completed', clicks.error);
  await page.waitForFunction(() => window.doubleClicks === 1, null, {timeout: 3000});
  console.log('PASS Desktop text and double click confirmed by CDP on the same page');
} finally {
  input?.terminate();
  frames?.terminate();
  await page?.close();
  await browser.close();
}
