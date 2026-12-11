import { Transform } from 'node:stream';
import { vi } from 'vitest';

const state = {};

const abort = vi.fn();

const stream = vi.fn(() => {
  state.response = new Transform({ objectMode: true });
  setImmediate(() => {
    const request = { abort };
    state.response.emit('request', request);
  });
  return state.response;
});

const extend = vi.fn((...args) => {
  const [{ hooks }] = args;
  state.hooks = hooks;
  return { stream };
});

function getMocks() {
  return { abort, extend, response: state.response, stream };
}

function mockClear() {
  state.hooks = {};
  abort.mockClear();
  extend.mockClear();
  stream.mockClear();
}

function getHooks() {
  return state.hooks;
}

export default { extend, getHooks, getMocks, mockClear };
