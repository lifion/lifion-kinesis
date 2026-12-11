const state = { counter: 0 };

const generate = () => {
  const value = state.counter.toString().padStart(4, '0');
  state.counter += 1;
  return value;
};

const resetMockCounter = () => {
  state.counter = 0;
};

export { generate, resetMockCounter };
export default { generate, resetMockCounter };
